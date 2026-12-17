"""Open one PR per first owner that deletes their managed, past-due deprecated artifacts."""

import hashlib
import json
import re
import subprocess
from collections.abc import Callable, Collection, Sequence
from datetime import date
from pathlib import Path

import attrs
import click
from google.cloud import bigquery

from bigquery_etl.deprecation import (
    KEPT_REFERENCES_NOTE,
    NO_REFERENCE_REPOS_NOTE,
    DeprecatedArtifact,
    batch_by_owner,
    delete_artifact,
    find_other_references,
    find_references,
    get_past_due,
    git_root,
    normalize_owner,
    reference_repo_roots,
    split_references,
)
from bigquery_etl.query_scheduling.utils import is_email, is_github_identity
from bigquery_etl.util.common import block_coding_agents

BASE_BRANCH = "main"
BRANCH_PREFIX = "bqetl-auto/delete-deprecated/"
FALLBACK_TEAM = "mozilla/dataplatform-developers-wg"
PEOPLE_TABLE = "moz-fx-data-shared-prod.mozcloud.person_api_staff_members"
MARKER = re.compile(r"<!-- bqetl-deletion: (\w+) -->")
COMMIT_PREFIX = "chore: delete deprecated artifacts owned by "
# https://github.com/org/repo.git or git@github.com:org/repo.git
GITHUB_REMOTE = re.compile(r"github\.com[:/](?P<repo>[^/]+/[^/]+?)(?:\.git)?/?$")
STALE_COMMENT = (
    "Closing: none of these artifacts are managed, deprecated and past their "
    "`deletion_date` any more, or they now belong to another owner's PR."
)


@attrs.define
class Batch:
    """The past-due artifacts of one first owner, and the PR that deletes them."""

    owner: str | None
    artifacts: list[DeprecatedArtifact]

    @property
    def ids(self) -> set[str]:
        """Return the IDs of the batch's artifacts."""
        return {a.id for a in self.artifacts}

    @property
    def marker(self) -> str:
        """Return a digest of the IDs and deletion dates, which keeps bodies short.

        A changed deletion_date changes it, so the PR is rebuilt.
        """
        keys = sorted(f"{a.id}@{a.deletion_date}" for a in self.artifacts)
        return hashlib.sha256(",".join(keys).encode()).hexdigest()[:16]

    @property
    def branch(self) -> str:
        """Return the PR branch, e.g. bqetl-auto/delete-deprecated/jdoe."""
        return BRANCH_PREFIX + owner_slug(self.owner)

    @property
    def title(self) -> str:
        """Return the PR title."""
        return f"chore: Delete deprecated artifacts owned by {self.owner or 'nobody'}"

    @property
    def commit_message(self) -> str:
        """Return the commit message."""
        return COMMIT_PREFIX + (self.owner or "nobody")


def owner_slug(owner: str | None) -> str:
    """Return the branch name part for an owner: team-<team>, or email local part."""
    if owner is None:
        return "no-owner"
    if is_email(owner):
        local, domain = owner.split("@", 1)
        # keep non-Mozilla domains so the same local part can't share a branch
        slug = local if domain == "mozilla.com" else owner
    else:
        # the prefix keeps mozilla/foo and foo@mozilla.com apart
        slug = "team-" + owner.rsplit("/", 1)[-1]
    slug = re.sub(r"[^a-z0-9._-]+", "-", slug.lower())
    # git refs can't contain .. or end in .lock
    slug = re.sub(r"\.{2,}", ".", slug).removesuffix(".lock").strip("-.")
    return slug or "no-owner"


def owner_emails(artifacts: list[DeprecatedArtifact]) -> set[str]:
    """Return the normalized emails for the artifacts' owners."""
    return {normalize_owner(o) for a in artifacts for o in a.owners if is_email(o)}


def find_github_usernames(
    emails: Collection[str], billing_project: str | None = None
) -> dict[str, str]:
    """Map lowercase emails to GitHub usernames from the staff directory.

    Only reads the email and GitHub columns, for rows matching emails.
    """
    if not emails:
        return {}
    query = f"""
        SELECT
          LOWER(email) AS email,
          ARRAY(SELECT LOWER(e) FROM UNNEST(alternate_emails) AS e) AS alternate_emails,
          github_username,
        FROM `{PEOPLE_TABLE}`
        WHERE github_username IS NOT NULL
          AND (
            LOWER(email) IN UNNEST(@emails)
            OR EXISTS(
              SELECT 1 FROM UNNEST(alternate_emails) AS e WHERE LOWER(e) IN UNNEST(@emails)
            )
          )
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ArrayQueryParameter("emails", "STRING", sorted(emails))
        ]
    )
    client = bigquery.Client(project=billing_project)
    usernames = {}
    for row in client.query(query, job_config=job_config).result():
        for email in [row["email"], *row["alternate_emails"]]:
            if email in emails:
                usernames[email] = row["github_username"]
    return usernames


def get_reviewers(
    artifacts: list[DeprecatedArtifact], usernames: dict[str, str]
) -> tuple[list[str], list[str]]:
    """Return the users and teams (org/team) to request reviews from.

    Users are owners with a username in usernames. With no users or teams, the team is
    FALLBACK_TEAM. GitHub requests reviews from CODEOWNERS itself.
    """
    owners = dict.fromkeys(  # keeps insertion order while deduplicating
        normalize_owner(owner) for artifact in artifacts for owner in artifact.owners
    )
    users = list(dict.fromkeys(usernames[o] for o in owners if o in usernames))
    teams = [o for o in owners if is_github_identity(o)]
    return users, teams if teams or users else [FALLBACK_TEAM]


def body_marker(body: str | None) -> str | None:
    """Return the digest in a PR body's hidden marker."""
    match = MARKER.search(body or "")
    return match.group(1) if match else None


def _reference_lines(references: dict[str, list[Path]]) -> list[str]:
    """Return a markdown list item per referencing file."""
    return [
        f"- `{f.as_posix()}` references `{artifact_id}`"
        for artifact_id, files in sorted(references.items())
        for f in files
    ]


# Per other repo root, the files referencing each artifact ID.
OtherReferences = dict[Path, dict[str, list[Path]]]


def _mention(owner: str, usernames: dict[str, str]) -> str:
    """Return an @-mention for a team or an email with a username, else the email."""
    if is_github_identity(owner):
        return "@" + owner.removeprefix("@")
    username = usernames.get(normalize_owner(owner))
    return "@" + username if username else owner


def pr_body(
    batch: Batch,
    references: dict[str, list[Path]] | None,
    repo_root: Path,
    other_references: OtherReferences | None,
    usernames: dict[str, str],
) -> str:
    """Return the PR description, ending with the hidden marker of artifact IDs.

    other_references only shows counts: the PR may be public, and other repos'
    paths may not be. It's {} if no other repo was searched. Owners with a username
    in usernames are mentioned instead of listed by email.
    """
    lines = [
        "These tables and views are deprecated and past their `deletion_date`, so "
        "this PR deletes their files. It was opened by "
        "`./bqetl metadata open-deletion-prs`.",
        "",
        "| ID | deletion_date | Path |",
        "|---|---|---|",
    ]
    for artifact in sorted(batch.artifacts, key=lambda a: a.id):
        path = artifact.path.resolve().relative_to(repo_root.resolve()).as_posix()
        lines.append(f"| `{artifact.id}` | {artifact.deletion_date} | `{path}` |")

    owners = dict.fromkeys(o for a in batch.artifacts for o in a.owners)
    if owners:
        mentions = [_mention(o, usernames) for o in owners]
        lines += ["", f"Owners: {', '.join(mentions)}"]

    if references is None:
        lines += ["", "⚠️ Could not search for references to these artifacts."]
    else:
        to_fix, kept = split_references(references)
        if any(to_fix.values()):
            lines += ["", "⚠️ These files still reference the deleted artifacts:", ""]
            lines += _reference_lines(to_fix)
        if any(kept.values()):
            lines += ["", f"Don't edit these: {KEPT_REFERENCES_NOTE}.", ""]
            lines += _reference_lines(kept)
    if other_references is None:
        lines += ["", "⚠️ Could not search other repos for references."]
    elif not other_references:
        lines += ["", "Other repos weren't searched for references."]
    else:
        for root, refs in other_references.items():
            for artifact_id, files in sorted(refs.items()):
                if files:
                    lines += [
                        "",
                        f"⚠️ Files in {root.name} referencing `{artifact_id}`: "
                        f"{len(files)}. Their paths are in this job's log, or "
                        "run `./bqetl metadata open-deletion-prs --reference-repo "
                        "<checkout>` to see them.",
                    ]

    lines += [
        "",
        "**After merge:** tables get a 30-day expiration, during which they can "
        "be restored by bringing their files back. Views are dropped on the next "
        "deploy.",
        "",
        "**To keep an artifact:** set a later `deletion_date` in its "
        "`metadata.yaml` on `main`, or remove `deprecated`. The next weekly run "
        "takes it out of this PR, or closes the PR if nothing is left. Closing this "
        "PR without changing the metadata doesn't keep the artifacts: the next run "
        "opens a new PR.",
        "",
        f"<!-- bqetl-deletion: {batch.marker} -->",
    ]
    return "\n".join(lines) + "\n"


def _run(cmd: list[str], cwd: Path, input: str | None = None) -> str:
    """Run a command and return its stdout, raising CalledProcessError on failure."""
    return subprocess.run(
        cmd, cwd=cwd, input=input, capture_output=True, text=True, check=True
    ).stdout


def _stderr(error: subprocess.CalledProcessError) -> str:
    """Return the stripped stderr of a failed command."""
    return (error.stderr or "").strip()


def plan_action(open_pr: dict | None, batch: Batch) -> str:
    """Return create, or for an open PR, update if the batch changed or unchanged."""
    if open_pr is None:
        return "create"
    return "unchanged" if body_marker(open_pr["body"]) == batch.marker else "update"


def get_batches(sql_dir: str, today: date) -> list[Batch]:
    """Return the past-due managed artifacts grouped by first owner."""
    try:
        past_due = get_past_due(sql_dir, today)
    except RuntimeError as e:  # git failed
        raise click.ClickException(str(e))
    return [
        Batch(owner, artifacts) for owner, artifacts in batch_by_owner(past_due).items()
    ]


GitHubCli = Callable[..., str]
# maps lowercase emails to GitHub usernames
UsernameFinder = Callable[[Collection[str]], dict[str, str]]


class DeletionPrs:
    """Opens, updates and closes the deletion PRs for the sql directory of a repo.

    gh runs the GitHub CLI as gh(args, input=None) and returns its stdout.
    find_usernames maps owner emails to GitHub usernames; without it, there are none.
    """

    def __init__(
        self,
        sql_dir: str,
        owners: Sequence[str] = (),
        reference_repos: Sequence[Path] = (),
        echo: Callable[[str], None] = click.echo,
        gh: GitHubCli | None = None,
        find_usernames: UsernameFinder | None = None,
    ):
        """Find the repo root of sql_dir; owners limits the batches to those owners.

        reference_repos are also searched for references to the deleted artifacts.
        """
        root = git_root(Path(sql_dir))
        if root is None:
            raise click.ClickException(f"{sql_dir} isn't in a git repo")
        self.sql_dir = sql_dir
        self.root = root
        self.repo = ""  # set by run(), from the origin remote
        self.find_usernames = find_usernames
        self.usernames: dict[str, str] = {}
        self.usernames_looked_up = False
        self.owners = [normalize_owner(owner) for owner in owners]
        self.echo = echo
        self.reference_repos = reference_repo_roots(reference_repos, root, echo)
        self.gh: GitHubCli = gh or (
            lambda args, input=None: _run(["gh", *args], root, input)
        )

    def dry_run(self, today: date) -> None:
        """Print the batches PRs would be opened or updated for."""
        batches = get_batches(self.sql_dir, today)
        if not batches:
            self.echo("No managed deprecated artifacts are past their deletion_date.")
        elif not self.reference_repos:
            self.echo(NO_REFERENCE_REPOS_NOTE)
        selected = self._select(batches)
        try:
            self._look_up_usernames(selected)
        except click.ClickException as e:
            self.echo(f"Warning: {e.message}; reviewers are shown without them")
        for batch in selected:
            self._describe(batch)

    @block_coding_agents
    def run(self, today: date) -> bool:
        """Open, update or close PRs, and return False if anything failed.

        Batches are found on origin/main. The original ref is checked out after.
        """
        try:
            if self._git(["status", "--porcelain"]).strip():
                raise click.ClickException("The git working tree must be clean")
            # pushes go to origin, so PRs must be opened, and stale ones closed, there
            url = self._git(["config", "--get", "remote.origin.url"]).strip()
            if not (match := GITHUB_REMOTE.search(url)):
                raise click.ClickException(f"origin isn't a GitHub repo: {url}")
            self.repo = match["repo"]
            original = self._git(["rev-parse", "--abbrev-ref", "HEAD"]).strip()
            if original == "HEAD":
                original = self._git(["rev-parse", "HEAD"]).strip()
        except subprocess.CalledProcessError as e:
            raise click.ClickException(f"{' '.join(e.cmd)} failed: {_stderr(e)}")

        ok = True
        try:
            try:
                self._git(["fetch", "-q", "origin", BASE_BRANCH])
                self._git(["checkout", "-q", "--detach", f"origin/{BASE_BRANCH}"])
            except subprocess.CalledProcessError as e:
                raise click.ClickException(f"{' '.join(e.cmd)} failed: {_stderr(e)}")
            batches = get_batches(self.sql_dir, today)
            if not batches:
                self.echo(
                    "No managed deprecated artifacts are past their deletion_date."
                )
            ok &= self._process_all(batches)
            ok &= self._close_stale({b.branch for b in batches})
        finally:
            try:
                self._git(["checkout", "-q", "-f", original])
            except subprocess.CalledProcessError as e:
                ok = False
                self.echo(f"Could not check out {original} again: {_stderr(e)}")
        return ok

    def _git(self, args: list[str]) -> str:
        """Run git in the repo root."""
        return _run(["git", *args], self.root)

    def _look_up_usernames(self, batches: list[Batch]) -> None:
        """Look up the email owners' GitHub usernames, in one query for all batches."""
        if self.find_usernames is None:
            return
        emails = set().union(*(owner_emails(b.artifacts) for b in batches))
        try:
            self.usernames = self.find_usernames(emails)
            self.usernames_looked_up = True
        except Exception as e:  # e.g. no access to the staff directory
            raise click.ClickException(f"Could not look up GitHub usernames: {e}")

    def _select(self, batches: list[Batch]) -> list[Batch]:
        """Return the batches of the selected owners, or all if none were given."""
        if not self.owners:
            return batches
        found = {batch.owner for batch in batches}
        for owner in self.owners:
            if owner not in found:
                self.echo(
                    f"Warning: {owner} isn't the first owner of any past-due artifact"
                )
        return [batch for batch in batches if batch.owner in self.owners]

    def _describe(self, batch: Batch) -> None:
        """Print a batch for the dry run."""
        users, teams = get_reviewers(batch.artifacts, self.usernames)
        references = find_references(batch.artifacts)
        other = find_other_references(batch.artifacts, self.reference_repos)
        self.echo(batch.title)
        self.echo(f"  Branch: {batch.branch}")
        for artifact in batch.artifacts:
            self.echo(f"  {artifact.id} (deletion_date {artifact.deletion_date})")
            self.echo(f"    {artifact.path}")
        reviewers = ", ".join(["@" + u for u in users] + teams)
        self.echo(f"  Reviewers: {reviewers}, plus CODEOWNERS (requested by GitHub)")
        if self.usernames_looked_up:
            if unmatched := sorted(
                owner_emails(batch.artifacts) - self.usernames.keys()
            ):
                self.echo(f"  No GitHub username found for: {', '.join(unmatched)}")
        if references is None:
            self.echo("  Warning: could not search git for references")
        else:
            to_fix, kept = split_references(references)
            for artifact_id, files in sorted(to_fix.items()):
                for f in files:
                    self.echo(f"  Warning: {f} references {artifact_id}")
            for artifact_id, files in sorted(kept.items()):
                for f in files:
                    self.echo(f"  Keep: {f} references {artifact_id}")
        self._echo_other_references(other)

    def _echo_other_references(self, other: OtherReferences | None) -> None:
        """Print other repos' references, which stay out of PR bodies."""
        if other is None:
            self.echo("  Warning: could not search other repos for references")
            return
        for root, refs in other.items():
            for artifact_id, files in sorted(refs.items()):
                for f in files:
                    self.echo(f"  Warning: {root.name}/{f} references {artifact_id}")

    def _process_all(self, batches: list[Batch]) -> bool:
        """Process the selected batches, and return False if any failed."""
        ok = True
        selected = self._select(batches)
        self._look_up_usernames(selected)
        for batch in selected:
            self.echo(f"{batch.owner or 'No owner'}: {', '.join(sorted(batch.ids))}")
            try:
                # a skipped PR may still delete artifacts that are no longer due
                ok &= self._process(batch) != "skipped"
            except subprocess.CalledProcessError as e:
                ok = False
                self.echo(f"  Failed: {' '.join(e.cmd)}: {_stderr(e)}")
            except Exception as e:  # e.g. gh missing, or unexpected gh output
                ok = False
                self.echo(f"  Failed: {e!r}")
        return ok

    def _process(self, batch: Batch) -> str:
        """Create or update the batch's PR, and return the action taken."""
        # back on main, so references in other batches' deleted files are found
        self._git(["checkout", "-q", "-f", "--detach", f"origin/{BASE_BRANCH}"])
        pr = self._find_open_pr(batch.branch)
        action = plan_action(pr, batch)
        other = find_other_references(batch.artifacts, self.reference_repos)
        # PR bodies only get counts, so every run logs the paths, even when the PR
        # is up to date
        self._echo_other_references(other)
        if pr is not None:
            self._fetch(batch.branch)
            # e.g. main edited a file in an artifact directory since the PR was built
            if action == "unchanged" and self._conflicts(batch.branch):
                action = "update"
            if action == "unchanged":
                self.echo(f"  #{pr['number']} is up to date")
                return action
            if self._has_foreign_commits(batch.branch):
                # rebuilding would force-push over someone else's commits
                self.echo(
                    f"  #{pr['number']} has commits not made by this job, so it isn't "
                    "updated. Update or close it by hand."
                )
                return "skipped"

        # computed on main, before the files are deleted
        references = find_references(batch.artifacts)
        body = pr_body(batch, references, self.root, other, self.usernames)
        users, teams = get_reviewers(batch.artifacts, self.usernames)

        self._git(["checkout", "-q", "-f", "-B", batch.branch, f"origin/{BASE_BRANCH}"])
        for artifact in batch.artifacts:
            delete_artifact(artifact)
        self._git(
            ["add", "-A", "--", *(str(a.path.absolute()) for a in batch.artifacts)]
        )
        self._git(["commit", "-q", "-m", batch.commit_message])
        self._git(["push", "-q", "--force", "origin", batch.branch])

        if pr is None:
            url = self.gh(
                ["pr", "create", "--repo", self.repo, "--base", BASE_BRANCH]
                + ["--head", batch.branch, "--title", batch.title, "--body-file", "-"],
                input=body,
            ).strip()
            number = int(url.rstrip("/").rsplit("/", 1)[-1])
            self.echo(f"  Opened {url}")
        else:
            number = pr["number"]
            self.gh(
                ["pr", "edit", str(number), "--repo", self.repo]
                + ["--title", batch.title, "--body-file", "-"],
                input=body,
            )
            self.echo(f"  Updated #{number}")
        self._request_reviewers(number, users, teams)
        return action

    def _open_prs(self, fields: str, *args: str) -> list[dict]:
        """Return open PRs from this repo, not forks, which can reuse branch names."""
        output = self.gh(
            ["pr", "list", "--repo", self.repo, "--state", "open", *args]
            + ["--json", f"{fields},isCrossRepository", "--limit", "1000"]
        )
        return [pr for pr in json.loads(output) if not pr["isCrossRepository"]]

    def _find_open_pr(self, branch: str) -> dict | None:
        """Return the open PR from branch, if there is one."""
        return next(iter(self._open_prs("number,body", "--head", branch)), None)

    def _conflicts(self, branch: str) -> bool:
        """Return True if origin/branch doesn't merge cleanly into origin/main.

        GitHub's mergeable field is often UNKNOWN, so this asks git.
        """
        # --quiet would be faster, but reports some modify/delete conflicts as clean
        result = subprocess.run(
            ["git", "merge-tree", "--write-tree", "--name-only", "--no-messages"]
            + [f"origin/{BASE_BRANCH}", f"origin/{branch}"],
            cwd=self.root,
            capture_output=True,
            text=True,
        )
        # 1 means conflicts only if the merge ran, which prints the tree ID
        if result.returncode == 1 and result.stdout.strip():
            return True
        if result.returncode != 0:
            raise subprocess.CalledProcessError(
                result.returncode, result.args, result.stdout, result.stderr
            )
        return False

    def _fetch(self, branch: str) -> None:
        """Fetch origin/branch."""
        self._git(
            ["fetch", "-q", "origin"]
            + [f"+refs/heads/{branch}:refs/remotes/origin/{branch}"]
        )

    def _has_foreign_commits(self, branch: str) -> bool:
        """Return True if fetched origin/branch has commits this job didn't make.

        Ignores merges (like from GitHub's Update branch button).
        """
        log = self._git(
            ["log", "--no-merges", "--format=%s"]
            + [f"origin/{BASE_BRANCH}..origin/{branch}"]
        )
        # the owner part can change, e.g. with the case of the owner's email
        return any(not s.startswith(COMMIT_PREFIX) for s in log.splitlines())

    def _close_stale(self, active_branches: set[str]) -> bool:
        """Close open PRs whose branch has no batch any more; False on failure.

        With owners, only their branches are considered.
        """
        try:
            prs = self._open_prs("number,headRefName")
        except subprocess.CalledProcessError as e:
            self.echo(f"Failed to list open PRs: {_stderr(e)}")
            return False
        selected = {BRANCH_PREFIX + owner_slug(owner) for owner in self.owners}
        ok = True
        for pr in prs:
            branch = pr["headRefName"]
            if (
                not branch.startswith(BRANCH_PREFIX)
                or branch in active_branches
                or (self.owners and branch not in selected)
            ):
                continue
            number = str(pr["number"])
            try:
                self._fetch(branch)
                # keep the branch, so commits someone else pushed aren't lost
                keep = self._has_foreign_commits(branch)
                self.gh(
                    ["pr", "close", number, "--repo", self.repo]
                    + ["--comment", STALE_COMMENT]
                    + ([] if keep else ["--delete-branch"])
                )
                self.echo(
                    f"Closed #{number}, whose artifacts are no longer due for deletion"
                    + (f"; kept {branch}, which has others' commits" if keep else "")
                )
            except subprocess.CalledProcessError as e:
                ok = False
                self.echo(f"Failed to close #{number}: {_stderr(e)}")
        return ok

    def _request_reviewers(
        self, number: int, users: list[str], teams: list[str]
    ) -> None:
        """Request reviews one at a time, so an invalid one doesn't block the rest.

        If none worked (e.g. owners without repo access), requests FALLBACK_TEAM.
        """
        org = self.repo.split("/", 1)[0]
        requests = [("@" + user, f"reviewers[]={user}") for user in users]
        for team in teams:
            team_org, slug = team.split("/", 1)
            if team_org != org:
                self.echo(f"  Skipping team {team}, which isn't in {org}")
                continue
            requests.append((team, f"team_reviewers[]={slug}"))
        if not any([self._request_review(number, *r) for r in requests]):
            if FALLBACK_TEAM not in teams:
                slug = FALLBACK_TEAM.split("/", 1)[1]
                self._request_review(number, FALLBACK_TEAM, f"team_reviewers[]={slug}")

    def _request_review(self, number: int, reviewer: str, field: str) -> bool:
        """Request one review, and return whether it worked."""
        try:
            self.gh(
                ["api", "--method", "POST"]
                + [f"repos/{self.repo}/pulls/{number}/requested_reviewers"]
                + ["-f", field]
            )
            return True
        except subprocess.CalledProcessError as e:
            self.echo(f"  Could not request a review from {reviewer}: {_stderr(e)}")
            return False
