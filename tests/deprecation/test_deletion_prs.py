import json
import shutil
import subprocess
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock, patch

import click
import pytest
import yaml

from bigquery_etl.deprecation import DeprecatedArtifact
from bigquery_etl.deprecation.deletion_prs import (
    Batch,
    DeletionPrs,
    body_marker,
    find_github_usernames,
    get_reviewers,
    owner_slug,
    plan_action,
    pr_body,
)

PROJECT = "moz-fx-data-shared-prod"
TODAY = date(2026, 6, 1)
# not the default repo, so tests catch it not being read from origin
REPO = "mozilla/test-repo"


def git(cwd, *args):
    return subprocess.run(
        ["git", *args], cwd=cwd, check=True, capture_output=True, text=True
    ).stdout


def add_artifact(root, name, owners=("a@mozilla.com",), dataset="d", deletion=None):
    path = root / "sql" / PROJECT / dataset / name
    path.mkdir(parents=True)
    (path / "metadata.yaml").write_text(
        yaml.dump(
            {
                "friendly_name": "x",
                "owners": list(owners),
                "deprecated": True,
                "deletion_date": deletion or date(2026, 1, 1),
            }
        )
    )
    (path / "query.sql").write_text("SELECT 1")
    return path


def artifact(root, name, owners=("a@mozilla.com",), dataset="d"):
    return DeprecatedArtifact(
        path=root / "sql" / PROJECT / dataset / name,
        deletion_date=date(2026, 1, 1),
        owners=list(owners),
    )


@pytest.mark.parametrize(
    "owner, slug",
    [
        ("jdoe@mozilla.com", "jdoe"),
        ("jdoe@example.com", "jdoe-example.com"),
        ("mozilla/kpi_table_reviewers", "team-kpi_table_reviewers"),
        (None, "no-owner"),
        # git refs can't contain .. or end in .lock, and case-only differences
        # would collide on case-insensitive filesystems
        ("First..Last@mozilla.com", "first.last"),
        ("x.lock@mozilla.com", "x"),
    ],
)
def test_owner_slug(owner, slug):
    assert owner_slug(owner) == slug


class TestReviewers:
    def test_owners_normalized_and_deduplicated(self, tmp_path):
        artifacts = [
            artifact(tmp_path, "a_v1", owners=["A@mozilla.com", "mozilla/team"]),
            artifact(tmp_path, "b_v1", owners=["@mozilla/Team", "a@mozilla.com"]),
        ]

        assert get_reviewers(artifacts, {"a@mozilla.com": "auser"}) == (
            ["auser"],
            ["mozilla/team"],
        )

    @pytest.mark.parametrize(
        "usernames, reviewers",
        [
            ({}, ([], ["mozilla/dataplatform-developers-wg"])),
            ({"a@mozilla.com": "auser"}, (["auser"], [])),
        ],
    )
    def test_falls_back_to_dataplatform_wg(self, tmp_path, usernames, reviewers):
        assert get_reviewers([artifact(tmp_path, "t_v1")], usernames) == reviewers


class TestFindGithubUsernames:
    def test_matches_primary_and_alternate_emails(self):
        rows = [
            {"email": "a@mozilla.com", "alternate_emails": [], "github_username": "al"},
            {
                "email": "b@mozilla.com",
                "alternate_emails": ["b@firefox.gcp.mozilla.com"],
                "github_username": "bl",
            },
        ]
        emails = {"a@mozilla.com", "b@firefox.gcp.mozilla.com", "c@mozilla.com"}
        with patch("bigquery_etl.deprecation.deletion_prs.bigquery.Client") as client:
            client.return_value.query.return_value.result.return_value = rows

            usernames = find_github_usernames(emails, billing_project="billing")

        assert usernames == {"a@mozilla.com": "al", "b@firefox.gcp.mozilla.com": "bl"}
        client.assert_called_once_with(project="billing")
        config = client.return_value.query.call_args.kwargs["job_config"]
        assert config.query_parameters[0].values == sorted(emails)


def marker(*names, deletion_date=date(2026, 1, 1)):
    """Return the marker of a batch of d.<name> artifacts."""
    artifacts = [artifact(Path("/repo"), name) for name in names]
    for a in artifacts:
        a.deletion_date = deletion_date
    return Batch(None, artifacts).marker


@pytest.mark.parametrize(
    "digest, action",
    [
        (marker("b_v1", "a_v1"), "unchanged"),
        # the PR was built when only a_v1 was due
        (marker("a_v1"), "update"),
        # a deletion_date changed, but it's still past due
        (marker("a_v1", "b_v1", deletion_date=date(2025, 1, 1)), "update"),
    ],
)
def test_plan_action(tmp_path, digest, action):
    batch = Batch(None, [artifact(tmp_path, "a_v1"), artifact(tmp_path, "b_v1")])
    pr = {"number": 2, "body": f"text\n<!-- bqetl-deletion: {digest} -->\n"}

    assert plan_action(None, batch) == "create"
    assert plan_action(pr, batch) == action


class TestPrBody:
    def test_body(self, tmp_path):
        owners = ["a@mozilla.com", "mozilla/team", "@mozilla/other"]
        add_artifact(tmp_path, "t_v1", owners=owners)
        batch = Batch("a@mozilla.com", [artifact(tmp_path, "t_v1", owners=owners)])
        shredder = Path("bigquery_etl/shredder/config.py")
        references = {f"{PROJECT}.d.t_v1": [Path("sql/x/view.sql"), shredder]}

        private = tmp_path / "private-bigquery-etl"
        other = {private: {f"{PROJECT}.d.t_v1": [Path("sql/secret_v1/query.sql")]}}

        body = pr_body(batch, references, tmp_path, other, {})
        to_fix, kept = body.split("Don't edit these")

        assert f"| `{PROJECT}.d.t_v1` | 2026-01-01 | `sql/{PROJECT}/d/t_v1` |" in body
        assert "Owners: a@mozilla.com, @mozilla/team, @mozilla/other" in body
        assert f"- `sql/x/view.sql` references `{PROJECT}.d.t_v1`" in to_fix
        # shredder still needs its config until the table expires
        assert str(shredder) not in to_fix
        assert f"- `{shredder}` references `{PROJECT}.d.t_v1`" in kept
        # the PR may be public, so other repos only get a count
        assert "secret_v1" not in body
        assert (
            f"Files in private-bigquery-etl referencing `{PROJECT}.d.t_v1`: 1" in body
        )
        assert "--reference-repo <checkout>` to see them" in body
        assert body_marker(body) == marker("t_v1")

    def test_body_says_when_other_repos_werent_searched(self, tmp_path):
        add_artifact(tmp_path, "t_v1")
        batch = Batch("a@mozilla.com", [artifact(tmp_path, "t_v1")])

        assert "Other repos weren't searched" in pr_body(batch, {}, tmp_path, {}, {})


class FakeGitHub:
    """Stands in for the gh CLI, with a list of open PRs."""

    def __init__(self, open_prs=(), rejected_reviewers=()):
        self.open_prs = [
            {"isCrossRepository": False, "body": "", **pr} for pr in open_prs
        ]
        self.rejected_reviewers = set(rejected_reviewers)
        self.calls = []
        self.bodies = []

    def __call__(self, args, input=None):
        self.calls.append(args)
        if args[:2] == ["api", "--method"] and args[-1] in self.rejected_reviewers:
            raise subprocess.CalledProcessError(1, args, stderr="not a collaborator")
        # PRs are only opened and closed in origin's repo
        assert "--repo" not in args or args[args.index("--repo") + 1] == REPO
        if input is not None:
            self.bodies.append(input)
        if args[:2] == ["pr", "list"]:
            assert args[args.index("--state") + 1] == "open"
            prs = self.open_prs
            if "--head" in args:
                head = args[args.index("--head") + 1]
                prs = [pr for pr in prs if pr["headRefName"] == head]
            return json.dumps(prs)
        if args[:2] == ["pr", "create"]:
            return f"https://github.com/{REPO}/pull/{100 + len(self.calls)}\n"
        return ""

    def commands(self, *prefix):
        return [c for c in self.calls if c[: len(prefix)] == list(prefix)]


def open_pr(number, owner, *artifacts, **fields):
    return {
        "number": number,
        "headRefName": f"bqetl-auto/delete-deprecated/{owner}",
        "body": f"<!-- bqetl-deletion: {marker(*artifacts)} -->",
        **fields,
    }


@pytest.fixture
def repo(tmp_path):
    """A clone of a bare origin whose main has two owners' past-due artifacts."""
    origin, work = tmp_path / "origin.git", tmp_path / "work"
    git(tmp_path, "init", "-q", "--bare", "-b", "main", str(origin))
    git(tmp_path, "init", "-q", "-b", "main", str(work))
    for key, value in [
        ("user.name", "test"),
        ("user.email", "test@example.com"),
        ("commit.gpgsign", "false"),
    ]:
        git(work, "config", key, value)
    a_v1 = add_artifact(work, "a_v1", owners=["a@mozilla.com"])
    (a_v1 / "query.sql").write_text("SELECT * FROM d.kpi_v1")
    add_artifact(work, "b_v1", owners=["a@mozilla.com"])
    add_artifact(work, "kpi_v1", owners=["b@mozilla.com"])
    add_artifact(work, "future_v1", deletion=date(2027, 1, 1))
    git(work, "add", ".")
    git(work, "commit", "-q", "-m", "init")
    # origin looks like GitHub, which the job reads the repo from, but is the bare
    # repo
    git(work, "remote", "add", "origin", f"https://github.com/{REPO}.git")
    git(work, "config", f"url.{origin}.insteadOf", f"https://github.com/{REPO}.git")
    git(work, "push", "-q", "origin", "main")
    git(work, "checkout", "-q", "-b", "feature")
    return work


@pytest.fixture
def private(tmp_path_factory):
    """A private repo whose sql/secret.sql reads d.b_v1."""
    private = tmp_path_factory.mktemp("repos") / "private"
    (private / "sql").mkdir(parents=True)
    (private / "sql" / "secret.sql").write_text("SELECT * FROM d.b_v1")
    git(private.parent, "init", "-q", str(private))
    git(private, "add", ".")
    git(
        private,
        *["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false"],
        *["commit", "-q", "-m", "x"],
    )
    return private


@pytest.fixture(autouse=True)
def managed():
    with patch("bigquery_etl.deprecation.managed_projects", return_value=[PROJECT]):
        yield


def run(repo, gh, **kwargs):
    echoed = []
    prs = DeletionPrs(str(repo / "sql"), echo=echoed.append, gh=gh, **kwargs)
    ok = prs.run(TODAY)
    return ok, "\n".join(echoed)


def push_branch(repo, owner):
    """Push a deletion branch for owner, e.g. of an open PR."""
    git(repo, "push", "-q", "origin", f"main:bqetl-auto/delete-deprecated/{owner}")


def branch_files(repo, branch):
    return git(repo, "ls-tree", "-r", "--name-only", f"origin/{branch}").split()


class TestOpenPrs:
    def test_opens_one_pr_per_first_owner(self, repo):
        gh = FakeGitHub()

        ok, output = run(repo, gh)

        assert ok, output
        assert [c[c.index("--head") + 1] for c in gh.commands("pr", "create")] == [
            "bqetl-auto/delete-deprecated/a",
            "bqetl-auto/delete-deprecated/b",
        ]
        files = branch_files(repo, "bqetl-auto/delete-deprecated/a")
        assert not any("/a_v1/" in f or "/b_v1/" in f for f in files)
        assert f"sql/{PROJECT}/d/kpi_v1/query.sql" in files
        assert f"sql/{PROJECT}/d/future_v1/query.sql" in files
        assert git(
            repo, "log", "-1", "--format=%s", "origin/bqetl-auto/delete-deprecated/b"
        ) == ("chore: delete deprecated artifacts owned by b@mozilla.com\n")
        # reviewers are requested one per call, here only the fallback
        assert [c[-1] for c in gh.commands("api")] == [
            "team_reviewers[]=dataplatform-developers-wg",
            "team_reviewers[]=dataplatform-developers-wg",
        ]
        # PR b warns about a_v1's reference, though PR a deletes a_v1
        assert f"sql/{PROJECT}/d/a_v1/query.sql" in gh.bodies[1]
        # back on the original branch, with nothing deleted there
        assert git(repo, "rev-parse", "--abbrev-ref", "HEAD") == "feature\n"
        assert (repo / "sql" / PROJECT / "d" / "a_v1").exists()

    def test_owners_with_usernames_are_reviewers(self, repo):
        gh = FakeGitHub()
        find_usernames = MagicMock(return_value={"a@mozilla.com": "auser"})

        ok, output = run(repo, gh, find_usernames=find_usernames)

        assert ok, output
        # one lookup for all batches
        find_usernames.assert_called_once_with({"a@mozilla.com", "b@mozilla.com"})
        assert [c[-1] for c in gh.commands("api")] == [
            "reviewers[]=auser",
            "team_reviewers[]=dataplatform-developers-wg",  # b has no username
        ]
        # the matched owner's email is replaced by the mention
        assert "Owners: @auser" in gh.bodies[0]
        assert "a@mozilla.com" not in gh.bodies[0]

    def test_falls_back_to_team_when_no_owner_can_be_requested(self, repo):
        gh = FakeGitHub(rejected_reviewers={"reviewers[]=auser"})
        find_usernames = MagicMock(return_value={"a@mozilla.com": "auser"})

        ok, output = run(
            repo, gh, find_usernames=find_usernames, owners=["a@mozilla.com"]
        )

        assert ok, output
        assert [c[-1] for c in gh.commands("api")] == [
            "reviewers[]=auser",
            "team_reviewers[]=dataplatform-developers-wg",
        ]
        assert "Could not request a review from @auser: not a collaborator" in output

    def test_requests_every_reviewer_after_one_works(self, repo):
        gh = FakeGitHub()
        prs = DeletionPrs(str(repo / "sql"), echo=print, gh=gh)
        prs.repo = REPO

        prs._request_reviewers(1, ["user1", "user2"], [])

        assert [c[-1] for c in gh.commands("api")] == [
            "reviewers[]=user1",
            "reviewers[]=user2",
        ]

    def test_failed_username_lookup_stops_the_run(self, repo):
        gh = FakeGitHub()

        with pytest.raises(click.ClickException, match="no access"):
            run(repo, gh, find_usernames=MagicMock(side_effect=Exception("no access")))

        assert not gh.commands("pr", "create")
        assert git(repo, "rev-parse", "--abbrev-ref", "HEAD") == "feature\n"

    def test_dry_run_warns_when_usernames_cant_be_looked_up(self, repo):
        echoed = []
        find_usernames = MagicMock(side_effect=Exception("no access"))
        prs = DeletionPrs(
            str(repo / "sql"), echo=echoed.append, find_usernames=find_usernames
        )

        prs.dry_run(TODAY)

        output = "\n".join(echoed)
        assert "Warning: Could not look up GitHub usernames: no access" in output
        assert "Reviewers: mozilla/dataplatform-developers-wg" in output
        assert "No GitHub username found" not in output

    def test_other_repos_paths_go_to_the_log_not_the_pr(self, repo, private):
        gh = FakeGitHub()

        ok, output = run(repo, gh, reference_repos=[private])

        assert ok, output
        assert f"private/sql/secret.sql references {PROJECT}.d.b_v1" in output
        assert "secret.sql" not in gh.bodies[0]
        assert f"Files in private referencing `{PROJECT}.d.b_v1`: 1" in gh.bodies[0]

    def test_updates_changed_pr(self, repo):
        git(repo, "push", "-q", "origin", "main:bqetl-auto/delete-deprecated/a")
        # the batch gained b_v1 since this PR was opened
        gh = FakeGitHub([open_pr(7, "a", "a_v1")])

        ok, output = run(repo, gh)

        assert ok, output
        (edit,) = gh.commands("pr", "edit")
        assert edit[2] == "7"
        assert body_marker(gh.bodies[0]) == marker("a_v1", "b_v1")
        # b has no open PR, e.g. because its last one was closed
        (create,) = gh.commands("pr", "create")
        assert "bqetl-auto/delete-deprecated/b" in create

    def test_unchanged_pr_is_left_alone(self, repo, private):
        run(repo, FakeGitHub())  # pushes both branches
        before = git(repo, "ls-remote", "origin")
        gh = FakeGitHub([open_pr(7, "a", "a_v1", "b_v1"), open_pr(8, "b", "kpi_v1")])

        ok, output = run(repo, gh, reference_repos=[private])

        assert ok, output
        assert "#7 is up to date" in output and "#8 is up to date" in output
        # the body says other repos' paths are in the log, so every run logs them
        assert f"private/sql/secret.sql references {PROJECT}.d.b_v1" in output
        assert not gh.commands("pr", "edit")
        assert git(repo, "ls-remote", "origin") == before

    def test_conflicting_pr_is_rebuilt(self, repo):
        run(repo, FakeGitHub())
        git(repo, "checkout", "-q", "main")
        # an edit on main to a file the PR deletes
        (repo / "sql" / PROJECT / "d" / "a_v1" / "query.sql").write_text("SELECT 2")
        git(repo, "commit", "-q", "-am", "edit")
        git(repo, "push", "-q", "origin", "main")

        ok, output = run(repo, FakeGitHub([open_pr(7, "a", "a_v1", "b_v1")]))

        assert ok, output
        assert "Updated #7" in output
        branch = "origin/bqetl-auto/delete-deprecated/a"
        assert git(repo, "merge-base", "--is-ancestor", "origin/main", branch) == ""

    def test_branch_with_other_commits_is_never_force_pushed(self, repo):
        run(repo, FakeGitHub())
        branch = "bqetl-auto/delete-deprecated/a"
        # the owner pushes a fix to the PR branch
        git(repo, "checkout", "-q", "-b", "fix", f"origin/{branch}")
        (repo / "dags.yaml").write_text("fixed")
        git(repo, "add", ".")
        git(repo, "commit", "-q", "-m", "remove references")
        git(repo, "push", "-q", "origin", f"fix:{branch}")
        pushed = git(repo, "ls-remote", "origin", branch)

        # a batch change would need a rebuild, which would drop the fix
        ok, output = run(repo, FakeGitHub([open_pr(7, "a", "a_v1")]))

        # the PR still deletes b_v1, which may no longer be due, so the run fails
        assert not ok
        assert "has commits not made by this job" in output
        assert git(repo, "ls-remote", "origin", branch) == pushed

    def test_merges_from_update_branch_dont_block_rebuilds(self, repo):
        run(repo, FakeGitHub())
        branch = "bqetl-auto/delete-deprecated/a"
        git(repo, "checkout", "-q", "main")
        (repo / "dags.yaml").write_text("x")
        git(repo, "add", ".")
        git(repo, "commit", "-q", "-m", "main moves on")
        git(repo, "push", "-q", "origin", "main")
        # what GitHub's Update branch button does
        git(repo, "checkout", "-q", "-b", "update", f"origin/{branch}")
        git(repo, "merge", "-q", "--no-edit", "main")
        git(repo, "push", "-q", "origin", f"update:{branch}")

        ok, output = run(repo, FakeGitHub([open_pr(7, "a", "a_v1")]))

        assert ok, output
        assert "Updated #7" in output

    def test_fork_prs_are_ignored(self, repo):
        gh = FakeGitHub(
            [
                open_pr(7, "a", "a_v1", "b_v1", isCrossRepository=True),
                open_pr(8, "gone", "gone_v1", isCrossRepository=True),
            ]
        )

        ok, output = run(repo, gh)

        assert ok, output
        assert len(gh.commands("pr", "create")) == 2
        assert not gh.commands("pr", "edit")
        assert not gh.commands("pr", "close")

    def test_owner_selects_batches_and_their_stale_prs(self, repo):
        push_branch(repo, "gone")
        gh = FakeGitHub(
            [open_pr(5, "gone", "gone_v1"), open_pr(6, "other", "other_v1")]
        )

        ok, output = run(repo, gh, owners=["b@mozilla.com", "gone@mozilla.com"])

        assert ok, output
        assert [c[c.index("--head") + 1] for c in gh.commands("pr", "create")] == [
            "bqetl-auto/delete-deprecated/b"
        ]
        assert "gone@mozilla.com isn't the first owner" in output
        # other@mozilla.com wasn't selected, so its stale PR stays open
        assert [c[2] for c in gh.commands("pr", "close")] == ["5"]

    @pytest.mark.parametrize(
        "error, message",
        [
            (subprocess.CalledProcessError(1, ["gh"], stderr="boom"), "boom"),
            # e.g. unexpected gh output
            (ValueError("not a URL"), "ValueError"),
        ],
    )
    def test_failed_batch_doesnt_stop_the_others(self, repo, error, message):
        gh = FakeGitHub()
        real = gh.__call__

        def failing(args, input=None):
            if args[:2] == ["pr", "create"] and "delete-deprecated/a" in " ".join(args):
                raise error
            return real(args, input)

        ok, output = run(repo, failing)

        assert not ok
        assert "Failed: " in output and message in output
        assert "delete-deprecated/b" in " ".join(gh.commands("pr", "create")[0])
        assert git(repo, "rev-parse", "--abbrev-ref", "HEAD") == "feature\n"

    def test_requires_a_clean_tree(self, repo):
        (repo / "stray.txt").write_text("x")

        with pytest.raises(Exception, match="working tree must be clean"):
            run(repo, FakeGitHub())

    def test_closes_open_prs_without_a_batch(self, repo):
        run(repo, FakeGitHub())
        push_branch(repo, "gone")
        # someone else pushed a commit to this one
        git(repo, "checkout", "-q", "-b", "fix", "main")
        (repo / "dags.yaml").write_text("fixed")
        git(repo, "add", ".")
        git(repo, "commit", "-q", "-m", "remove references")
        git(repo, "push", "-q", "origin", "fix:bqetl-auto/delete-deprecated/fixed")
        gh = FakeGitHub(
            [
                open_pr(5, "gone", "gone_v1"),
                open_pr(6, "fixed", "fixed_v1"),
                # a current batch's branch, and a PR that isn't from this job
                open_pr(7, "a", "a_v1"),
                {"number": 9, "headRefName": "someone/feature"},
            ]
        )

        ok, output = run(repo, gh)

        assert ok, output
        closes = {c[2]: c for c in gh.commands("pr", "close")}
        assert closes.keys() == {"5", "6"}
        assert "--delete-branch" in closes["5"]
        # deleting the branch would lose that commit
        assert "--delete-branch" not in closes["6"]

    def test_owner_case_and_at_are_normalized(self, repo):
        git(repo, "checkout", "-q", "main")
        add_artifact(repo, "c_v1", owners=["A@mozilla.com"])
        git(repo, "add", ".")
        git(repo, "commit", "-q", "-m", "c")
        git(repo, "push", "-q", "origin", "main")
        gh = FakeGitHub()

        ok, output = run(repo, gh, owners=["A@Mozilla.com"])

        assert ok, output
        (create,) = gh.commands("pr", "create")
        assert "bqetl-auto/delete-deprecated/a" in create
        assert "a_v1" in gh.bodies[0] and "c_v1" in gh.bodies[0]

    def test_setup_git_errors_restore_the_original_branch(self, repo, tmp_path):
        shutil.rmtree(tmp_path / "origin.git")

        with pytest.raises(click.ClickException, match="git fetch .* failed"):
            run(repo, FakeGitHub())
        assert git(repo, "rev-parse", "--abbrev-ref", "HEAD") == "feature\n"
