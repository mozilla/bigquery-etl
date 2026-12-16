"""Generic utility functions."""

import fnmatch
import glob
import logging
import os
import random
import re
import shutil
import string
import sys
import tempfile
import warnings
from functools import cache, wraps
from pathlib import Path
from typing import Callable, Dict, List, Optional, Set, Tuple
from uuid import uuid4

import click
import google.auth
import google.auth.transport.requests
import sqlglot
import yaml
from google.auth import impersonated_credentials
from google.cloud import bigquery
from jinja2 import Environment, FileSystemLoader

from bigquery_etl.config import BQETL_PROJECT_CONFIG, ConfigLoader
from bigquery_etl.format_sql.formatter import reformat
from bigquery_etl.metrics import MetricHub

# Search for all camelCase situations in reverse with arbitrary lookaheads.
REV_WORD_BOUND_PAT = re.compile(
    r"""
    \b                                  # standard word boundary
    |(?<=[a-z][A-Z])(?=\d*[A-Z])        # A7Aa -> A7|Aa boundary
    |(?<=[a-z][A-Z])(?=\d*[a-z])        # a7Aa -> a7|Aa boundary
    |(?<=[A-Z])(?=\d*[a-z])             # a7A -> a7|A boundary
    """,
    re.VERBOSE,
)
FILE_PATH = Path(os.path.dirname(__file__))
DEFAULT_QUERY_TEMPLATE_VARS = {
    "is_init": lambda: False,
    "metrics": MetricHub(),
}
ROOT = Path(__file__).parent.parent.parent
CHECKS_MACROS_DIR = ROOT / "tests" / "checks"


def snake_case(line: str) -> str:
    """Convert a string into a snake_cased string."""
    # replace non-alphanumeric characters with spaces in the reversed line
    subbed = re.sub(r"[^\w]|_", " ", line[::-1])
    # apply the regex on the reversed string
    words = REV_WORD_BOUND_PAT.split(subbed)
    # filter spaces between words and snake_case and reverse again
    return "_".join([w.lower() for w in words if w.strip()])[::-1]


def project_dirs(project_id=None, sql_dir=None) -> List[str]:
    """Return all project directories."""
    if sql_dir is None:
        sql_dir = ConfigLoader.get("default", "sql_dir", fallback="sql")
    if project_id is None:
        return [
            os.path.join(sql_dir, project_dir)
            for project_dir in os.listdir(sql_dir)
            # sql/ can contain files like bigconfig.yml
            if os.path.isdir(os.path.join(sql_dir, project_dir))
        ]
    else:
        return [os.path.join(sql_dir, project_id)]


def random_str(length: int = 12) -> str:
    """Return a random string of the specified length."""
    return "".join(random.choice(string.ascii_lowercase) for i in range(length))


@cache
def get_bqetl_project_root() -> Path | None:
    """Return the root path of the bqetl project the user is currently in."""
    cwd = Path.cwd()
    search_paths = [cwd]
    search_paths.extend(cwd.parents)
    for possible_project_root in search_paths:
        if (possible_project_root / BQETL_PROJECT_CONFIG).exists():
            return possible_project_root
    return None


def resolve_project_subpath(project_subpath: str | Path) -> Path:
    """Return the absolute path to the project subpath that exists, either in the current `bqetl` project or the main `bqetl` project."""
    relative_project_subpath = Path(str(project_subpath).removeprefix("/"))

    if bqetl_project_root := get_bqetl_project_root():
        absolute_project_subpath = bqetl_project_root / relative_project_subpath
        if absolute_project_subpath.exists():
            return absolute_project_subpath

    # Fall back to checking the main `bqetl` project if necessary.
    if ROOT != bqetl_project_root:
        root_project_subpath = ROOT / relative_project_subpath
        if root_project_subpath.exists():
            return root_project_subpath

    raise FileNotFoundError(f"Project subpath not found: {project_subpath}")


def render(
    sql_filename,
    template_folder=".",
    format=True,
    imports=[],
    **kwargs,
) -> str:
    """Render a given template query using Jinja."""
    template_folder_path = Path(template_folder)
    path = template_folder_path / sql_filename
    skip_patterns = ConfigLoader.get("render", "skip", fallback=[])
    skip = {
        file
        for pat in skip_patterns
        for file in glob.glob(
            pat,
            recursive=True,
        )
    }
    test_project = ConfigLoader.get("default", "test_project")
    if test_project and f"/{test_project}/" in str(path):
        from bigquery_etl.util.target import MANIFEST_FILENAME

        manifest_path = template_folder_path / MANIFEST_FILENAME
        if manifest_path.is_file():
            try:
                manifest = yaml.safe_load(manifest_path.read_text()) or {}
            except (yaml.YAMLError, OSError) as e:
                click.echo(
                    f"Warning: could not read manifest {manifest_path}: {e}",
                    err=True,
                )
                manifest = {}
            src_proj = manifest.get("source_project")
            src_ds = manifest.get("source_dataset")
            src_table = manifest.get("source_table")
            if src_proj and src_ds and src_table:
                source_equivalent = (
                    f"sql/{src_proj}/{src_ds}/{src_table}/{sql_filename}"
                )
                if any(
                    fnmatch.fnmatchcase(source_equivalent, pat) for pat in skip_patterns
                ):
                    skip.add(str(path))

    if any(s in str(path) for s in skip):
        rendered = path.read_text()
    else:
        if sql_filename == "checks.sql":
            # make macros available by creating a temporary file and pasting macro definition
            # alongside checks.
            # it is not possible to use `include` or `import` since the macros live in a different
            # directory than the checks Jinja template.
            with tempfile.NamedTemporaryFile(mode="w+") as tmp_checks_file:
                macro_imports = "\n".join(
                    [
                        macro_file.read_text()
                        for macro_file in CHECKS_MACROS_DIR.glob("*")
                    ]
                )
                checks_template = Path(str(tmp_checks_file.name))
                checks_template.write_text(
                    macro_imports
                    + "\n"
                    + (template_folder_path / sql_filename).read_text()
                )

                file_loader = FileSystemLoader(f"{str(checks_template.parent)}")
                env = Environment(loader=file_loader)
                main_sql = env.get_template(checks_template.name)
        else:
            # Add the bigquery-etl project root to the search path to support Jinja imports/includes.
            file_loader_search_paths = [template_folder_path, ROOT]
            # Also dynamically detect the project root so imports/includes in the private-bigquery-etl repo work.
            if bqetl_project_root := get_bqetl_project_root():
                if bqetl_project_root not in file_loader_search_paths:
                    file_loader_search_paths.append(bqetl_project_root)
            file_loader = FileSystemLoader(file_loader_search_paths)
            env = Environment(loader=file_loader)
            main_sql = env.get_template(sql_filename)

        template_vars = DEFAULT_QUERY_TEMPLATE_VARS | kwargs
        rendered = main_sql.render(**template_vars)

    if format:
        rendered = reformat(rendered)
    return rendered


def get_table_dir(output_dir, full_table_id, parts=2):
    """Return the output directory for a given table id."""
    return Path(os.path.join(output_dir, *list(full_table_id.split(".")[-parts:])))


def rewrite_sql_tests(
    source_tests_dir: Path, target_tests_dir: Path, id_map: Dict[str, str]
) -> None:
    """Rewrite an ETL/view's SQL tests into the target directory, renaming their source table/view IDs per `id_map`.

    The source/target directories may be the same to rewrite in place, in which case
    only files referencing a renamed ID are changed.
    """
    in_place = source_tests_dir.resolve() == target_tests_dir.resolve()
    if in_place:
        # In case the same directory was specified in different ways, just use one variant for accurate path comparisons.
        target_tests_dir = source_tests_dir
    else:
        target_tests_dir.mkdir(parents=True, exist_ok=True)
        # Copy any subdirectories as is (e.g. fixtures for Python ETL tests).
        for source_tests_subdir in (
            d
            for d in source_tests_dir.iterdir()
            if d.is_dir() and d.name != "__pycache__"
        ):
            shutil.copytree(
                source_tests_subdir,
                target_tests_dir / source_tests_subdir.name,
                dirs_exist_ok=True,
                ignore=shutil.ignore_patterns("__pycache__"),
            )

    for source_file in sorted(f for f in source_tests_dir.iterdir() if f.is_file()):
        target_file = target_tests_dir / source_file.name
        if source_file.name.startswith("test_") and source_file.suffix == ".yaml":
            test = yaml.safe_load(source_file.read_text())
            sources = test.get("sources") or {}
            if any(source_id in id_map for source_id in sources):
                test["sources"] = {id_map.get(k, k): v for k, v in sources.items()}
                target_file.write_text(
                    yaml.safe_dump(test, sort_keys=False, allow_unicode=True)
                )
            elif not in_place:
                shutil.copy2(source_file, target_file)
        elif source_file.name.endswith(".schema.yaml"):
            source_id = source_file.name.removesuffix(".schema.yaml")
            if target_id := id_map.get(source_id):
                target_file = target_tests_dir / f"{target_id}.schema.yaml"
            if target_file != source_file:
                shutil.copy2(source_file, target_file)
                if in_place:
                    source_file.unlink()
        elif not in_place:
            shutil.copy2(source_file, target_file)


def write_sql(output_dir, full_table_id, basename, sql, skip_existing=False):
    """Write out a query to a location based on the table ID.

    :param output_dir:    Base target directory (probably sql/moz-fx-data-shared-prod/)
    :param full_table_id: Table ID in project.dataset.table form
    :param basename:      The name to give the written file (like query.sql)
    :param sql:           The query content to write out
    :param skip_existing: Whether to skip an existing file rather than overwriting it
    """
    d = get_table_dir(output_dir, full_table_id)
    d.mkdir(parents=True, exist_ok=True)
    target = d / basename
    if skip_existing and target.exists():
        logging.info(f"Not writing {target} because it already exists")
        return
    logging.info(f"Writing {target}")
    with target.open("w") as f:
        f.write(sql)
        f.write("\n")


def alter_sql_for_sqlglot(sql: str) -> str:
    """Alter the specified SQL to avoid issues SQLGlot has with some SQL syntax."""
    # sqlglot parses UDFs with keyword names incorrectly:
    # https://github.com/tobymao/sqlglot/issues/3332
    sql = re.sub(
        r"\.(true|false|null)\(",
        r".`\1`(",
        sql,
        flags=re.IGNORECASE,
    )

    return sql


def qualify_table_references_in_file(path: Path) -> str:
    """Add project id and dataset id to table/view references and persistent udfs in a given query.

    e.g.:
    `table` -> `target_project.default_dataset.table`
    `dataset.table` -> `target_project.dataset.table`

    This allows a query to run in a different project than the sql dir it is located in
    while referencing the same tables.
    """
    # sqlglot cannot handle scripts with variables and control statements
    if re.search(
        r"^\s*DECLARE\b", path.read_text(), flags=re.MULTILINE
    ) or path.name in ("script.sql", "udf.sql"):
        raise NotImplementedError(
            "Cannot qualify table_references of query scripts or UDFs"
        )

    # INFORMATION_SCHEMA views that can be dataset qualified
    # https://cloud.google.com/bigquery/docs/information-schema-intro#dataset_qualifier
    # used to make a best-effort attempt to qualify with dataset when appropriate
    DATASET_QUALIFIED_INFO_SCHEMA_VIEWS = (
        "COLUMNS",
        "COLUMN_FIELD_PATHS",
        "MATERIALIZED_VIEWS",
        "PARAMETERS",
        "PARTITIONS",
        "ROUTINES",
        "ROUTINE_OPTIONS",
        "TABLES",
        "TABLE_OPTIONS",
        "VIEWS",
    )

    # determine the default target project and dataset from the path
    target_project = Path(path).parent.parent.parent.name
    default_dataset = Path(path).parent.parent.name

    # sqlglot doesn't support Jinja, so we need to render the queries and
    # init queries to raw SQL
    sql_query = render(
        path.name,
        template_folder=path.parent,
        format=False,
        **DEFAULT_QUERY_TEMPLATE_VARS,
    )
    init_query = render(
        path.name,
        template_folder=path.parent,
        format=False,
        is_init=lambda: True,
        metrics=MetricHub(),
    )
    # use sqlglot to get the SQL AST
    init_query_statements = sqlglot.parse(
        alter_sql_for_sqlglot(init_query),
        read="bigquery",
    )
    sql_query_statements = sqlglot.parse(
        alter_sql_for_sqlglot(sql_query),
        read="bigquery",
    )

    # tuples of (table identifier, replacement string)
    table_replacements: Set[Tuple[str, str]] = set()

    # find all non-fully qualified table/view references including backticks
    for query in [init_query_statements, sql_query_statements]:
        for statement in query:
            if statement is None:
                continue

            cte_names = {
                cte.alias_or_name.lower() for cte in statement.find_all(sqlglot.exp.CTE)
            }

            table_aliases = {
                cte.alias_or_name.lower()
                for cte in statement.find_all(sqlglot.exp.TableAlias)
            }

            for table_expr in statement.find_all(sqlglot.exp.Table):
                # existing table ref including backticks without alias
                table_expr.set("alias", "")
                # as of sqlglot 26, dialect=bigquery puts backticks at only start and end
                # if every part is quoted, so using dialect=None
                reference_string = table_expr.sql(dialect=None).replace('"', "`?")

                matched_cte = [
                    re.match(
                        rf"^{cte}(?![a-zA-Z0-9_])",
                        reference_string.replace("`", "").lower(),
                    )
                    for cte in cte_names.union(table_aliases)
                ]
                if any(matched_cte):
                    continue

                # as of sqlglot 26, INFORMATION_SCHEMA.{VIEW_NAME} is parsed together as a table name
                if table_expr.name.startswith("INFORMATION_SCHEMA."):
                    if table_expr.db.lower().startswith("region-"):
                        project_name = table_expr.catalog or target_project
                        dataset_name = table_expr.db
                    elif (
                        table_expr.name.split(".")[1]
                        in DATASET_QUALIFIED_INFO_SCHEMA_VIEWS
                    ):  # add project and dataset
                        project_name = target_project
                        dataset_name = table_expr.db or default_dataset
                    else:  # just add project
                        project_name = ""
                        dataset_name = table_expr.db or target_project
                elif table_expr.catalog == "":  # no project id
                    project_name = target_project
                    dataset_name = table_expr.db or default_dataset
                else:  # project id exists
                    continue

                # fully qualified table ref
                replacement_string = f"`{project_name}{'.' if project_name else ''}{dataset_name}.{table_expr.name}`"

                table_replacements.add((reference_string, replacement_string))

    updated_query = path.read_text()

    for identifier, replacement in table_replacements:
        if identifier.count(".") == 0:
            # if no dataset and project, only replace if it follows a FROM, JOIN, or implicit cross join
            regex = (
                r"(?P<from>(FROM|JOIN)\s+)"
                r"(?P<cross_join>[a-zA-Z0-9_`.\-]+\s*,\s*)?"
                rf"{identifier}(?![a-zA-Z0-9_`.])"
            )
            replacement = r"\g<from>\g<cross_join>" + replacement
        else:
            identifier = identifier.replace(".", r"\.")
            # ensure match is against the full identifier and no project id already
            regex = rf"(?<![a-zA-Z0-9_`.]){identifier}(?![a-zA-Z0-9_`.])"

        updated_query = re.sub(
            re.compile(regex),
            replacement,
            updated_query,
        )

    # replace udfs from udf/udf_js that do not have a project qualifier
    regex = r"(?<![a-zA-Z0-9_.])`?(?P<dataset>udf(_js)?)`?\.`?(?P<name>[a-zA-Z0-9_]+)`?"
    updated_query = re.sub(
        re.compile(regex),
        rf"`{target_project}.\g<dataset>.\g<name>`",
        updated_query,
    )

    return updated_query


def extract_last_group_by_from_query(
    sql_path: Optional[Path] = None, sql_text: Optional[str] = None
):
    """Return the list of columns in the latest group by of a query."""
    if not sql_path and not sql_text:
        raise click.ClickException(
            "Extracting GROUP BY from query failed due to sql file"
            " or sql text not available."
        )

    if sql_path:
        try:
            query_text = sql_path.read_text()
        except (FileNotFoundError, OSError):
            raise click.ClickException(f'Failed to read query from: "{sql_path}."')
    else:
        query_text = str(sql_text)
    group_by_list = []

    # Remove single and multi-line comments (/* */), trailing semicolon if present and normalize whitespace.
    query_text = re.sub(r"/\*.*?\*/", "", query_text, flags=re.DOTALL)
    query_text = re.sub(r"--[^\n]*\n", "\n", query_text)
    query_text = re.sub(r"\s+", " ", query_text).strip()
    if query_text.endswith(";"):
        query_text = query_text[:-1].strip()

    last_group_by_original = re.search(
        r"(?i){}(?!.*{})".format(re.escape("GROUP BY"), re.escape("GROUP BY")),
        query_text,
        re.DOTALL,
    )

    if last_group_by_original:
        group_by = query_text[last_group_by_original.end() :].lstrip()
        # Remove parenthesis, closing parenthesis, LIMIT, ORDER BY and text after those. Remove also opening parenthesis.
        group_by = (
            re.sub(r"(?i)[\n\)].*|LIMIT.*|ORDER BY.*", "", group_by)
            .replace("(", "")
            .strip()
        )
        if group_by:
            group_by_list = group_by.replace(" ", "").replace("\n", "").split(",")
    return group_by_list


class TempDatasetReference(bigquery.DatasetReference):
    """Extend DatasetReference to simplify generating temporary tables."""

    def __init__(self, *args, **kwargs):
        """Issue warning if dataset does not start with '_'."""
        super().__init__(*args, **kwargs)
        if not self.dataset_id.startswith("_"):
            warnings.warn(
                f"temp dataset {self.dataset_id!r} doesn't start with _"
                ", web console will not consider resulting tables temporary"
            )

    def temp_table(self) -> bigquery.TableReference:
        """Generate a temporary table and return the specified date partition.

        Generates a table name that looks similar to, but won't collide with, a
        server assigned table and that the web console will consider temporary.

        In order for query results to use time partitioning, clustering, or an
        expiration other than 24 hours, destination table must be explicitly set.
        Destination must be generated locally and never collide with server
        assigned table names, because server-assigned tables cannot be modified.
        Server assigned tables for a dry_run query cannot be reused as that
        constitutes a modification. Table expiration can't be set in the query job
        config, but it can be set via a CREATE TABLE statement.

        Server assigned tables have names that start with "anon" and follow with
        either 40 hex characters or a uuid replacing "-" with "_", and cannot be
        modified (i.e. reused).

        The web console considers a table temporary if the dataset name starts with
        "_" and table_id starts with "anon" and is followed by at least one
        character.
        """
        return self.table(f"anon{uuid4().hex}")


@cache
def is_running_under_coding_agent():
    """Check if `bqetl` is running under a coding agent."""
    # Based on https://searchfox.org/firefox-main/rev/a771bf78b90de89e0ea9d17caaa64ffa240ecd7e/python/mozbuild/mozbuild/util.py#74-80
    return bool(
        os.environ.get("CLAUDECODE")
        or os.environ.get("CODEX_SANDBOX")
        or os.environ.get("GEMINI_CLI")
        or os.environ.get("OPENCODE")
    )


# Set from the CLI group callback once the `--target` (or BQETL_TARGET /
# default_target) has been resolved, so the coding-agent gate can tell whether
# the current invocation is scoped to a non-prod target.
_resolved_target_project: Optional[str] = None


def get_dev_project_allowlist() -> Tuple[str, ...]:
    """Non-prod projects coding agents may target, from `bqetl_project.yaml`.

    Strict allow-list; defaults to empty (deny) if unset.
    """
    return tuple(
        ConfigLoader.get("coding_agents", "dev_project_allowlist", fallback=[])
    )


def set_resolved_target_project(project_id: Optional[str]) -> None:
    """Record the resolved target project for the coding-agent gate."""
    global _resolved_target_project
    _resolved_target_project = project_id


_CLOUD_PLATFORM_SCOPE = "https://www.googleapis.com/auth/cloud-platform"

# Set by the CLI when a target impersonates a service account, and unset by
# --no-impersonate, so it records whether this invocation wants impersonation.
# Child processes inherit it, which is how spawned pool workers know to install
# the `enable_impersonation` wrapper for themselves.
IMPERSONATE_ENV_VAR = "CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT"


def enable_impersonation(target_principal: str) -> None:
    """Impersonate `target_principal` for all google-cloud clients in this process.

    `google.auth.default()` (used by every `bigquery.Client()`) ignores the
    gcloud `IMPERSONATE_ENV_VAR` env var, so we wrap it to return impersonated
    credentials built from the caller's ADC.
    """
    current = google.auth.default
    # Unwrap if already wrapped so re-targeting doesn't stack/recurse.
    original = getattr(current, "_bqetl_original_default", current)

    def _impersonated_default(scopes=None, request=None, **kwargs):
        source_credentials, project_id = original()
        # Refresh the source first: impersonated-credential refresh calls
        # source._refresh_token(request), which breaks for user ADC (whose
        # _refresh_token is the OAuth token *string*). Keeping the source valid
        # skips that branch.
        if not source_credentials.valid:
            source_credentials.refresh(google.auth.transport.requests.Request())
        creds = impersonated_credentials.Credentials(
            source_credentials=source_credentials,
            target_principal=target_principal,
            target_scopes=list(scopes) if scopes else [_CLOUD_PLATFORM_SCOPE],
        )
        return creds, project_id

    # setattr/getattr (not typed attribute access) since we're monkeypatching a
    # third-party function and stashing the original on the wrapper.
    setattr(_impersonated_default, "_bqetl_original_default", original)
    setattr(google.auth, "default", _impersonated_default)


def get_unimpersonated_credentials():
    """Return the caller's own ADC, bypassing any active impersonation wrapper.

    Use this to resolve the human operator's identity (e.g. for dataset
    ownership) so it isn't attributed to an impersonated service account.
    """
    default = getattr(
        google.auth.default, "_bqetl_original_default", google.auth.default
    )
    credentials, _ = default()
    return credentials


def is_dev_project(project_id: Optional[str]) -> bool:
    """Return whether `project_id` is an allow-listed non-prod dev/sandbox project."""
    if not project_id:
        return False
    return project_id in get_dev_project_allowlist()


def exit_if_running_under_coding_agent():
    """Exit if a coding agent runs a blocked command unsafely.

    Coding agents may run otherwise-blocked commands only when both hold:
    the invocation is scoped to an allow-listed non-prod `--target` (managed in
    `bqetl_project.yaml`, see `get_dev_project_allowlist`), and a service account
    is being impersonated (`IMPERSONATE_ENV_VAR` set).

    IMPORTANT: these checks are advisory guardrails, NOT the write boundary.
    They only inspect the resolved `--target`, but `deploy` / `query backfill`
    write to the `--project-id` / `--project_ids` they're invoked with, which
    can differ from the target (e.g. `--target dev --project-id <prod>`). The
    actual enforcement is the impersonated SA's IAM: it has no production write
    access, so writes elsewhere fail regardless of these checks. Don't extend
    trust to the project allow-list beyond "nudge agents toward a dev target".
    """
    if not is_running_under_coding_agent():
        return
    if not is_dev_project(_resolved_target_project):
        target_desc = (
            f"target project '{_resolved_target_project}'"
            if _resolved_target_project
            else "no target"
        )
        click.echo(
            "Coding agents must scope this command to a non-prod --target "
            f"(one of {', '.join(get_dev_project_allowlist())}); got {target_desc}. "
            "Set --target / BQETL_TARGET / default_target to a dev project. (Note: "
            "this checks only --target, not --project-id; the impersonated SA's "
            "IAM is what actually prevents production writes.)",
            err=True,
        )
        sys.exit(1)
    if not os.environ.get(IMPERSONATE_ENV_VAR):
        click.echo(
            "Coding agents must impersonate the sandbox service account to run "
            "this command (its IAM is what prevents production writes). Set "
            "`impersonate_service_account` on the target (and don't pass "
            "--no-impersonate).",
            err=True,
        )
        sys.exit(1)


# This flag exists so it can be overridden by pytest to allow coding agents to run tests for commands
# that would otherwise be blocked.  See the `unblock_coding_agents` fixture in the root `conftest.py`.
_BLOCK_CODING_AGENTS = True


def block_coding_agents(function: Callable) -> Callable:
    """Wrap a function so coding agents can only run it against a dev target."""

    @wraps(function)
    def wrapper(*args, **kwargs):
        if _BLOCK_CODING_AGENTS:
            exit_if_running_under_coding_agent()
        return function(*args, **kwargs)

    return wrapper
