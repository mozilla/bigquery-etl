"""bqetl shredder commands."""

import sys
from contextlib import redirect_stdout
from pathlib import Path

import rich_click as click

from bigquery_etl.cli.utils import is_authenticated, sql_dir_option
from bigquery_etl.config import ConfigLoader
from bigquery_etl.dryrun import get_id_token

FINDINGS_EXIT_CODE = 2


@click.group(help="Commands for the shredder config.")
def shredder():
    """Create the CLI group for the shredder command."""
    pass


def _check_credentials():
    """Exit with a clear error if dry runs can't be authenticated.

    Without credentials, resolving the stable table schemas calls sys.exit(1) with a
    generic message, and dry runs of tables without a schema.yaml fail one by one.
    """
    error = None
    if not is_authenticated():
        error = "no GCP application default credentials"
    else:
        try:
            get_id_token(ConfigLoader.get("dry_run", "function"))
        except Exception as e:
            error = f"could not get a dry run id token: {e}"
    if error:
        click.echo(
            f"Error: {error}. Dry run access is needed to resolve the stable table "
            "schemas and the columns of tables without a schema.yaml. Run "
            "`gcloud auth login --update-adc`.",
            err=True,
        )
        sys.exit(1)


@shredder.command()
@click.argument("paths", nargs=-1, type=click.Path(exists=True))
@sql_dir_option
@click.option(
    "--base-sql-dir",
    "--base_sql_dir",
    type=click.Path(exists=True, file_okay=False),
    help="Check the tables that differ between this directory and --sql-dir "
    "instead of PATHS.",
)
@click.option(
    "--json",
    "as_json",
    is_flag=True,
    default=False,
    help="Write the result as JSON instead of markdown.",
)
@click.option(
    "--output",
    type=click.Path(dir_okay=False),
    help="Write the result to this file instead of stdout.",
)
@click.option(
    "--json-output",
    "--json_output",
    type=click.Path(dir_okay=False),
    help="Also write the result as JSON to this file, e.g. to keep it as a CI "
    "artifact alongside the markdown report.",
)
def check(paths, sql_dir, base_sql_dir, as_json, output, json_output):
    """Check the shredder config of tables in a sql directory.

    Tables with an id column are checked against the deletion sources of the stable
    tables upstream of them, found by parsing the SQL. Pass table directories or
    files as PATHS, or --base-sql-dir to check every table that differs from that
    directory, e.g. the generated sql of the main branch.

    Exits 0 when there are no findings, 2 when there are findings, and anything else
    on errors. Needs dry run access but not BigQuery access.

    Examples:
    ./bqetl shredder check sql/moz-fx-data-shared-prod/fenix_derived/clients_v1
    ./bqetl shredder check --sql-dir /tmp/pr/sql --base-sql-dir /tmp/main/sql
    """
    # imported here because check imports bigquery_etl.cli.utils, which imports
    # this module through bigquery_etl.cli
    from bigquery_etl.shredder.check import (
        FindingKind,
        changed_tables,
        check_tables,
        format_json,
        format_markdown,
        tables_from_paths,
    )
    from bigquery_etl.shredder.offline_targets import ID_TOKEN_ERROR

    if bool(paths) == bool(base_sql_dir):
        raise click.UsageError("Pass either PATHS or --base-sql-dir.")
    _check_credentials()

    sql_dir = Path(sql_dir)
    # progress output from the schema download and dry runs would end up in the report
    with redirect_stdout(sys.stderr):
        if base_sql_dir:
            tables = changed_tables(sql_dir, Path(base_sql_dir))
        else:
            try:
                tables = tables_from_paths(paths, sql_dir)
            except ValueError as e:
                raise click.BadParameter(str(e), param_hint="PATHS")
        result = check_tables(tables, sql_dir)

    token_errors = [
        finding
        for finding in result.findings
        if finding.kind == FindingKind.UNRESOLVED_TABLE
        and ID_TOKEN_ERROR in finding.message
    ]
    if token_errors:
        click.echo(f"Error: {token_errors[0].message}", err=True)
        sys.exit(1)

    report = format_json(result) if as_json else format_markdown(result)
    if output:
        Path(output).write_text(report)
    else:
        click.echo(report, nl=False)
    if json_output:
        Path(json_output).write_text(format_json(result))

    if result.findings:
        click.echo(
            f"{len(result.findings)} shredder config finding(s) in "
            f"{len({finding.table for finding in result.findings})} table(s)",
            err=True,
        )
        sys.exit(FINDINGS_EXIT_CODE)
    click.echo("no shredder config findings", err=True)
