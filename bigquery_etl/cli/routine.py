"""bigquery-etl CLI UDF command."""

import copy
import os
import re
import shutil
import string
import sys
from fnmatch import fnmatchcase
from glob import glob
from pathlib import Path

import pytest
import rich_click as click
import yaml
from google.cloud import bigquery

from ..cli.format import format
from ..cli.utils import (
    defer_option,
    is_authenticated,
    is_valid_project,
    isolated_option,
    project_id_option,
    sql_dir_option,
)
from ..config import ConfigLoader
from ..docs import validate as validate_docs
from ..format_sql.formatter import reformat
from ..routine import publish_routines
from ..routine.parse_routine import (
    PROCEDURE_FILE,
    UDF_FILE,
    RawRoutine,
    accumulate_dependencies,
    read_routine_dir,
    routine_usage_pattern,
)
from ..util import extract_from_query_path
from ..util.common import block_coding_agents, project_dirs
from ..util.target import ensure_dataset_exists, prepare_target_files

ROUTINE_NAME_RE = re.compile(r"^(?P<dataset>[a-zA-z0-9_]+)\.(?P<name>[a-zA-z0-9_]+)$")
ROUTINE_DATASET_RE = re.compile(r"^(?P<dataset>[a-zA-z0-9_]+)$")
ROUTINE_FILE_RE = re.compile(
    r"^.*/([a-zA-Z0-9-]+)/([a-zA-Z0-9_]+)/([a-zA-Z0-9_]+)/"
    r"(udf\.sql|stored_procedure\.sql)$"
)


def _routines_matching_name_pattern(pattern, sql_path, project_id):
    """Return paths to routines matching the name pattern."""
    sql_path = Path(sql_path)
    if project_id is not None:
        sql_path = sql_path / project_id

    all_sql_files = map(Path, glob(f"{sql_path}/**/*.sql", recursive=True))
    routine_files = []

    for sql_file in all_sql_files:
        match = ROUTINE_FILE_RE.match(str(sql_file))
        if match:
            project = match.group(1)
            dataset = match.group(2)
            routine_name = match.group(3)
            routine_name = f"{project}.{dataset}.{routine_name}"
            if fnmatchcase(routine_name, f"*{pattern}"):
                routine_files.append(sql_file)
            elif project_id and fnmatchcase(routine_name, f"{project_id}.{pattern}"):
                routine_files.append(sql_file)

    return routine_files


def get_project_id(ctx, project_id=None):
    """Return the project id with the option flag taking priority."""
    if project_id:
        return project_id
    default_project = ctx.obj["DEFAULT_PROJECT"]
    if default_project and is_valid_project(ctx, None, default_project):
        return default_project
    click.echo(
        "Please specify a project_id e.g. --project_id=moz-fx-data-shared-prod",
        err=True,
    )
    sys.exit(1)


@click.group(help="Commands for managing routines for internal use.")
@click.pass_context
def routine(ctx):
    """Create the CLI group for the routine command."""
    ctx.ensure_object(dict)
    ctx.obj["DEFAULT_PROJECT"] = ConfigLoader.get("default", "project")


@click.group(help="Commands for managing public mozfun routines.")
@click.pass_context
def mozfun(ctx):
    """Create the CLI group for the mozfun command."""
    ctx.ensure_object(dict)
    ctx.obj["DEFAULT_PROJECT"] = ConfigLoader.get("routine", "project")


@routine.command(help="""Create a new routine. Specify whether the routine is a UDF or
    stored procedure by adding a --udf or --stored_prodecure flag.

    Examples:

    \b
    # Create a UDF
    ./bqetl routine create --udf udf.array_slice

    \b
    # Create a stored procedure
    ./bqetl routine create --stored_procedure udf.events_daily

    \b
    # Create a UDF in a project other than shared-prod
    ./bqetl routine create --udf udf.active_last_week --project=moz-fx-data-marketing-prod
    """)
@click.argument("name")
@sql_dir_option
@project_id_option()
@click.option("--udf", "-u", is_flag=True, help="Create a new UDF", default=False)
@click.option(
    "--stored_procedure",
    "--stored-procedure",
    "-p",
    is_flag=True,
    help="Create a new stored procedure",
    default=False,
)
@click.pass_context
def create(ctx, name, sql_dir, project_id, udf, stored_procedure):
    """CLI command for creating a new routine."""
    if (udf is False and stored_procedure is False) or (udf and stored_procedure):
        click.echo(
            "Please specify if new routine is a UDF or stored procedure by adding "
            "either a --udf or --stored_prodecure flag: "
            "bqetl routine create <dataset>.<name> --udf/--stored_procedure",
            err=True,
        )
        sys.exit(1)

    project_id = get_project_id(ctx, project_id)

    # create directory structure
    try:
        match = ROUTINE_NAME_RE.match(name)
        name = match.group("name")
        dataset = match.group("dataset")
    except AttributeError:
        click.echo("New routine must be named like: <dataset>.<routine_name>")
        sys.exit(1)

    routine_path = Path(sql_dir) / project_id / dataset / name
    routine_path.mkdir(parents=True)

    assert_udf_qualifier = "" if project_id == "mozfun" else "mozfun."

    # create SQL file with UDF definition
    if udf:
        routine_file = routine_path / UDF_FILE
        routine_file.write_text(reformat(f"""
                -- Definition for {dataset}.{name}
                -- For more information on writing UDFs see:
                -- https://docs.telemetry.mozilla.org/cookbooks/bigquery/querying.html
                CREATE OR REPLACE FUNCTION {dataset}.{name}()
                RETURNS BOOLEAN AS (
                    TRUE
                );

                -- Tests
                SELECT {assert_udf_qualifier}assert.true({dataset}.{name}())
                """) + "\n")
    elif stored_procedure:
        stored_procedure_file = routine_path / PROCEDURE_FILE
        stored_procedure_file.write_text(reformat(f"""
                -- Definition for {dataset}.{name}
                CREATE OR REPLACE PROCEDURE {dataset}.{name}()
                BEGIN

                END;

                -- Tests
                SELECT {assert_udf_qualifier}assert.true({dataset}.{name}())
                """) + "\n")

    # create default metadata.yaml
    metadata_file = routine_path / "metadata.yaml"
    metadata = {
        "friendly_name": string.capwords(name.replace("_", " ")),
        "description": "Please provide a description for the routine",
    }
    metadata_file.write_text(yaml.dump(metadata))

    # create stub README.md
    readme_file = routine_path / "README.md"
    readme_file.write_text(
        (
            "\n".join(
                map(
                    lambda line: line.lstrip(),
                    """
            <!--
            This is a short README for your routine, you can add any extra
            documentation or examples that a user might want to see when
            viewing the documentation at https://mozilla.github.io/bigquery-etl

            You can embed an SQL file into your README using the following
            syntax:

            @sql(../examples/fenix_app_info.sql)
            -->
            """.split("\n"),
                )
            )
        )
        + "\n"
    )


mozfun.add_command(copy.copy(create))
mozfun.commands["create"].help = """
Create a new mozfun routine. Specify whether the routine is a UDF or
stored procedure by adding a --udf or --stored_prodecure flag. UDFs
are added to the `mozfun` project.

Examples:

\b
# Create a UDF
./bqetl mozfun create --udf bytes.zero_right

\b
# Create a stored procedure
./bqetl mozfun create --stored_procedure event_analysis.events_daily
"""


@routine.command(help="""Get routine information.

    Examples:

    \b
    # Get information about all internal routines in a specific dataset
    ./bqetl routine info udf.*

    \b
    # Get usage information of specific routine
    ./bqetl routine info --usages udf.get_key
    """)
@click.argument("name", required=False)
@sql_dir_option
@project_id_option()
@click.option("--usages", "-u", is_flag=True, help="Show routine usages", default=False)
@click.pass_context
def info(ctx, name, sql_dir, project_id, usages):
    """CLI command for returning information about routines."""
    project_id = get_project_id(ctx, project_id)

    if name is None:
        name = "*.*"

    routine_files = _routines_matching_name_pattern(name, sql_dir, project_id)

    for routine_file in routine_files:
        routine_file_path = Path(routine_file)
        routine_name = routine_file_path.parent.name
        routine_dataset = routine_file_path.parent.parent.name
        routine_project = routine_file_path.parent.parent.parent.name

        try:
            metadata = yaml.safe_load(open(routine_file_path.parent / "metadata.yaml"))
        except FileNotFoundError:
            metadata = None

        click.secho(f"{routine_project}.{routine_dataset}.{routine_name}", bold=True)
        click.echo(f"path: {routine_file_path}")

        if metadata is None:
            click.echo("No metadata")
        else:
            click.echo(f"description: {metadata['description']}")

        no_usages = True
        if usages:
            # find routine usages in SQL files
            click.echo("usages: ")
            sql_files = [
                p
                for project in project_dirs()
                for p in map(Path, glob(f"{project}/**/*.sql", recursive=True))
            ]
            for sql_file in sql_files:
                if f"{routine_dataset}.{routine_name}" in sql_file.read_text():
                    no_usages = False
                    click.echo(f"  {sql_file}")

            if no_usages:
                click.echo("  No usages.")

        click.echo("")


mozfun.add_command(copy.copy(info))
mozfun.commands["info"].help = """Get mozfun routine information.

Examples:

\b
# Get information about all internal routines in a specific dataset
./bqetl mozfun info hist.*

\b
# Get usage information of specific routine
./bqetl mozfun info --usages hist.mean
"""


@routine.command(
    help="""Validate formatting of routines and run tests.

    Examples:

    \b
    # Validate all routines
    ./bqetl routine validate

    \b
    # Validate selected routines
    ./bqetl routine validate udf.*
    """,
)
@click.argument("name", required=False)
@sql_dir_option
@project_id_option()
@click.option(
    "--docs-only",
    "--docs_only",
    default=False,
    is_flag=True,
    help="Only validate docs.",
)
@click.pass_context
def validate(ctx, name, sql_dir, project_id, docs_only):
    """Validate routines by formatting and running tests."""
    project_id = get_project_id(ctx, project_id)

    if name is None:
        name = "*.*"

    routine_files = _routines_matching_name_pattern(name, sql_dir, project_id)

    ctx.invoke(validate_docs, project_dirs=project_dirs(project_id))

    if not docs_only:
        for routine_file in routine_files:
            ctx.invoke(format, paths=[str(routine_file.parent)], check=True)
            pytest.main([str(routine_file.parent)])


mozfun.add_command(copy.copy(validate))
mozfun.commands[
    "validate"
].help = """Validate formatting of mozfun routines and run tests.

Examples:

\b
# Validate all routines
./bqetl mozfun validate

\b
# Validate selected routines
./bqetl mozfun validate hist.*
"""


@routine.command(
    help="""Publish routines to BigQuery. Requires service account access.

    Coding agents may only run this against an allow-listed dev `--target` while impersonating a sandbox service account.

    Examples:

    \b
    # Publish all routines
    ./bqetl routine publish

    \b
    # Publish selected routines
    ./bqetl routine validate udf.*
    """,
)
@block_coding_agents
@click.argument("name", required=False)
@project_id_option()
@sql_dir_option
@click.option(
    "--dependency-dir",
    "--dependency_dir",
    default=ConfigLoader.get("routine", "dependency_dir"),
    help="The directory JavaScript dependency files for UDFs are stored.",
)
@click.option(
    "--gcs-bucket",
    "--gcs_bucket",
    default=ConfigLoader.get("routine", "publish", "gcs_bucket"),
    help="The GCS bucket where dependency files are uploaded to.",
)
@click.option(
    "--gcs-path",
    "--gcs_path",
    default=ConfigLoader.get("routine", "publish", "gcs_path"),
    help="The GCS path in the bucket where dependency files are uploaded to.",
)
@click.option(
    "--dry_run/--no_dry_run", "--dry-run/--no-dry-run", help="Dry run publishing udfs."
)
@defer_option()
@isolated_option()
@click.pass_context
def publish(
    ctx,
    name,
    project_id,
    sql_dir,
    dependency_dir,
    gcs_bucket,
    gcs_path,
    dry_run,
    defer_to_target,
    isolated,
):
    """Publish routines."""
    project_id = get_project_id(ctx, project_id)
    target = ctx.obj.get("target") if ctx.obj else None

    public = False

    if defer_to_target and isolated:
        raise click.UsageError(
            "--defer-to-target and --isolated are mutually exclusive."
        )

    if not is_authenticated():
        click.echo("User needs to be authenticated to publish routines.", err=True)
        sys.exit(1)

    if target and target.project_id != project_id:
        _publish_to_target(
            target,
            project_id,
            sql_dir,
            dependency_dir,
            gcs_bucket,
            gcs_path,
            defer_to_target,
            isolated,
            pattern=name,
            dry_run=dry_run,
        )
    else:
        click.echo(f"Publish routines to {project_id}")
        for target_dir in project_dirs(project_id):
            publish_routines.publish(
                target_dir,
                project_id,
                dependency_dir,
                gcs_bucket,
                gcs_path,
                public,
                pattern=name,
                dry_run=dry_run,
            )
        click.echo(f"Published routines to {project_id}")


def _publish_to_target(
    target,
    source_project_id,
    sql_dir,
    dependency_dir,
    gcs_bucket,
    gcs_path,
    defer_to_target,
    isolated=False,
    pattern=None,
    routine_files=None,
    dry_run=False,
    deployed_source_identities=None,
):
    """Publish routines to a --target environment."""
    if routine_files is None:
        # discover routine files under the source project
        source_dir = Path(sql_dir) / source_project_id
        routine_files = [
            Path(p)
            for p in glob(f"{source_dir}/**/*.sql", recursive=True)
            if ROUTINE_FILE_RE.match(p)
        ]

        if pattern:
            routine_files = [
                f
                for f in routine_files
                if fnmatchcase(".".join(extract_from_query_path(f)), f"*{pattern}")
            ]

    if not routine_files:
        click.echo(
            f"No routines found matching the specified criteria in {source_project_id}."
        )
        return

    if dependency_dir and os.path.exists(dependency_dir):
        publish_routines.push_dependencies_to_gcs(
            gcs_bucket, gcs_path, dependency_dir, target.project_id
        )

    target_files = prepare_target_files(
        routine_files,
        sql_dir,
        source_project_id,
        target,
        defer_to_target=defer_to_target,
        isolated=isolated,
        auto_deploy=False,
        deployed_source_identities=deployed_source_identities,
    )

    # ensure target datasets exist
    client = bigquery.Client(project=target.project_id)
    seen_datasets: set = set()
    for target_file in target_files:
        project, dataset, _ = extract_from_query_path(target_file)
        dataset_ref = f"{project}.{dataset}"
        if dataset_ref not in seen_datasets:
            seen_datasets.add(dataset_ref)
            ensure_dataset_exists(client, dataset_ref)

    # qualify references to UDFs not being published so they resolve to prod
    source_dir = str(Path(sql_dir) / source_project_id)
    all_source_routines = read_routine_dir(source_dir)
    target_routine_names = set()
    for tf in target_files:
        _, ds, nm = extract_from_query_path(tf)
        target_routine_names.add(f"{ds}.{nm}")

    for target_file in target_files:
        sql = target_file.read_text()
        for routine_name in all_source_routines:
            if routine_name in target_routine_names:
                continue
            pattern = routine_usage_pattern(routine_name, source_project_id)
            sql = pattern.sub(f"`{source_project_id}`.{routine_name}", sql)
        target_file.write_text(sql)

    # publish each copied routine directly
    click.echo(f"Publish routines to {target.project_id} (target: {target.name})")
    client = bigquery.Client(project=target.project_id)
    raw_routines = [RawRoutine.from_file(f) for f in target_files]
    known_udfs = [r.name for r in raw_routines]

    # Topologically sort so dependencies are published before dependents.
    raw_routines_by_name = {r.name: r for r in raw_routines}
    ordered_names: list = []
    for r in raw_routines:
        ordered_names = accumulate_dependencies(
            ordered_names, raw_routines_by_name, r.name
        )
    raw_routines = [
        raw_routines_by_name[n] for n in ordered_names if n in raw_routines_by_name
    ]

    results = {}
    for raw_routine in raw_routines:
        routine_id = f"{target.project_id}.{raw_routine.name}"
        try:
            publish_routines.publish_routine(
                raw_routine,
                client,
                target.project_id,
                gcs_bucket,
                gcs_path,
                known_udfs,
                is_public=False,
                dry_run=dry_run,
            )
            results[routine_id] = ("success", None)
        except Exception as e:
            results[routine_id] = ("failed", str(e))
            click.echo(f"✗ {routine_id} (failed: {e})", err=True)
    click.echo(f"Published routines to {target.project_id}")
    return results


mozfun.add_command(copy.copy(publish))
mozfun.commands["publish"].help = """Publish mozfun routines. This command is used
by Airflow only.

Coding agents may only run this against an allow-listed dev `--target` while impersonating a sandbox service account.
"""


@routine.command(
    help="""Rename routine or routine dataset. Replaces all usages in queries with
    the new name.

    Examples:

    \b
    # Rename routine
    ./bqetl routine rename udf.array_slice udf.list_slice

    \b
    # Rename routine matching a specific pattern
    ./bqetl routine rename udf.array_* udf.list_*
    """,
)
@click.argument("name", required=True)
@click.argument("new_name", required=True)
@sql_dir_option
@project_id_option()
@click.pass_context
def rename(ctx, name, new_name, sql_dir, project_id):
    """Rename routines based on pattern."""
    project_id = get_project_id(ctx, project_id)

    routine_files = _routines_matching_name_pattern(name, sql_dir, project_id)

    if ROUTINE_NAME_RE.match(new_name) and len(routine_files) <= 1:
        # rename routines
        match = ROUTINE_NAME_RE.match(new_name)
        new_routine_name = match.group("name")
        new_routine_dataset = match.group("dataset")
    elif ROUTINE_DATASET_RE.match(new_name):
        # rename routines dataset
        match = ROUTINE_DATASET_RE.match(new_name)
        new_routine_name = None
        new_routine_dataset = match.group("dataset")
    else:
        click.echo("Invalid rename naming patterns.")
        sys.exit(1)

    for routine_file in routine_files:
        # move to new directories
        old_full_routine_name = (
            f"{routine_file.parent.parent.name}.{routine_file.parent.name}"
        )

        if new_routine_name and new_routine_dataset:
            source = routine_file.parent
            destination = (
                routine_file.parent.parent.parent
                / new_routine_dataset
                / new_routine_name
            )
            new_full_routine_name = f"{new_routine_dataset}.{new_routine_name}"
        else:
            source = routine_file.parent.parent
            destination = routine_file.parent.parent.parent / new_routine_dataset
            new_full_routine_name = f"{new_routine_dataset}.{routine_file.parent.name}"

        if source.exists():
            os.makedirs(destination.parent, exist_ok=True)
            shutil.move(source, destination)

        # replace usages
        all_sql_files = [
            p
            for project in project_dirs()
            for p in map(Path, glob(f"{project}/**/*.sql", recursive=True))
        ]

        for sql_file in all_sql_files:
            sql = sql_file.read_text()

            replaced_sql = sql.replace(
                f"{old_full_routine_name}(", f"{new_full_routine_name}("
            )
            sql_file.write_text(replaced_sql)

        click.echo(f"Renamed {old_full_routine_name} to {new_full_routine_name}")


mozfun.add_command(copy.copy(rename))
mozfun.commands["rename"].help = """Rename mozfun routine or mozfun routine dataset.
Replaces all usages in queries with the new name.

Examples:

\b
# Rename routine
./bqetl mozfun rename hist.extract hist.ext

\b
# Rename routine matching a specific pattern
./bqetl mozfun rename *.array_* *.list_*

\b
# Rename routine dataset
./bqetl mozfun rename hist.* histogram.*
"""
