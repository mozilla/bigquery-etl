"""Expire managed tables whose directories were deleted from the repo.

Deletion PRs only remove files. This gives the tables left in BigQuery an
expiration, and takes it off again if their directories come back in time. It's
the last step after `metadata deprecate` and deletion, run daily in Airflow.
"""

from collections import Counter
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from multiprocessing.pool import ThreadPool
from pathlib import Path

import click
from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from bigquery_etl.metadata.publish_metadata import MANAGED_LABEL

# Marks tables this job expired, with the date they were found orphaned.
ORPHANED_LABEL = "orphaned_on"
SKIPPED_DATASET_SUFFIXES = ("_live", "_stable")
# Written by private-bigquery-etl's CI into its image's merged sql dir; no repo or
# CI artifact has it. bigquery-etl's sql dir must never have it.
MERGED_TREE_MARKER = ".private-bigquery-etl"
# 30 day default expiration
EXPIRATION_PERIOD = 30
# min age (in days) of tables to expire. This is to prevent a potential race when
# a new table is created between an image build and SQL generation completing.
MIN_TABLE_AGE = 1


def expected_tables(sql_dir: str, project: str) -> set[str]:
    """Return project.dataset.name for every table directory in sql_dir.

    Any directory counts, even an empty one.
    """
    return {
        f"{project}.{path.parent.name}.{path.name}"
        for path in (Path(sql_dir) / project).glob("*/*")
        if path.is_dir()
    }


def list_managed_tables(client: bigquery.Client, dataset: str) -> dict[str, bool]:
    """Return the managed tables in a dataset, and whether they have orphaned_on."""
    rows = client.query(f"""
        SELECT
          table_catalog || "." || table_schema || "." || table_name AS table_id,
          CONTAINS_SUBSTR(option_value, 'STRUCT("{ORPHANED_LABEL}",') AS orphaned
        FROM
          `{dataset}.INFORMATION_SCHEMA.TABLES`
        INNER JOIN
          `{dataset}.INFORMATION_SCHEMA.TABLE_OPTIONS`
        USING
          (table_catalog, table_schema, table_name)
        WHERE
          table_type != "VIEW"
          AND option_name = "labels"
          AND CONTAINS_SUBSTR(option_value, 'STRUCT("{MANAGED_LABEL}", "")')
    """).result()
    return {row.table_id: row.orphaned for row in rows}


def _table_id(table: bigquery.Table) -> str:
    """Return project.dataset.table of a table."""
    return f"{table.project}.{table.dataset_id}.{table.table_id}"


def is_merged_tree(sql_dir: str) -> bool:
    """Return True if sql_dir is the merged public and private tree.

    Only the sql dir in private-bigquery-etl's image has the marker, so this checks
    the tree being compared, not just the image it runs in.
    """
    return (Path(sql_dir) / MERGED_TREE_MARKER).is_file()


def _get_table(client: bigquery.Client, table_id: str) -> bigquery.Table | None:
    """Return a table, or None if it was dropped since it was listed."""
    try:
        return client.get_table(table_id)
    except NotFound:
        return None


def clean_orphaned_tables(
    client: bigquery.Client,
    project: str,
    sql_dir: str,
    expiration_days: int = EXPIRATION_PERIOD,
    dry_run: bool = False,
    parallelism: int = 8,
    echo: Callable[[str], None] = click.echo,
) -> None:
    """Expire managed tables without a directory, and restore those that are back.

    Raises ClickException before changing anything outside the merged tree, and at
    the end if any table or dataset failed. *_live and *_stable datasets are skipped.
    """
    if not dry_run and not is_merged_tree(sql_dir):
        raise click.ClickException(
            f"{sql_dir} has no {MERGED_TREE_MARKER} file, so it isn't the merged "
            "public and private tree. Use --dry-run to only list tables."
        )
    if not (Path(sql_dir) / project).is_dir():
        # every managed table would look orphaned
        raise click.ClickException(f"{Path(sql_dir) / project} doesn't exist")
    now = datetime.now(timezone.utc)
    expires = now + timedelta(days=expiration_days)
    expected = expected_tables(sql_dir, project)

    datasets = [
        f"{project}.{d.dataset_id}"
        for d in client.list_datasets(project)
        # raw ping data isn't managed by bqetl; skipped in case of a stray label
        if not d.dataset_id.endswith(SKIPPED_DATASET_SUFFIXES)
    ]
    errors: list[str] = []
    with ThreadPool(parallelism) as pool:
        managed: dict[str, bool] = {}
        for dataset, (tables, error) in zip(
            datasets,
            pool.starmap(
                _attempt, ((list_managed_tables, client, d) for d in datasets)
            ),
        ):
            if error:
                # its tables are neither expired nor restored
                errors.append(f"Failed to list tables in {dataset}: {error}")
            managed.update(tables or {})

        orphans = sorted(t for t in managed if t not in expected)
        found = []
        for table_id, (table, error) in zip(
            orphans,
            pool.starmap(_attempt, ((_get_table, client, t) for t in orphans)),
        ):
            if error:
                errors.append(f"Failed to get {table_id}: {error}")
            elif table is not None:  # None if dropped since it was listed
                found.append(table)
        # tables that already have expiration dates are not changed,
        # and skipping them means restore can clear expirations safely
        unexpiring = [t for t in found if t.expires is None]
        cutoff = now - timedelta(days=MIN_TABLE_AGE)
        new = [t for t in unexpiring if t.created and t.created > cutoff]
        to_expire = [t for t in unexpiring if not (t.created and t.created > cutoff)]
        # orphaned_on means this job set the expiration on an earlier run
        earlier = [t for t in found if t.expires and managed[_table_id(t)]]
        expiring = [t for t in found if t.expires and not managed[_table_id(t)]]
        to_restore = sorted(
            t for t, orphaned in managed.items() if orphaned and t in expected
        )

        for table in expiring:
            echo(
                f"Skipped {_table_id(table)}, which is already set to expire on "
                f"{table.expires:%Y-%m-%d}"
            )
        for table in new:
            echo(
                f"Skipped {_table_id(table)}, created on {table.created:%Y-%m-%d %H:%M} "
                f"UTC, which is under the {MIN_TABLE_AGE}-day minimum age"
            )
        skipped = (
            f"Skipped {len(expiring)} that are already set to expire, {len(new)} newer "
            f"than the {MIN_TABLE_AGE}-day min age, and {len(earlier)} expiring from "
            "earlier runs."
        )
        if dry_run:
            for table in to_expire:
                echo(f"Would expire {_table_id(table)} on {expires:%Y-%m-%d}")
            for table_id in to_restore:
                echo(f"Would restore {table_id}")
            echo(
                f"Would expire {len(to_expire)} tables and restore "
                f"{len(to_restore)}. {skipped}"
            )
        else:

            def expire(table: bigquery.Table) -> tuple[str, str]:
                table.expires = expires
                # keep the date it was first found orphaned
                orphaned_on = table.labels.get(ORPHANED_LABEL) or f"{now:%Y-%m-%d}"
                table.labels = {**table.labels, ORPHANED_LABEL: orphaned_on}
                client.update_table(table, ["expires", "labels"])
                return f"Expired {_table_id(table)} on {expires:%Y-%m-%d}", "expired"

            def restore(table_id: str) -> tuple[str, str]:
                if (table := _get_table(client, table_id)) is None:
                    return f"Skipped {table_id}, which no longer exists", "gone"
                table.expires = None
                # None removes the label
                table.labels = {**table.labels, ORPHANED_LABEL: None}
                client.update_table(table, ["expires", "labels"])
                return f"Restored {table_id}", "restored"

            changes = [(expire, t, _table_id(t)) for t in to_expire] + [
                (restore, t, t) for t in to_restore
            ]
            results = pool.starmap(_attempt, ((c, i) for c, i, _ in changes))
            counts: Counter[str] = Counter()
            for (_, _, name), (done, error) in zip(changes, results):
                if error:
                    errors.append(f"Failed to change {name}: {error}")
                else:
                    message, kind = done
                    echo(message)
                    counts[kind] += 1
            echo(
                f"Expired {counts['expired']} tables and restored "
                f"{counts['restored']}. {skipped}"
            )
    for error in errors:
        echo(error)
    if errors:
        raise click.ClickException(
            f"{len(errors)} tables or datasets failed, see above"
        )


def _attempt(func: Callable, *args):
    """Return (func(*args), None), or (None, the error) if it raises.

    One table or dataset failing, e.g. with a 403, shouldn't stop the rest.
    """
    try:
        return func(*args), None
    except Exception as e:
        return None, e
