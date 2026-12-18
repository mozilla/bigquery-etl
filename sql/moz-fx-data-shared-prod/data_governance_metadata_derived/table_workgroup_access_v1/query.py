"""Inventory table-specific data-access group grants for every table in a project.

Enumerates every table and view in ``moz-fx-data-shared-prod`` via
region-scoped ``INFORMATION_SCHEMA.TABLES`` and, for each one, reads its IAM
policy to collect the GROUP members (not users or service accounts) that hold
``roles/bigquery.dataViewer``, ``roles/bigquery.dataEditor`` or
``roles/bigquery.dataOwner``. Each group email is parsed to a workgroup name
where possible
(``gcp-wg-ads--data-viewers@firefox.gcp.mozilla.com`` -> ``ads/data-viewers``).

Writes one row per table to ``table_workgroup_access_v1`` in
``data_governance_metadata_derived``, overwriting the run's ``collected_at``
date partition. Each run is a full snapshot of table-level access.

Access resolution:

* ``get_iam_policy`` on a table returns only bindings set directly on that
  table; grants inherited from the dataset (or project) level do NOT appear
  there. This job reports only what is **specific to the table**: the
  directly-granted (group, role) pairs minus those whose group the dataset
  already grants the same or a higher role (dataViewer < dataEditor <
  dataOwner; dataset grants are resolved once per dataset). Tables with nothing
  table-specific still get a row, with empty ``google_groups``/``workgroups``/
  ``group_roles``.
* Dataset-level access is inventoried separately by
  ``dataset_workgroup_access_v1``, so effective access for a table is the
  union of its row here and its dataset's row there.
* Project- and org-level grants are not resolved.

Error handling: a table or dataset deleted mid-run (NotFound) is skipped; any
other error reading a table's IAM policy or its dataset's grants stops the run
immediately (queued reads are cancelled) without writing a partial snapshot.

Shared logic lives in ``bigquery_etl.data_governance.workgroup_access``.
"""

import argparse
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from bigquery_etl.data_governance.workgroup_access import (
    ResolutionErrors,
    access_columns,
    add_common_args,
    dataset_group_roles,
    exclude_covered_grants,
    highest_rank_by_group,
    log_dry_run,
    table_group_roles,
    validate_common_args,
    write_snapshot,
)

logger = logging.getLogger(__name__)


def enumerate_tables(
    client: bigquery.Client, project: str, regions: list[str]
) -> list[tuple[str, str, str]]:
    """Return (dataset, table, table_type) for every table/view in the project.

    Uses region-scoped INFORMATION_SCHEMA.TABLES, which lists every table in
    every dataset in that region in a single query. moz-fx-data-shared-prod
    lives in the US multi-region; pass additional regions if data ever lands
    elsewhere.
    """
    tables: list[tuple[str, str, str]] = []
    for region in regions:
        query = f"""
            SELECT table_schema, table_name, table_type
            FROM `{project}.{region}`.INFORMATION_SCHEMA.TABLES
            ORDER BY table_schema, table_name
        """
        for row in client.query(query).result():
            tables.append((row.table_schema, row.table_name, row.table_type))
    return tables


def resolve_for_table(
    client: bigquery.Client,
    project: str,
    dataset: str,
    table: str,
    table_type: str,
    inherited: dict[str, int],
    collected_at: str,
) -> dict[str, Any]:
    """Resolve table-specific data-role group access into a destination row.

    ``inherited`` maps each group to the highest data-role rank its dataset
    grants; table grants it already covers are dropped so the row describes
    only access specific to this table. When nothing is, the group arrays are
    empty rather than the row being dropped — every table gets a row.

    API errors propagate so the caller can classify them.
    """
    table_ref = bigquery.TableReference(
        bigquery.DatasetReference(project, dataset), table
    )
    grants = table_group_roles(client, table_ref)
    return {
        "source_project": project,
        "source_dataset": dataset,
        "source_table": table,
        "table_type": table_type,
        **access_columns(exclude_covered_grants(grants, inherited)),
        "collected_at": collected_at,
    }


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(description=__doc__)
    add_common_args(parser, destination_table="table_workgroup_access_v1")
    parser.add_argument(
        "--regions",
        default="region-us",
        help=(
            "Comma-separated INFORMATION_SCHEMA regions to enumerate "
            "(default: region-us, where moz-fx-data-shared-prod lives)."
        ),
    )
    parser.add_argument("--max-workers", type=int, default=16)
    args = parser.parse_args()
    validate_common_args(parser, args)
    args.regions = [r.strip() for r in args.regions.split(",") if r.strip()]
    if not args.regions:
        parser.error("--regions must list at least one region (comma-separated).")
    return args


def main() -> None:
    """Snapshot table-specific data-role group access for the whole project."""
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    args = parse_args()
    client = bigquery.Client(project=args.destination_project)

    tables = enumerate_tables(client, args.source_project, args.regions)
    logger.info(
        f"Enumerated {len(tables)} tables/views in {args.source_project} "
        f"({', '.join(args.regions)})"
    )

    if args.dry_run:
        log_dry_run(tables, lambda t: f"{t[0]}.{t[1]} ({t[2]})")
        return

    errors = ResolutionErrors()

    # Resolve dataset-level grants once per dataset (they apply to every table
    # in the dataset) so they can be subtracted from each table's own grants.
    dataset_inherited: dict[str, dict[str, int]] = {}
    deleted_datasets: set[str] = set()
    for dataset in sorted({d for d, _, _ in tables}):
        try:
            dataset_inherited[dataset] = highest_rank_by_group(
                dataset_group_roles(
                    client, bigquery.DatasetReference(args.source_project, dataset)
                )
            )
        except NotFound as exc:
            # A deleted dataset means its tables are gone too: skip them.
            deleted_datasets.add(dataset)
            for d, table, _ in tables:
                if d == dataset:
                    errors.record(f"{args.source_project}.{d}.{table}", exc)
        except Exception as exc:
            errors.record(f"{args.source_project}.{dataset} (dataset)", exc)

    rows: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=args.max_workers) as executor:
        futures = {
            executor.submit(
                resolve_for_table,
                client,
                args.source_project,
                dataset,
                table,
                table_type,
                dataset_inherited[dataset],
                args.date,
            ): (dataset, table)
            for dataset, table, table_type in tables
            if dataset not in deleted_datasets
        }
        try:
            for future in as_completed(futures):
                dataset, table = futures[future]
                try:
                    rows.append(future.result())
                except Exception as exc:
                    # Raises ResolutionFailed on anything but NotFound.
                    errors.record(f"{args.source_project}.{dataset}.{table}", exc)
        except BaseException:
            # Stop early: cancel the queued reads so leaving the `with` block
            # waits only for the (at most max_workers) reads already running.
            executor.shutdown(wait=False, cancel_futures=True)
            raise

    write_snapshot(client, rows, args, Path(__file__).parent, len(tables), errors)


if __name__ == "__main__":
    main()
