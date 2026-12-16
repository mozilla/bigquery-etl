"""Inventory dataset-level BigQuery data-access group grants for a project.

Enumerates every dataset in ``moz-fx-data-shared-prod`` and reads each one's
access entries to collect the GROUP members (not users or service accounts)
that hold dataset-level ``roles/bigquery.dataViewer``,
``roles/bigquery.dataEditor`` or ``roles/bigquery.dataOwner``. BigQuery stores
these dataset-level grants as the legacy ``READER``, ``WRITER`` and ``OWNER``
access entries; both the legacy and IAM spellings are recognised and normalised
to the IAM role name. Each group email is parsed to a workgroup name where
possible (``gcp-wg-ads--data-viewers@firefox.gcp.mozilla.com`` ->
``ads/data-viewers``), and the row is flagged when the mozilla-confidential
data-viewers workgroup is present.

Writes one row per dataset to ``dataset_workgroup_access_v1`` in
``data_governance_metadata_derived``, overwriting the run's ``collected_at``
date partition. Each run is a full snapshot of dataset-level access.

Dataset-level grants apply to every table in the dataset. The companion
``table_workgroup_access_v1`` records only the access set directly on a table
that is *not* already granted here, so effective access for a table is the
union of its dataset's row in this table and its own row in that one.

A dataset deleted mid-run (NotFound) is skipped; any other error reading a
dataset stops the run immediately without writing a partial snapshot.

Project- and org-level grants are not resolved. Shared logic lives in
``bigquery_etl.data_governance.workgroup_access``.
"""

import argparse
import logging
from pathlib import Path
from typing import Any

from google.cloud import bigquery

from bigquery_etl.data_governance.workgroup_access import (
    ResolutionErrors,
    access_columns,
    add_common_args,
    dataset_group_roles,
    log_dry_run,
    validate_common_args,
    write_snapshot,
)

logger = logging.getLogger(__name__)

MOZILLA_CONFIDENTIAL_GROUP = (
    "gcp-wg-mozilla-confidential--data-viewers@firefox.gcp.mozilla.com"
)


def resolve_for_dataset(
    client: bigquery.Client,
    project: str,
    dataset: str,
    collected_at: str,
) -> dict[str, Any]:
    """Resolve dataset-level data-role group access into a destination row.

    API errors propagate so the caller can classify them.
    """
    grants = dataset_group_roles(client, bigquery.DatasetReference(project, dataset))
    return {
        "source_project": project,
        "source_dataset": dataset,
        "mozilla_confidential": any(
            group == MOZILLA_CONFIDENTIAL_GROUP for group, _ in grants
        ),
        **access_columns(grants),
        "collected_at": collected_at,
    }


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(description=__doc__)
    add_common_args(parser, destination_table="dataset_workgroup_access_v1")
    args = parser.parse_args()
    validate_common_args(parser, args)
    return args


def main() -> None:
    """Snapshot dataset-level data-role group access for the whole project."""
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    args = parse_args()
    client = bigquery.Client(project=args.destination_project)

    datasets = sorted(d.dataset_id for d in client.list_datasets(args.source_project))
    logger.info(f"Enumerated {len(datasets)} datasets in {args.source_project}")

    if args.dry_run:
        log_dry_run(datasets)
        return

    rows = []
    errors = ResolutionErrors()
    for dataset in datasets:
        try:
            rows.append(
                resolve_for_dataset(client, args.source_project, dataset, args.date)
            )
        except Exception as exc:
            # Raises ResolutionFailed on anything but NotFound.
            errors.record(f"{args.source_project}.{dataset}", exc)

    write_snapshot(client, rows, args, Path(__file__).parent, len(datasets), errors)


if __name__ == "__main__":
    main()
