"""Shared helpers for the workgroup access inventory jobs.

Used by the ``dataset_workgroup_access_v1`` and ``table_workgroup_access_v1``
query.py scripts in ``data_governance_metadata_derived``. Both inventory workgroup
grants of the predefined BigQuery data roles (dataViewer, dataEditor,
dataOwner); the dataset job at dataset level, the table job directly on each
table.
"""

import argparse
import datetime
import logging
from pathlib import Path
from typing import Any, Callable, Iterable, Optional

from google.cloud import bigquery

from bigquery_etl.metadata.parse_metadata import METADATA_FILE, Metadata
from bigquery_etl.schema import SCHEMA_FILE, Schema

logger = logging.getLogger(__name__)

WORKGROUP_PREFIX = "gcp-wg-"

# Predefined BigQuery data roles, ranked by privilege: each one includes the
# permissions of the roles ranked below it.
DATA_ROLE_RANK = {
    "roles/bigquery.dataViewer": 1,
    "roles/bigquery.dataEditor": 2,
    "roles/bigquery.dataOwner": 3,
}

# Dataset access entries use the legacy role names for the predefined data
# roles; map both spellings to the IAM role name.
DATASET_ACCESS_ROLES = {
    "READER": "roles/bigquery.dataViewer",
    "WRITER": "roles/bigquery.dataEditor",
    "OWNER": "roles/bigquery.dataOwner",
    **{role: role for role in DATA_ROLE_RANK},
}

DRY_RUN_PREVIEW = 20


def parse_workgroup(group_email: str) -> Optional[str]:
    """Parse a gcp-wg group email into a workgroup name.

    e.g. gcp-wg-ads--data-viewers@firefox.gcp.mozilla.com -> ads/data-viewers.
    Returns None if the group is not a gcp-wg workgroup group.
    """
    local = group_email.split("@", 1)[0]
    if not local.startswith(WORKGROUP_PREFIX):
        return None
    body = local[len(WORKGROUP_PREFIX) :]
    if "--" not in body:
        return None
    workgroup, role = body.rsplit("--", 1)
    return f"{workgroup}/{role}"


def dataset_group_roles(
    client: bigquery.Client, dataset_ref: bigquery.DatasetReference
) -> set[tuple[str, str]]:
    """Return (group email, IAM role) pairs for dataset-level data-role grants.

    User, service-account and other non-group entries, and roles other than the
    predefined data roles, are ignored.
    """
    dataset = client.get_dataset(dataset_ref)
    grants = set()
    for entry in dataset.access_entries:
        role = DATASET_ACCESS_ROLES.get(entry.role)
        if role and entry.entity_type == "groupByEmail":
            grants.add((entry.entity_id, role))
    return grants


def table_group_roles(
    client: bigquery.Client, table_ref: bigquery.TableReference
) -> set[tuple[str, str]]:
    """Return (group email, IAM role) pairs for data roles set directly on a table.

    The table IAM policy holds only direct bindings; grants inherited from the
    dataset or project are not included.
    """
    policy = client.get_iam_policy(table_ref)
    grants = set()
    for binding in policy.bindings:
        role = binding.get("role")
        if role not in DATA_ROLE_RANK:
            continue
        for member in binding.get("members", []):
            if member.startswith("group:"):
                grants.add((member[len("group:") :], role))
    return grants


def highest_rank_by_group(grants: Iterable[tuple[str, str]]) -> dict[str, int]:
    """Return {group email: rank of the highest data role it holds}."""
    ranks: dict[str, int] = {}
    for group, role in grants:
        ranks[group] = max(ranks.get(group, 0), DATA_ROLE_RANK[role])
    return ranks


def exclude_covered_grants(
    grants: Iterable[tuple[str, str]], covered: dict[str, int]
) -> set[tuple[str, str]]:
    """Drop grants whose group already holds the same or a higher role in ``covered``.

    ``covered`` is typically ``highest_rank_by_group`` of the dataset's grants,
    so e.g. dataset dataViewer + table dataEditor keeps the dataEditor grant.
    """
    return {
        (group, role)
        for group, role in grants
        if DATA_ROLE_RANK[role] > covered.get(group, 0)
    }


def access_columns(grants: Iterable[tuple[str, str]]) -> dict[str, Any]:
    """Build the google_groups, workgroups and group_roles columns for a row."""
    grants = sorted(set(grants))
    groups = {group for group, _ in grants}
    return {
        "google_groups": sorted(groups),
        "workgroups": sorted(filter(None, (parse_workgroup(g) for g in groups))),
        "group_roles": [
            {"google_group": group, "workgroup": parse_workgroup(group), "role": role}
            for group, role in grants
        ],
    }


def add_common_args(parser: argparse.ArgumentParser, destination_table: str) -> None:
    """Add the arguments shared by both inventory jobs."""
    parser.add_argument(
        "--date", required=True, help="Run date (YYYY-MM-DD); the partition key."
    )
    parser.add_argument("--source-project", default="moz-fx-data-shared-prod")
    parser.add_argument("--destination-project", default="moz-fx-data-shared-prod")
    parser.add_argument(
        "--destination-dataset", default="data_governance_metadata_derived"
    )
    parser.add_argument("--destination-table", default=destination_table)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Enumerate what would be inventoried and exit without writes.",
    )


def validate_common_args(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> None:
    """Validate the arguments added by ``add_common_args``."""
    try:
        datetime.date.fromisoformat(args.date)
    except ValueError:
        parser.error(f"--date must be an ISO date (YYYY-MM-DD); got {args.date!r}")


def log_dry_run(items: list, describe: Callable[[Any], str] = str) -> None:
    """Log a preview of the items a run would inventory."""
    for item in items[:DRY_RUN_PREVIEW]:
        logger.info(f"  would inventory {describe(item)}")
    if len(items) > DRY_RUN_PREVIEW:
        logger.info(f"  ... and {len(items) - DRY_RUN_PREVIEW} more")


def write_snapshot(
    client: bigquery.Client,
    rows: list[dict[str, Any]],
    args: argparse.Namespace,
    query_dir: Path,
    enumerated: int,
    skipped: int,
) -> None:
    """Overwrite the run's collected_at partition with the resolved rows.

    The load schema comes from the query's schema.yaml and the clustering from
    its metadata.yaml, so both match the deployed destination table. Raises when
    nothing resolved despite items existing: a project-wide failure (expired
    credentials, revoked permission) would otherwise log warnings and exit 0.
    """
    logger.info(f"Resolved {len(rows)} of {enumerated}; skipped {skipped}.")
    if not rows and enumerated:
        raise RuntimeError(
            f"Enumerated {enumerated} items but resolved 0 of them "
            f"(skipped {skipped}) — failing the task. Likely a credentials or "
            f"permission issue."
        )
    if not rows:
        logger.warning("No rows produced; nothing to write.")
        return

    metadata = Metadata.from_file(query_dir / METADATA_FILE)
    job_config = bigquery.LoadJobConfig(
        schema=Schema.from_schema_file(query_dir / SCHEMA_FILE).to_bigquery_schema(),
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY, field="collected_at"
        ),
    )
    # Must match the destination table's clustering, otherwise loads into a
    # clustered table fail with "Incompatible table partitioning specification".
    if metadata.bigquery and metadata.bigquery.clustering:
        job_config.clustering_fields = metadata.bigquery.clustering.fields

    destination = (
        f"{args.destination_project}.{args.destination_dataset}."
        f"{args.destination_table}${args.date.replace('-', '')}"
    )
    client.load_table_from_json(rows, destination, job_config=job_config).result()
    logger.info(f"Wrote {len(rows)} rows to {destination}")
