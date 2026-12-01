"""Compare DataHub's direct upstreams for some tables with expected.yaml."""

import os
from argparse import ArgumentParser
from pathlib import Path

import yaml
from google.cloud import bigquery

from bigquery_etl.datahub.lineage import DataHubClient, table_urn
from bigquery_etl.schema import Schema

EXPECTED = Path(__file__).parent / "expected.yaml"
SCHEMA = Path(__file__).parent / "schema.yaml"


def check_table(client, table, expected):
    """Return one output row for table."""
    upstreams = sorted(
        asset["qualified_name"]
        for asset in client.search_upstream(
            table_urn(table), max_degree=1, types={"DATASET"}
        )
    )
    return {
        "table_name": table,
        "upstream_count": len(upstreams),
        "upstreams": upstreams,
        "missing_upstreams": sorted(
            set(expected.get("upstreams", [])) - set(upstreams)
        ),
        "min_upstreams": expected.get("min_upstreams"),
    }


def main():
    """Check every table in expected.yaml and write the results."""
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True)
    parser.add_argument(
        "--destination",
        default="moz-fx-data-shared-prod.monitoring_derived.datahub_lineage_correctness_tests_v1",
    )
    args = parser.parse_args()

    # Read the token here so a missing secret fails the task instead of
    # DataHubClient waiting for a browser sign-in.
    client = DataHubClient(token=os.environ["DATAHUB_GMS_TOKEN"])
    rows = []
    for table, config in yaml.safe_load(EXPECTED.read_text()).items():
        try:
            row = check_table(client, table, config or {})
        except Exception as e:
            raise RuntimeError(f"Checking {table} failed") from e
        rows.append({"submission_date": args.date, **row})

    job_config = bigquery.LoadJobConfig(
        schema=Schema.from_schema_file(SCHEMA).to_bigquery_schema(),
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=bigquery.TimePartitioning(field="submission_date"),
    )
    partition = args.date.replace("-", "")
    bigquery.Client().load_table_from_json(
        rows, f"{args.destination}${partition}", job_config=job_config
    ).result()


if __name__ == "__main__":
    main()
