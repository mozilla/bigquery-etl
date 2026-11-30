"""Compare DataHub's direct upstreams for some tables with expected.yaml."""

import os
from argparse import ArgumentParser
from pathlib import Path

import yaml
from google.cloud import bigquery

from bigquery_etl.datahub.lineage import DataHubClient, table_urn

EXPECTED = Path(__file__).parent / "expected.yaml"
SCHEMA = Path(__file__).parent / "schema.yaml"
BIGQUERY_URN_PREFIX = "urn:li:dataset:(urn:li:dataPlatform:bigquery,"

UPSTREAMS_QUERY = """
query upstreams($input: SearchAcrossLineageInput!) {
  searchAcrossLineage(input: $input) {
    total
    searchResults { entity { urn } }
  }
}
"""


def search_upstreams(client, table, count):
    """Search direct upstreams; count=0 returns only the total."""
    variables = {
        "input": {
            "urn": table_urn(table),
            "direction": "UPSTREAM",
            "query": "*",
            "start": 0,
            "count": count,
            "orFilters": [{"and": [{"field": "degree", "values": ["1"]}]}],
        }
    }
    return client.query(UPSTREAMS_QUERY, variables)["searchAcrossLineage"]


def display_name(urn):
    """Return project.dataset.table for BigQuery URNs, else the URN."""
    if urn.startswith(BIGQUERY_URN_PREFIX):
        return urn[len(BIGQUERY_URN_PREFIX) :].rsplit(",", 1)[0]
    return urn


def check_table(client, table, expected):
    """Return one output row for table."""
    total = search_upstreams(client, table, 0)["total"]
    upstreams = []
    # Fetch names only when needed; some tables have dozens of upstreams.
    if expected.get("upstreams") and total:
        results = search_upstreams(client, table, total)["searchResults"]
        upstreams = sorted(display_name(r["entity"]["urn"]) for r in results)
    return {
        "table_name": table,
        "upstream_count": total,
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
        default="moz-fx-data-shared-prod.monitoring_derived.datahub_lineage_v1",
    )
    args = parser.parse_args()

    # Read the token here so a missing secret fails the task instead of
    # DataHubClient waiting for a browser sign-in.
    client = DataHubClient(token=os.environ["DATAHUB_GMS_TOKEN"])
    expected = yaml.safe_load(EXPECTED.read_text())
    rows = [
        {"submission_date": args.date, **check_table(client, table, config or {})}
        for table, config in expected.items()
    ]

    fields = yaml.safe_load(SCHEMA.read_text())["fields"]
    job_config = bigquery.LoadJobConfig(
        schema=[
            bigquery.SchemaField(f["name"], f["type"], mode=f["mode"]) for f in fields
        ],
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=bigquery.TimePartitioning(field="submission_date"),
    )
    partition = args.date.replace("-", "")
    bigquery.Client().load_table_from_json(
        rows, f"{args.destination}${partition}", job_config=job_config
    ).result()


if __name__ == "__main__":
    main()
