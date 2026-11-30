"""Job to import slow_startup_events_by_startup_type_v1 from Google Play Store into BQ."""

import json
import os
import time
from argparse import ArgumentParser
from datetime import datetime, timedelta

import pandas as pd
import requests
from google.auth.transport.requests import Request
from google.cloud import bigquery
from google.oauth2 import service_account

DEFAULT_PROJECT = "moz-fx-data-shared-prod"
DEFAULT_DATASET = "google_play_store_derived"
TABLE_NAME = "slow_startup_events_by_startup_type_v1"
DEFAULT_GCS_BUCKET = "gs://moz-fx-data-prod-external-data/"
RESULTS_FPATH = "GOOGLE_PLAY_STORE/developer_api_reporting_slow_startup_events_by_startup_type_%s.csv"
TIMEOUT_IN_SECONDS = 60
MAX_ATTEMPTS = 4
RETRY_BACKOFF_SECONDS = 5
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
SCOPES = ["https://www.googleapis.com/auth/playdeveloperreporting"]
APP_NAMES = [
    "org.mozilla.firefox",
    "org.mozilla.firefox_beta",
    "org.mozilla.fenix",
    "org.mozilla.klar",
    "org.mozilla.firefox.vpn",
    "org.mozilla.focus",
]


def create_request_payload_using_logical_dag_date(date_to_pull_data_for):
    """Input: datetime.date, Output: JSON for request payload that pulls data for that same day."""
    # Get the date to pull data for, as year, month day
    date_to_pull_data_for_yr = date_to_pull_data_for.year
    date_to_pull_data_for_month = date_to_pull_data_for.month
    date_to_pull_data_for_day = date_to_pull_data_for.day

    # Add 1 day to date to pull data for
    end_date = date_to_pull_data_for + timedelta(days=1)

    day_after_date_to_pull_data_for_yr = end_date.year
    day_after_date_to_pull_data_for_month = end_date.month
    day_after_date_to_pull_data_for_day = end_date.day

    # Get the next day as year month day
    request_payload = {
        "timelineSpec": {
            "aggregationPeriod": "DAILY",
            "startTime": {
                "year": date_to_pull_data_for_yr,
                "month": date_to_pull_data_for_month,
                "day": date_to_pull_data_for_day,
            },
            "endTime": {
                "year": day_after_date_to_pull_data_for_yr,
                "month": day_after_date_to_pull_data_for_month,
                "day": day_after_date_to_pull_data_for_day,
            },
        },
        "metrics": ["slowStartRate", "distinctUsers"],
        "dimensions": ["startType"],
        "pageSize": 100,
    }
    return request_payload


def get_slow_start_rates_by_app_and_date(
    access_token, app_name, request_payload, timeout_seconds
):
    """
    Call the API URL using the given credentials and the given timeout limit.

    Inputs:
    * Access Token
    * Timeout Seconds (int)
    Outputs:
    * API call response
    """
    api_url = f"https://playdeveloperreporting.googleapis.com/v1beta1/apps/{app_name}/slowStartRateMetricSet:query"
    headers = {"Authorization": f"Bearer {access_token}", "Accept": "application/json"}
    response = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = requests.post(
                api_url, headers=headers, json=request_payload, timeout=timeout_seconds
            )
        except (
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
        ) as err:
            if attempt == MAX_ATTEMPTS:
                raise
            print(f"Attempt {attempt}/{MAX_ATTEMPTS} failed with {type(err).__name__}")
        else:
            if (
                response.status_code not in RETRYABLE_STATUS_CODES
                or attempt == MAX_ATTEMPTS
            ):
                break
            print(
                f"Attempt {attempt}/{MAX_ATTEMPTS} failed with status {response.status_code}"
            )
        time.sleep(RETRY_BACKOFF_SECONDS * 2 ** (attempt - 1))

    try:
        response.raise_for_status()
    except requests.exceptions.HTTPError as err:
        raise requests.exceptions.HTTPError(
            f"Request to: {response.url} failed with status {response.status_code}: {response.text}"
        ) from err

    return response.json()


def get_all_rows_by_app_and_date(
    access_token, app_name, request_payload, timeout_seconds
):
    """
    Call the API repeatedly, following `nextPageToken`, until all pages are read.

    Outputs:
    * List of all result rows across every page
    """
    rows = []
    page_token = None
    seen_tokens = set()
    while True:
        page_payload = dict(request_payload)
        if page_token:
            page_payload["pageToken"] = page_token

        result_json = get_slow_start_rates_by_app_and_date(
            access_token=access_token,
            app_name=app_name,
            request_payload=page_payload,
            timeout_seconds=timeout_seconds,
        )
        rows.extend(result_json.get("rows") or [])

        page_token = result_json.get("nextPageToken")
        if not page_token:
            return rows
        if page_token in seen_tokens:
            raise RuntimeError(
                f"API returned a repeated nextPageToken for app `{app_name}`; aborting to avoid an infinite loop."
            )
        seen_tokens.add(page_token)


def main():
    """Call the API, save data to GCS, write data to BQ."""
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True)
    parser.add_argument(
        "--project",
        default=DEFAULT_PROJECT,
        help="BigQuery project to write to (default: production).",
    )
    parser.add_argument(
        "--dataset",
        default=DEFAULT_DATASET,
        help="BigQuery dataset to write to (default: production).",
    )
    parser.add_argument(
        "--bucket",
        default=DEFAULT_GCS_BUCKET,
        help="GCS bucket URI for the intermediate CSV (default: production).",
    )
    args = parser.parse_args()

    target_table = f"{args.project}.{args.dataset}.{TABLE_NAME}"
    gcs_bucket = args.bucket if args.bucket.endswith("/") else args.bucket + "/"
    print("target_table: ", target_table)
    print("gcs_bucket: ", gcs_bucket)

    # Get the DAG logical run date
    logical_dag_date = datetime.strptime(args.date, "%Y-%m-%d").date()
    print("logical_dag_date")
    print(logical_dag_date)

    logical_dag_date_string = logical_dag_date.strftime("%Y-%m-%d")
    print("logical_dag_date_string: ", logical_dag_date_string)

    data_pull_date = logical_dag_date
    data_pull_date_string = data_pull_date.strftime("%Y-%m-%d")
    print("data_pull_date")
    print(data_pull_date)
    print("data_pull_date_string")
    print(data_pull_date_string)

    service_account_info = json.loads(os.getenv("GOOGLE_PLAY_STORE_SRVC_ACCT_INFO"))
    credentials = service_account.Credentials.from_service_account_info(
        service_account_info, scopes=SCOPES
    )
    credentials.refresh(Request())
    access_credentials = credentials.token

    # Calculate the request payload
    payload_for_api_call = create_request_payload_using_logical_dag_date(data_pull_date)

    # Initialize a dataframe to store the data
    final_df = pd.DataFrame(
        {
            "submission_date": [],
            "google_play_store_app_name": [],
            "pct_users_with_slow_start_event_during_cold_app_start": [],
            "pct_users_with_slow_start_event_during_warm_app_start": [],
            "pct_users_with_slow_start_event_during_hot_app_start": [],
            "nbr_distinct_users": [],
        }
    )

    # Loop through each app type and get the data
    for app in APP_NAMES:
        print("Pulling data for: ", app)

        # Get the data from the result, following pagination across all pages
        rows = get_all_rows_by_app_and_date(
            access_token=access_credentials,
            app_name=app,
            request_payload=payload_for_api_call,
            timeout_seconds=TIMEOUT_IN_SECONDS,
        )

        if not rows:
            print(
                f"WARNING: No data found for app: `{app}` and date: `{data_pull_date_string}`"
            )
            continue

        # Initialize as none until we find them for each app
        pct_users_w_slow_start_during_cold_start = None
        pct_users_w_slow_start_during_warm_start = None
        pct_users_w_slow_start_during_hot_start = None
        distinct_users = None

        for row in rows:
            startup_type = row["dimensions"][0]["stringValue"]
            for metric in row["metrics"]:
                if metric["metric"] == "slowStartRate":
                    if startup_type == "COLD":
                        pct_users_w_slow_start_during_cold_start = metric[
                            "decimalValue"
                        ]["value"]

                    if startup_type == "WARM":
                        pct_users_w_slow_start_during_warm_start = metric[
                            "decimalValue"
                        ]["value"]

                    if startup_type == "HOT":
                        pct_users_w_slow_start_during_hot_start = metric[
                            "decimalValue"
                        ]["value"]
                if metric["metric"] == "distinctUsers":
                    distinct_users = metric["decimalValue"]["value"]

        # Parse the result into a dataframe
        new_df = pd.DataFrame(
            {
                "submission_date": [data_pull_date_string],
                "google_play_store_app_name": [app],
                "pct_users_with_slow_start_event_during_cold_app_start": [
                    pct_users_w_slow_start_during_cold_start
                ],
                "pct_users_with_slow_start_event_during_warm_app_start": [
                    pct_users_w_slow_start_during_warm_start
                ],
                "pct_users_with_slow_start_event_during_hot_app_start": [
                    pct_users_w_slow_start_during_hot_start
                ],
                "nbr_distinct_users": [distinct_users],
            }
        )

        # Append the data into the results dataframe
        final_df = pd.concat([final_df, new_df])

    # Let's load the data to CSV in GCS
    final_results_fpath = gcs_bucket + RESULTS_FPATH % (logical_dag_date_string)
    print("final_results_fpath: ", final_results_fpath)
    final_df.to_csv(final_results_fpath, index=False)

    # Open a BQ client
    client = bigquery.Client(args.project)

    # If there is anything already in the table for this day, delete it
    delete_query = f"""DELETE FROM `{target_table}`
  WHERE submission_date = '{data_pull_date_string}'"""
    del_job = client.query(delete_query)
    del_job.result()

    # Append the latest data for this day into the BQ table
    load_csv_to_gcp_job = client.load_table_from_uri(
        final_results_fpath,
        target_table,
        job_config=bigquery.LoadJobConfig(
            create_disposition="CREATE_NEVER",
            write_disposition="WRITE_APPEND",
            schema=[
                {"name": "submission_date", "type": "DATE", "mode": "NULLABLE"},
                {
                    "name": "google_play_store_app_name",
                    "type": "STRING",
                    "mode": "NULLABLE",
                },
                {
                    "name": "pct_users_with_slow_start_event_during_cold_app_start",
                    "type": "NUMERIC",
                    "mode": "NULLABLE",
                },
                {
                    "name": "pct_users_with_slow_start_event_during_warm_app_start",
                    "type": "NUMERIC",
                    "mode": "NULLABLE",
                },
                {
                    "name": "pct_users_with_slow_start_event_during_hot_app_start",
                    "type": "NUMERIC",
                    "mode": "NULLABLE",
                },
                {
                    "name": "nbr_distinct_users",
                    "type": "INTEGER",
                    "mode": "NULLABLE",
                },
            ],
            skip_leading_rows=1,
            source_format=bigquery.SourceFormat.CSV,
        ),
    )

    load_csv_to_gcp_job.result()


if __name__ == "__main__":
    main()
