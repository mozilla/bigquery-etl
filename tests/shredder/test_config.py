from multiprocessing.pool import ThreadPool
from pathlib import Path
from unittest import mock

import pytest
import sqlglot
from google.api_core.exceptions import NotFound
from google.cloud import bigquery
from google.cloud.bigquery import DatasetReference
from sqlglot import exp

from bigquery_etl.cli.utils import get_glean_app_id_to_app_name_mapping
from bigquery_etl.schema import SCHEMA_FILE, Schema
from bigquery_etl.shredder.config import (
    CLIENT_ID,
    DELETE_TARGETS,
    GLEAN_CLIENT_ID,
    NOT_SHREDDED,
    DeleteSource,
    DeleteTarget,
    GleanTableInfo,
    _list_tables,
    build_glean_targets,
    field_paths,
    find_glean_targets,
)

GLEAN_APP_LISTING = [
    {
        "app_channel": "release",
        "app_id": "org.mozilla.firefox",
        "app_name": "fenix",
        "bq_dataset_family": "org_mozilla_firefox",
    },
    {
        "app_channel": "beta",
        "app_id": "org.mozilla.firefox_beta",
        "app_name": "fenix",
        "bq_dataset_family": "org_mozilla_firefox_beta",
    },
    {
        "app_channel": "nightly",
        "app_id": "org.mozilla.fenix.nightly",
        "app_name": "fenix",
        "bq_dataset_family": "org_mozilla_fenix_nightly",
    },
    {
        "app_channel": "release",
        "app_id": "org.mozilla.focus",
        "app_name": "focus_android",
        "bq_dataset_family": "org_mozilla_focus",
    },
    {
        "app_channel": "beta",
        "app_id": "org.mozilla.focus.beta",
        "app_name": "focus_android",
        "bq_dataset_family": "org_mozilla_focus_beta",
    },
    {
        "app_channel": "beta",
        "app_id": "org.mozilla.focus.beta",
        "app_name": "focus_android",
        "bq_dataset_family": "org_mozilla_focus_beta",
    },
    {
        "app_id": "firefox.desktop",
        "app_name": "firefox_desktop",
        "bq_dataset_family": "firefox_desktop",
    },
]


class FakeClient:
    def list_datasets(self, project):
        return [
            bigquery.DatasetReference(project, f"{app}_{suffix}")
            for app in [
                "org_mozilla_firefox",
                "org_mozilla_firefox_beta",
                "org_mozilla_focus",
                "org_mozilla_focus_beta",
            ]
            for suffix in ["stable", "derived"]
        ]

    def list_tables(self, dataset_ref):
        if dataset_ref.dataset_id.endswith("stable"):
            table_ids = [
                ("metrics_v1", {"schema_id": "glean_ping_1"}),
                ("deletion_request_v1", {"schema_id": "glean_ping_1"}),
                ("migration_v1", {"schema_id": "glean_ping_1"}),
                ("usage_reporting_v1", {"schema_id": "glean-min_ping_1"}),
                ("usage_deletion_request_v1", {"schema_id": "glean-min_ping_1"}),
            ]
        elif dataset_ref.dataset_id in {
            "org_mozilla_focus_derived",
            "org_mozilla_focus_beta_derived",
        }:
            table_ids = [
                "additional_deletion_requests_v1",  # should be ignored
                "clients_daily_v1",
                "dau_v1",  # aggregated, no client_id,
                "usage_reporting_clients_daily_v1",  # should use usage_deletion_request_v1
            ]
        elif dataset_ref.dataset_id.endswith("derived"):
            table_ids = ["clients_daily_v1"]
        else:
            raise Exception(f"unexpected dataset: {dataset_ref}")
        return [
            bigquery.table.TableListItem(
                {
                    "tableReference": bigquery.TableReference(
                        dataset_ref,
                        table_id if isinstance(table_id, str) else table_id[0],
                    ).to_api_repr(),
                    "labels": {} if isinstance(table_id, str) else table_id[1],
                }
            )
            for table_id in table_ids
        ]

    def get_table(self, table_ref):
        table = bigquery.Table(table_ref)
        table._properties[table._PROPERTY_TO_API_FIELD["type"]] = "TABLE"
        if table.table_id in {
            "usage_reporting_v1",
            "usage_deletion_request_v1",
        }:
            table.schema = [
                bigquery.SchemaField(
                    "metrics",
                    "RECORD",
                    fields=[
                        bigquery.SchemaField(
                            "uuid",
                            "RECORD",
                            fields=[bigquery.SchemaField("usage_profile_id", "STRING")],
                        ),
                    ],
                )
            ]
        elif table.dataset_id.endswith("stable"):
            table.schema = [
                bigquery.SchemaField(
                    "client_info",
                    "RECORD",
                    fields=[bigquery.SchemaField("client_id", "STRING")],
                )
            ]
        elif table.table_id in {
            "additional_deletion_requests_v1",
            "clients_daily_v1",
        } or table.dataset_id in {
            "fenix",
            "focus_android",
        }:
            table.schema = [bigquery.SchemaField("client_id", "STRING")]
        elif table.table_id in {
            "usage_reporting_clients_daily_v1",
        }:
            table.schema = [bigquery.SchemaField("usage_profile_id", "STRING")]
        else:
            table.schema = [bigquery.SchemaField("document_id", "STRING")]
        return table


@mock.patch("bigquery_etl.cli.utils.requests")
def test_glean_targets(mock_requests):
    mock_response = mock.Mock()
    mock_response.json.return_value = GLEAN_APP_LISTING
    mock_requests.get.return_value = mock_response

    with ThreadPool(1) as pool:
        targets = find_glean_targets(pool, FakeClient())

    # convert tuples to sets because additional_deletion_requests are in
    # non-deterministic order due to multiprocessing
    # order doesn't matter in real execution
    for source, target in targets.items():
        targets[source] = set(target)

    assert targets == {
        **{
            target: {  # firefox release tables
                DeleteSource(
                    table="org_mozilla_firefox_stable.deletion_request_v1",
                    field="client_info.client_id",
                    project="moz-fx-data-shared-prod",
                    conditions=(),
                ),
            }
            for target in [
                DeleteTarget(
                    table="org_mozilla_firefox_stable.metrics_v1",
                    field=("client_info.client_id",),
                    project="moz-fx-data-shared-prod",
                ),
                DeleteTarget(
                    table="org_mozilla_firefox_derived.clients_daily_v1",
                    field=("client_id",),
                    project="moz-fx-data-shared-prod",
                ),
            ]
        },
        **{
            target: {  # firefox beta tables
                DeleteSource(
                    table="org_mozilla_firefox_beta_stable.deletion_request_v1",
                    field="client_info.client_id",
                    project="moz-fx-data-shared-prod",
                    conditions=(),
                ),
            }
            for target in [
                DeleteTarget(
                    table="org_mozilla_firefox_beta_stable.metrics_v1",
                    field=("client_info.client_id",),
                    project="moz-fx-data-shared-prod",
                ),
                DeleteTarget(
                    table="org_mozilla_firefox_beta_derived.clients_daily_v1",
                    field=("client_id",),
                    project="moz-fx-data-shared-prod",
                ),
            ]
        },
        **{
            target: {  # firefox combined-channel tables
                DeleteSource(
                    table="fenix.deletion_request",
                    field="client_info.client_id",
                    project="moz-fx-data-shared-prod",
                    conditions=(),
                ),
            }
            for target in [
                DeleteTarget(
                    table="fenix_derived.clients_daily_v1",
                    field=("client_id",),
                    project="moz-fx-data-shared-prod",
                ),
            ]
        },
        **{
            target: {  # focus release tables
                DeleteSource(
                    table="org_mozilla_focus_stable.deletion_request_v1",
                    field="client_info.client_id",
                    project="moz-fx-data-shared-prod",
                    conditions=(),
                ),
                DeleteSource(
                    table="org_mozilla_focus_derived.additional_deletion_requests_v1",
                    field="client_id",
                    project="moz-fx-data-shared-prod",
                    conditions=(),
                ),
            }
            for target in [
                DeleteTarget(
                    table="org_mozilla_focus_stable.metrics_v1",
                    field=("client_info.client_id",) * 2,
                    project="moz-fx-data-shared-prod",
                ),
                # migration_v1 is only skipped for the channels in NOT_SHREDDED
                DeleteTarget(
                    table="org_mozilla_focus_stable.migration_v1",
                    field=("client_info.client_id",) * 2,
                    project="moz-fx-data-shared-prod",
                ),
                DeleteTarget(
                    table="org_mozilla_focus_derived.clients_daily_v1",
                    field=("client_id",) * 2,
                    project="moz-fx-data-shared-prod",
                ),
            ]
        },
        **{
            target: {  # focus beta tables
                DeleteSource(
                    table="org_mozilla_focus_beta_stable.deletion_request_v1",
                    field="client_info.client_id",
                    project="moz-fx-data-shared-prod",
                    conditions=(),
                ),
                DeleteSource(
                    table="org_mozilla_focus_beta_derived.additional_deletion_requests_v1",
                    field="client_id",
                    project="moz-fx-data-shared-prod",
                    conditions=(),
                ),
            }
            for target in [
                DeleteTarget(
                    table="org_mozilla_focus_beta_stable.metrics_v1",
                    field=("client_info.client_id",) * 2,
                    project="moz-fx-data-shared-prod",
                ),
                # migration_v1 is only skipped for the channels in NOT_SHREDDED
                DeleteTarget(
                    table="org_mozilla_focus_beta_stable.migration_v1",
                    field=("client_info.client_id",) * 2,
                    project="moz-fx-data-shared-prod",
                ),
                DeleteTarget(
                    table="org_mozilla_focus_beta_derived.clients_daily_v1",
                    field=("client_id",) * 2,
                    project="moz-fx-data-shared-prod",
                ),
            ]
        },
        **{
            target: {  # focus combined-channel tables
                DeleteSource(
                    table="focus_android.deletion_request",
                    field="client_info.client_id",
                    project="moz-fx-data-shared-prod",
                    conditions=(),
                ),
                DeleteSource(
                    table="org_mozilla_focus_beta_derived.additional_deletion_requests_v1",
                    field="client_id",
                    project="moz-fx-data-shared-prod",
                    conditions=(),
                ),
                DeleteSource(
                    table="org_mozilla_focus_derived.additional_deletion_requests_v1",
                    field="client_id",
                    project="moz-fx-data-shared-prod",
                    conditions=(),
                ),
            }
            for target in [
                DeleteTarget(
                    table="focus_android_derived.clients_daily_v1",
                    field=("client_id",) * 3,
                    project="moz-fx-data-shared-prod",
                ),
            ]
        },
        **{  # usage_reporting_v1
            DeleteTarget(
                table=f"{app_id}_stable.usage_reporting_v1",
                field=("metrics.uuid.usage_profile_id",),
                project="moz-fx-data-shared-prod",
            ): {
                DeleteSource(
                    table=f"{app_id}_stable.usage_deletion_request_v1",
                    field="metrics.uuid.usage_profile_id",
                    project="moz-fx-data-shared-prod",
                    conditions=(),
                ),
            }
            for app_id in [
                "org_mozilla_focus",
                "org_mozilla_focus_beta",
                "org_mozilla_firefox",
                "org_mozilla_firefox_beta",
            ]
        },
        **{  # usage_reporting_clients_daily_v1
            DeleteTarget(
                table=f"{app_id}_derived.usage_reporting_clients_daily_v1",
                field=("usage_profile_id",),
                project="moz-fx-data-shared-prod",
            ): {
                DeleteSource(
                    table=f"{app_id}_stable.usage_deletion_request_v1",
                    field="metrics.uuid.usage_profile_id",
                    project="moz-fx-data-shared-prod",
                    conditions=(),
                ),
            }
            for app_id in [
                "org_mozilla_focus",
                "org_mozilla_focus_beta",
            ]
        },
    }


class AppUsageReportingClient(FakeClient):
    """FakeClient with usage_profile_id tables in app-level and channel derived datasets.

    org_mozilla_firefox_beta has no usage_deletion_request ping, and the
    focus_android.usage_deletion_request view only exists if has_app_view is set.
    """

    def __init__(self, has_app_view=True):
        self.has_app_view = has_app_view

    def list_tables(self, dataset_ref):
        tables = super().list_tables(dataset_ref)
        if dataset_ref.dataset_id == "org_mozilla_firefox_beta_stable":
            tables = [
                table
                for table in tables
                if table.table_id != "usage_deletion_request_v1"
            ]
        if dataset_ref.dataset_id in {
            "fenix_derived",
            "focus_android_derived",
            "org_mozilla_firefox_beta_derived",
        }:
            tables.append(
                bigquery.table.TableListItem(
                    {
                        "tableReference": bigquery.TableReference(
                            dataset_ref, "usage_reporting_clients_daily_v1"
                        ).to_api_repr(),
                    }
                )
            )
        return tables

    def get_table(self, table_ref):
        if not self.has_app_view and str(table_ref).endswith(
            "focus_android.usage_deletion_request"
        ):
            raise NotFound(str(table_ref))
        return super().get_table(table_ref)


def usage_reporting_derived_targets(client):
    with ThreadPool(1) as pool:
        targets = find_glean_targets(pool, client)
    return {
        target.table: set(sources)
        for target, sources in targets.items()
        if target.table.endswith("_derived.usage_reporting_clients_daily_v1")
    }


def usage_deletion_request_source(table):
    return DeleteSource(table=table, field="metrics.uuid.usage_profile_id")


@mock.patch("bigquery_etl.cli.utils.requests")
def test_glean_targets_app_usage_reporting_view(mock_requests):
    """App-level derived tables use the app's usage_deletion_request view."""
    mock_response = mock.Mock()
    mock_response.json.return_value = GLEAN_APP_LISTING
    mock_requests.get.return_value = mock_response

    targets = usage_reporting_derived_targets(AppUsageReportingClient())

    assert targets == {
        "focus_android_derived.usage_reporting_clients_daily_v1": {
            usage_deletion_request_source("focus_android.usage_deletion_request")
        },
        "fenix_derived.usage_reporting_clients_daily_v1": {
            usage_deletion_request_source("fenix.usage_deletion_request")
        },
        **{
            f"{channel}_derived.usage_reporting_clients_daily_v1": {
                usage_deletion_request_source(
                    f"{channel}_stable.usage_deletion_request_v1"
                )
            }
            for channel in ["org_mozilla_focus", "org_mozilla_focus_beta"]
        },
        # org_mozilla_firefox_beta has no usage_deletion_request ping, so its table
        # isn't a target instead of being a target with no sources
    }


@mock.patch("bigquery_etl.cli.utils.requests")
def test_glean_targets_app_usage_reporting_without_view(mock_requests):
    """Without an app view, app-level derived tables use every channel's table."""
    mock_response = mock.Mock()
    mock_response.json.return_value = GLEAN_APP_LISTING
    mock_requests.get.return_value = mock_response

    targets = usage_reporting_derived_targets(
        AppUsageReportingClient(has_app_view=False)
    )

    assert targets["focus_android_derived.usage_reporting_clients_daily_v1"] == {
        usage_deletion_request_source(f"{channel}_stable.usage_deletion_request_v1")
        for channel in ["org_mozilla_focus", "org_mozilla_focus_beta"]
    }


class SingleChannelUsageReportingClient(FakeClient):
    """FakeClient with only firefox_desktop, where the app name is the channel name."""

    def __init__(self):
        self.requested_tables = []

    def list_datasets(self, project):
        return [
            bigquery.DatasetReference(project, f"firefox_desktop_{suffix}")
            for suffix in ["stable", "derived"]
        ]

    def list_tables(self, dataset_ref):
        if dataset_ref.dataset_id == "firefox_desktop_stable":
            table_ids = [
                ("deletion_request_v1", {"schema_id": "glean_ping_1"}),
                ("usage_reporting_v1", {"schema_id": "glean-min_ping_1"}),
                ("usage_deletion_request_v1", {"schema_id": "glean-min_ping_1"}),
            ]
        elif dataset_ref.dataset_id == "firefox_desktop_derived":
            table_ids = [("usage_reporting_clients_daily_v1", {})]
        else:
            raise Exception(f"unexpected dataset: {dataset_ref}")
        return [
            bigquery.table.TableListItem(
                {
                    "tableReference": bigquery.TableReference(
                        dataset_ref, table_id
                    ).to_api_repr(),
                    "labels": labels,
                }
            )
            for table_id, labels in table_ids
        ]

    def get_table(self, table_ref):
        self.requested_tables.append(str(table_ref))
        return super().get_table(table_ref)


@mock.patch("bigquery_etl.cli.utils.requests")
def test_glean_targets_single_channel_usage_reporting(mock_requests):
    """Single channel apps use the channel's table, not the app view."""
    mock_response = mock.Mock()
    mock_response.json.return_value = GLEAN_APP_LISTING
    mock_requests.get.return_value = mock_response

    client = SingleChannelUsageReportingClient()
    with ThreadPool(1) as pool:
        targets = find_glean_targets(pool, client)

    desktop_source = usage_deletion_request_source(
        "firefox_desktop_stable.usage_deletion_request_v1"
    )
    assert targets == {
        DeleteTarget(
            table="firefox_desktop_stable.usage_reporting_v1",
            field=("metrics.uuid.usage_profile_id",),
        ): (desktop_source,),
        DeleteTarget(
            table="firefox_desktop_derived.usage_reporting_clients_daily_v1",
            field=("usage_profile_id",),
        ): (desktop_source,),
    }
    assert not any(
        table.endswith("firefox_desktop.usage_deletion_request")
        for table in client.requested_tables
    )


FAKE_CLIENT_CHANNELS = [
    "org_mozilla_firefox",
    "org_mozilla_firefox_beta",
    "org_mozilla_focus",
    "org_mozilla_focus_beta",
]


def fake_client_table_infos():
    """Return the tables in FakeClient as offline metadata for build_glean_targets."""
    usage_profile_id = frozenset(
        {"metrics", "metrics.uuid", "metrics.uuid.usage_profile_id"}
    )
    stable_tables = [
        GleanTableInfo(
            dataset_id=f"{channel}_stable",
            table_id=table_id,
            labels={"schema_id": schema_id},
            field_paths=paths,
        )
        for channel in FAKE_CLIENT_CHANNELS
        for table_id, schema_id, paths in [
            ("metrics_v1", "glean_ping_1", frozenset()),
            ("deletion_request_v1", "glean_ping_1", frozenset()),
            ("migration_v1", "glean_ping_1", frozenset()),
            ("usage_reporting_v1", "glean-min_ping_1", frozenset()),
            ("usage_deletion_request_v1", "glean-min_ping_1", usage_profile_id),
        ]
    ]
    derived_tables = [
        GleanTableInfo(
            dataset_id=dataset_id,
            table_id="clients_daily_v1",
            field_paths=frozenset({"client_id"}),
        )
        for dataset_id in [
            "org_mozilla_firefox_derived",
            "org_mozilla_firefox_beta_derived",
            "fenix_derived",
            "focus_android_derived",
        ]
    ] + [
        GleanTableInfo(
            dataset_id=dataset_id,
            table_id=table_id,
            field_paths=frozenset({column}),
        )
        for dataset_id in [
            "org_mozilla_focus_derived",
            "org_mozilla_focus_beta_derived",
        ]
        for table_id, column in [
            ("additional_deletion_requests_v1", "client_id"),
            ("clients_daily_v1", "client_id"),
            ("dau_v1", "document_id"),
            ("usage_reporting_clients_daily_v1", "usage_profile_id"),
        ]
    ]
    return stable_tables, derived_tables


def as_sets(targets):
    """Convert source tuples to sets because their order depends on listing order."""
    return {
        target: set(sources) if isinstance(sources, tuple) else sources
        for target, sources in targets.items()
    }


def table_loader(tables, requested=None):
    """Return a load_derived_tables callable for build_glean_targets.

    The requested dataset ids are appended to requested, if given.
    """

    def load(dataset_ids):
        if requested is not None:
            requested.extend(dataset_ids)
        return [table for table in tables if table.dataset_id in dataset_ids]

    return load


def apps_with_views(*app_names):
    """Return a has_view callable where the given apps have every view."""
    return lambda app_name, view_id: app_name in app_names


def test_build_glean_targets_ignores_datasets_without_deletion_requests():
    """Derived tables are only targets in datasets with Glean deletion requests."""
    stable_tables = [
        GleanTableInfo(
            dataset_id="org_mozilla_firefox_stable",
            table_id=table_id,
            labels={"schema_id": "glean_ping_1"},
        )
        for table_id in ["metrics_v1", "deletion_request_v1"]
    ]
    derived_tables = [
        GleanTableInfo(
            dataset_id=dataset_id,
            table_id="clients_daily_v1",
            field_paths=frozenset({"client_id"}),
        )
        for dataset_id in ["org_mozilla_firefox_derived", "telemetry_derived"]
    ]

    requested: list[str] = []
    targets = build_glean_targets(
        stable_tables,
        table_loader(derived_tables, requested),
        apps_with_views(),
        channel_to_app_name={"org_mozilla_firefox": "fenix"},
    )

    # only datasets with deletion requests are loaded
    assert "telemetry_derived" not in requested
    assert "org_mozilla_firefox_derived" in requested
    assert {target.table for target in targets} == {
        "org_mozilla_firefox_stable.metrics_v1",
        "org_mozilla_firefox_derived.clients_daily_v1",
    }


def test_field_paths():
    schema = [
        bigquery.SchemaField("client_id", "STRING"),
        bigquery.SchemaField(
            "client_info",
            "RECORD",
            fields=[bigquery.SchemaField("client_id", "STRING")],
        ),
        bigquery.SchemaField(
            "metrics",
            "RECORD",
            fields=[
                bigquery.SchemaField(
                    "uuid",
                    "RECORD",
                    fields=[bigquery.SchemaField("usage_profile_id", "STRING")],
                )
            ],
        ),
    ]

    expected = {
        "client_id",
        "client_info",
        "client_info.client_id",
        "metrics",
        "metrics.uuid",
        "metrics.uuid.usage_profile_id",
    }
    assert field_paths(schema) == expected
    # the JSON schema format, e.g. from schema.yaml, gives the same paths
    assert field_paths([f.to_api_repr() for f in schema]) == expected


@mock.patch("bigquery_etl.cli.utils.requests")
def test_glean_targets_schema_version_and_v1_suffix(mock_requests):
    """Match any glean_ping_ schema version but only include _v1 tables.

    metrics_v1 carries the newer glean_ping_2 schema id and should still be
    picked up. metrics_v2 carries a glean schema id too but must be ignored
    because it does not have the _v1 suffix.
    """

    class SchemaVersionClient:
        def list_datasets(self, project):
            return [
                bigquery.DatasetReference(project, name)
                for name in [
                    "firefox_desktop_stable",
                    "firefox_desktop_derived",
                ]
            ]

        def list_tables(self, dataset_ref):
            if dataset_ref.dataset_id == "firefox_desktop_stable":
                table_ids = [
                    ("metrics_v1", {"schema_id": "glean_ping_2"}),
                    (
                        "metrics_v2",
                        {"schema_id": "glean_ping_2"},
                    ),  # ignored: _v2 suffix
                    ("deletion_request_v1", {"schema_id": "glean_ping_2"}),
                ]
            elif dataset_ref.dataset_id == "firefox_desktop_derived":
                table_ids = ["clients_daily_v1"]
            else:
                raise Exception(f"unexpected dataset: {dataset_ref}")
            return [
                bigquery.table.TableListItem(
                    {
                        "tableReference": bigquery.TableReference(
                            dataset_ref, table_id[0]
                        ).to_api_repr(),
                        "labels": table_id[1],
                    }
                )
                for table_id in [
                    t if isinstance(t, tuple) else (t, {}) for t in table_ids
                ]
            ]

        def get_table(self, table_ref):
            table = bigquery.Table(table_ref)
            table._properties[table._PROPERTY_TO_API_FIELD["type"]] = "TABLE"
            if table.dataset_id.endswith("stable"):
                table.schema = [
                    bigquery.SchemaField(
                        "client_info",
                        "RECORD",
                        fields=[bigquery.SchemaField("client_id", "STRING")],
                    )
                ]
            else:
                table.schema = [bigquery.SchemaField("client_id", "STRING")]
            return table

    mock_response = mock.Mock()
    mock_response.json.return_value = GLEAN_APP_LISTING
    mock_requests.get.return_value = mock_response

    with ThreadPool(1) as pool:
        targets = find_glean_targets(pool, SchemaVersionClient())

    target_tables = {target.table for target in targets}

    # metrics_v1 has the glean_ping_2 schema id and the _v1 suffix, so it's shredded
    assert "firefox_desktop_stable.metrics_v1" in target_tables
    # metrics_v2 has a glean schema id but the _v2 suffix, so it's ignored
    assert "firefox_desktop_stable.metrics_v2" not in target_tables


@mock.patch("bigquery_etl.cli.utils.requests")
def test_glean_targets_override(mock_requests):
    """Targets in GLEAN_DERIVED_OVERRIDES should override the target in find_glean_targets."""

    class TargetOverrideClient:
        def list_datasets(self, project):
            return [
                bigquery.DatasetReference(project, name)
                for name in [
                    "firefox_desktop_stable",
                    "firefox_desktop_derived",
                ]
            ]

        def list_tables(self, dataset_ref):
            labels = {}
            if dataset_ref.dataset_id == "firefox_desktop_stable":
                table_ids = ["metrics_v1", "deletion_request_v1"]
                labels["schema_id"] = "glean_ping_1"
            elif dataset_ref.dataset_id == "firefox_desktop_derived":
                table_ids = [
                    "adclick_history_v1",  # should use value from override
                    "other_table_v1",
                    "pageload_1pct_v1",  # should be ignored
                ]
            else:
                raise Exception(f"unexpected dataset: {dataset_ref}")
            return [
                bigquery.table.TableListItem(
                    {
                        "tableReference": bigquery.TableReference(
                            dataset_ref, table_id
                        ).to_api_repr(),
                        "labels": labels,
                    }
                )
                for table_id in table_ids
            ]

        def get_table(self, table_ref):
            table = bigquery.Table(table_ref)
            table._properties[table._PROPERTY_TO_API_FIELD["type"]] = "TABLE"
            if table.dataset_id.endswith("stable"):
                table.schema = [
                    bigquery.SchemaField(
                        "client_info",
                        "RECORD",
                        "NULLABLE",
                        [bigquery.SchemaField("client_id", "STRING")],
                    )
                ]
            else:
                table.schema = [bigquery.SchemaField("client_id", "STRING")]
            return table

    mock_response = mock.Mock()
    mock_response.json.return_value = GLEAN_APP_LISTING
    mock_requests.get.return_value = mock_response

    with ThreadPool(1) as pool:
        targets = find_glean_targets(pool, TargetOverrideClient())

    # convert tuples to sets because additional_deletion_requests are in
    # non-deterministic order due to multiprocessing
    # order doesn't matter in real execution
    for source, target in targets.items():
        targets[source] = set(target) if isinstance(target, tuple) else target

    desktop_deletions = DeleteSource(
        table="firefox_desktop_stable.deletion_request_v1",
        field=GLEAN_CLIENT_ID,
    )

    assert targets == {
        DeleteTarget(
            table="firefox_desktop_derived.other_table_v1", field=(CLIENT_ID,)
        ): {desktop_deletions},
        DeleteTarget(
            table="firefox_desktop_stable.metrics_v1", field=(GLEAN_CLIENT_ID,)
        ): {desktop_deletions},
        # adclick_history_v1 should not be here
    }


@mock.patch("bigquery_etl.cli.utils.requests")
def test_glean_channel_app_mapping(mock_requests):
    mock_response = mock.Mock()
    mock_response.json.return_value = GLEAN_APP_LISTING
    mock_requests.get.return_value = mock_response

    actual = get_glean_app_id_to_app_name_mapping()

    expected = {
        "org_mozilla_firefox": "fenix",
        "org_mozilla_firefox_beta": "fenix",
        "org_mozilla_fenix_nightly": "fenix",
        "org_mozilla_focus": "focus_android",
        "org_mozilla_focus_beta": "focus_android",
        "firefox_desktop": "firefox_desktop",
    }

    assert actual == expected


def test_list_tables_wrapper_empty():
    """List tables wrapper should return an empty list when dataset doesn't exist."""

    class EmptyFakeClient(FakeClient):
        def list_tables(self, dataset_ref):
            raise NotFound("not found")

    tables = _list_tables(DatasetReference("project", "dataset"), EmptyFakeClient())

    assert tables == []


@mock.patch("bigquery_etl.cli.utils.requests")
def test_glean_targets_stable_dataset_deleted(mock_requests):
    """A stable dataset deleted after it was listed is skipped instead of failing."""
    mock_response = mock.Mock()
    mock_response.json.return_value = GLEAN_APP_LISTING
    mock_requests.get.return_value = mock_response

    class DeletedDatasetClient(FakeClient):
        def list_tables(self, dataset_ref):
            if dataset_ref.dataset_id == "org_mozilla_firefox_beta_stable":
                raise NotFound("dataset deleted")
            return super().list_tables(dataset_ref)

    with ThreadPool(1) as pool:
        targets = find_glean_targets(pool, DeletedDatasetClient())

    target_tables = {target.table for target in targets}
    assert "org_mozilla_firefox_stable.metrics_v1" in target_tables
    assert not any(
        table.startswith("org_mozilla_firefox_beta_") for table in target_tables
    )


def test_delete_target_fields_match_sources():
    """The number of fields in the delete targets should match the number of sources."""
    for target, sources in DELETE_TARGETS.items():
        field_count = 1 if isinstance(target.field, str) else len(target.field)
        source_count = 1 if isinstance(sources, DeleteSource) else len(sources)
        assert field_count == source_count, (
            f"Invalid delete target for {target.table}: number of fields in target "
            f"(found {field_count}) must match number of sources (found {source_count})"
        )


def _referenced_columns(field: str) -> list[str]:
    """Return the column paths referenced by a delete target field.

    A field is usually a column path but can be an expression over one, e.g.
    TO_HEX(SHA256(LOWER(jsonPayload.fields.uid))).
    """
    expression = sqlglot.parse_one(field, read="bigquery")
    return [
        node.sql(dialect="bigquery")
        for node in expression.walk()
        if isinstance(node, (exp.Column, exp.Dot))
        and not isinstance(node.parent, (exp.Column, exp.Dot))
    ]


def test_referenced_columns():
    assert _referenced_columns("client_id") == ["client_id"]
    assert _referenced_columns("a.b.c.d.e.f") == ["a.b.c.d.e.f"]
    assert _referenced_columns("TO_HEX(SHA256(LOWER(jsonPayload.fields.uid)))") == [
        "jsonPayload.fields.uid"
    ]


def test_delete_target_fields_exist_in_schema():
    """Every column referenced by a delete target field is in the target's schema.yaml.

    Targets without a schema.yaml in sql/, e.g. stable tables, generated tables, and
    tables defined in private-bigquery-etl, aren't checked.
    """
    sql_dir = Path("sql")
    for target in DELETE_TARGETS:
        schema_file = sql_dir / target.project / target.dataset_id / target.table_id
        schema_file /= SCHEMA_FILE
        if not schema_file.is_file():
            continue
        schema = Schema.from_schema_file(schema_file, sql_dir=sql_dir)
        columns = field_paths(schema.schema.get("fields", []))
        missing = [
            column
            for field in target.fields
            for column in _referenced_columns(field)
            if column not in columns
        ]
        assert not missing, (
            f"Delete target {target.project}.{target.table} references columns "
            f"{missing} that aren't in {schema_file}"
        )


def test_not_shredded_is_not_a_delete_target():
    """NOT_SHREDDED keys are fully qualified and can't also be configured targets."""
    configured = {f"{target.project}.{target.table}" for target in DELETE_TARGETS}
    for table, reason in NOT_SHREDDED.items():
        assert len(table.split(".")) == 3, f"{table} must be project.dataset.table"
        assert reason, f"{table} needs a reason"
        assert table not in configured, f"{table} is in NOT_SHREDDED and DELETE_TARGETS"


def test_delete_source_invalid():
    """DeleteSource constructor should fail when the given table is invalid."""
    DeleteSource(
        table="dataset.deletion_request_v1",
        field="client_id",
        project="project",
    )

    with pytest.raises(ValueError):
        DeleteSource(
            table="deletion_request_v1",
            field="client_id",
            project="project",
        )

    with pytest.raises(ValueError):
        DeleteSource(
            table="project.dataset.deletion_request_v1",
            field="client_id",
            project="project",
        )


def test_delete_target_invalid():
    """DeleteTarget constructor should fail when the given table is invalid."""
    DeleteTarget(
        table="dataset.deletion_request_v1",
        field="client_id",
        project="project",
    )

    with pytest.raises(ValueError):
        DeleteTarget(
            table="deletion_request_v1",
            field="client_id",
            project="project",
        )

    with pytest.raises(ValueError):
        DeleteTarget(
            table="project.dataset.deletion_request_v1",
            field="client_id",
            project="project",
        )
