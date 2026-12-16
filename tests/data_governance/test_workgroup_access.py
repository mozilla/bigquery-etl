"""Tests for bigquery_etl.data_governance.workgroup_access."""

import argparse
import logging
import runpy
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest
from google.api_core.exceptions import Forbidden, NotFound, TooManyRequests
from google.auth.exceptions import RefreshError

from bigquery_etl.data_governance import workgroup_access as wa

VIEWER = "roles/bigquery.dataViewer"
EDITOR = "roles/bigquery.dataEditor"
OWNER = "roles/bigquery.dataOwner"

ADS_VIEWERS = "gcp-wg-ads--data-viewers@firefox.gcp.mozilla.com"
ADS_EDITORS = "gcp-wg-ads--data-editors@firefox.gcp.mozilla.com"
OTHER = "some-team@mozilla.com"

QUERY_DIRS = Path(__file__).parents[2] / (
    "sql/moz-fx-data-shared-prod/data_governance_metadata_derived"
)


def _entry(role, entity_type, entity_id):
    return SimpleNamespace(role=role, entity_type=entity_type, entity_id=entity_id)


@pytest.mark.parametrize(
    "email,expected",
    [
        (ADS_VIEWERS, "ads/data-viewers"),
        (
            "gcp-wg-mozilla-confidential--data-viewers@x.com",
            "mozilla-confidential/data-viewers",
        ),
        ("gcp-wg-a--b--c@x.com", "a--b/c"),
        ("gcp-wg-nodelimiter@x.com", None),
        (OTHER, None),
    ],
)
def test_parse_workgroup(email, expected):
    assert wa.parse_workgroup(email) == expected


def test_dataset_group_roles_maps_legacy_and_iam_names():
    client = mock.Mock()
    client.get_dataset.return_value = SimpleNamespace(
        access_entries=[
            _entry("READER", "groupByEmail", ADS_VIEWERS),
            _entry("WRITER", "groupByEmail", ADS_EDITORS),
            _entry("OWNER", "groupByEmail", OTHER),
            _entry(VIEWER, "groupByEmail", "iam-spelling@x.com"),
            # Ignored: non-group entities and non-data roles.
            _entry("OWNER", "userByEmail", "someone@mozilla.com"),
            _entry("READER", "specialGroup", "projectReaders"),
            _entry("roles/bigquery.admin", "groupByEmail", "admins@x.com"),
            _entry("roles/custom", "groupByEmail", "custom@x.com"),
        ]
    )
    assert wa.dataset_group_roles(client, "ref") == {
        (ADS_VIEWERS, VIEWER),
        (ADS_EDITORS, EDITOR),
        (OTHER, OWNER),
        ("iam-spelling@x.com", VIEWER),
    }


def test_table_group_roles_keeps_only_group_data_roles():
    client = mock.Mock()
    client.get_iam_policy.return_value = SimpleNamespace(
        bindings=[
            {"role": VIEWER, "members": [f"group:{ADS_VIEWERS}", "user:u@x.com"]},
            {"role": EDITOR, "members": [f"group:{ADS_EDITORS}"]},
            {"role": OWNER, "members": ["serviceAccount:sa@x.com"]},
            {"role": "roles/bigquery.admin", "members": [f"group:{OTHER}"]},
            {"role": VIEWER},
        ]
    )
    assert wa.table_group_roles(client, "ref") == {
        (ADS_VIEWERS, VIEWER),
        (ADS_EDITORS, EDITOR),
    }


def test_highest_rank_by_group():
    grants = {(OTHER, VIEWER), (OTHER, OWNER), (ADS_VIEWERS, VIEWER)}
    assert wa.highest_rank_by_group(grants) == {OTHER: 3, ADS_VIEWERS: 1}


@pytest.mark.parametrize(
    "dataset_role,table_role,kept",
    [
        (None, VIEWER, True),  # nothing at dataset level
        (VIEWER, VIEWER, False),  # same role
        (EDITOR, VIEWER, False),  # dataset role is higher
        (OWNER, EDITOR, False),
        (VIEWER, EDITOR, True),  # table grant adds write access
        (EDITOR, OWNER, True),
    ],
)
def test_exclude_covered_grants(dataset_role, table_role, kept):
    covered = wa.highest_rank_by_group([(OTHER, dataset_role)] if dataset_role else [])
    result = wa.exclude_covered_grants({(OTHER, table_role)}, covered)
    assert result == ({(OTHER, table_role)} if kept else set())


def test_access_columns():
    grants = {(OTHER, OWNER), (ADS_VIEWERS, EDITOR), (ADS_VIEWERS, VIEWER)}
    assert wa.access_columns(grants) == {
        "google_groups": [ADS_VIEWERS, OTHER],
        "workgroups": ["ads/data-viewers"],
        "group_roles": [
            {
                "google_group": ADS_VIEWERS,
                "workgroup": "ads/data-viewers",
                "role": EDITOR,
            },
            {
                "google_group": ADS_VIEWERS,
                "workgroup": "ads/data-viewers",
                "role": VIEWER,
            },
            {"google_group": OTHER, "workgroup": None, "role": OWNER},
        ],
    }


def test_access_columns_empty():
    assert wa.access_columns(set()) == {
        "google_groups": [],
        "workgroups": [],
        "group_roles": [],
    }


def _parse(argv):
    parser = argparse.ArgumentParser()
    wa.add_common_args(parser, destination_table="t_v1")
    args = parser.parse_args(argv)
    wa.validate_common_args(parser, args)
    return args


def test_common_args_defaults():
    args = _parse(["--date", "2026-12-11"])
    assert args.destination_table == "t_v1"
    assert args.source_project == "moz-fx-data-shared-prod"
    assert args.dry_run is False


def test_common_args_rejects_bad_date():
    with pytest.raises(SystemExit):
        _parse(["--date", "12/11/2026"])


def _args():
    return argparse.Namespace(
        date="2026-12-11",
        destination_project="proj",
        destination_dataset="ds",
        destination_table="tbl",
    )


def test_resolution_errors_skips_not_found():
    errors = wa.ResolutionErrors()
    errors.record("p.ds.gone", NotFound("deleted"))
    assert errors.not_found == ["p.ds.gone"]


@pytest.mark.parametrize(
    "exc",
    [
        Forbidden("no access"),
        TooManyRequests("slow down"),
        RefreshError("expired"),
        KeyError("oops"),
    ],
)
def test_resolution_errors_raises_immediately_on_real_failure(exc):
    errors = wa.ResolutionErrors()
    with pytest.raises(wa.ResolutionFailed, match="p.ds.bad") as raised:
        errors.record("p.ds.bad", exc)
    assert raised.value.__cause__ is exc
    assert errors.not_found == []


def test_write_snapshot_writes_when_only_not_found():
    client = mock.Mock()
    errors = wa.ResolutionErrors()
    errors.record("p.ds.gone", NotFound("deleted"))
    wa.write_snapshot(
        client,
        [{"source_dataset": "x"}],
        _args(),
        QUERY_DIRS / "dataset_workgroup_access_v1",
        2,
        errors,
    )
    client.load_table_from_json.assert_called_once()


def test_summary_samples_long_not_found_lists(caplog):
    errors = wa.ResolutionErrors()
    for i in range(wa.SUMMARY_SAMPLE + 5):
        errors.record(f"p.ds.t{i:02d}", NotFound("deleted"))
    with caplog.at_level(logging.INFO):
        errors.summarize(resolved=1, enumerated=wa.SUMMARY_SAMPLE + 6)
    assert "... and 5 more" in caplog.text


def _run_script(name, client, argv):
    with mock.patch("google.cloud.bigquery.Client", return_value=client):
        with mock.patch.object(
            sys, "argv", ["query.py", "--date", "2026-12-16", *argv]
        ):
            runpy.run_path(str(QUERY_DIRS / name / "query.py"), run_name="__main__")


def test_dataset_job_stops_at_first_failure():
    client = mock.Mock()
    client.list_datasets.return_value = [
        SimpleNamespace(dataset_id=f"d{i:03d}") for i in range(100)
    ]
    client.get_dataset.side_effect = Forbidden("no access")
    with pytest.raises(wa.ResolutionFailed, match="d000"):
        _run_script("dataset_workgroup_access_v1", client, [])
    assert client.get_dataset.call_count == 1
    client.load_table_from_json.assert_not_called()


def test_table_job_stops_early_and_cancels_queued_reads():
    n_tables = 500
    client = mock.Mock()
    client.query.return_value.result.return_value = [
        SimpleNamespace(table_schema="ds", table_name=f"t{i:03d}", table_type="VIEW")
        for i in range(n_tables)
    ]
    client.get_dataset.return_value = SimpleNamespace(access_entries=[])

    def get_iam_policy(ref):
        if ref.table_id == "t000":
            raise Forbidden("no access")
        time.sleep(0.01)
        return SimpleNamespace(bindings=[])

    client.get_iam_policy.side_effect = get_iam_policy
    with pytest.raises(wa.ResolutionFailed, match="ds.t000"):
        _run_script("table_workgroup_access_v1", client, ["--max-workers", "2"])
    # Only reads already running when the failure surfaced may finish.
    assert client.get_iam_policy.call_count < n_tables // 10
    client.load_table_from_json.assert_not_called()


def test_write_snapshot_raises_when_nothing_resolved():
    client = mock.Mock()
    errors = wa.ResolutionErrors()
    errors.record("p.ds.gone", NotFound("deleted"))
    with pytest.raises(RuntimeError, match="resolved 0"):
        wa.write_snapshot(client, [], _args(), Path("."), 1, errors)
    client.load_table_from_json.assert_not_called()


def test_write_snapshot_noop_when_nothing_enumerated():
    client = mock.Mock()
    wa.write_snapshot(client, [], _args(), Path("."), 0, wa.ResolutionErrors())
    client.load_table_from_json.assert_not_called()


@pytest.mark.parametrize(
    "query_dir,clustering",
    [
        ("dataset_workgroup_access_v1", ["source_dataset"]),
        ("table_workgroup_access_v1", ["source_dataset", "source_table"]),
    ],
)
def test_write_snapshot_uses_schema_and_clustering_files(query_dir, clustering):
    client = mock.Mock()
    rows = [{"source_dataset": "x"}]
    wa.write_snapshot(
        client, rows, _args(), QUERY_DIRS / query_dir, 1, wa.ResolutionErrors()
    )

    (loaded_rows, destination), kwargs = client.load_table_from_json.call_args
    job_config = kwargs["job_config"]
    assert loaded_rows == rows
    assert destination == "proj.ds.tbl$20261211"
    assert job_config.clustering_fields == clustering
    assert job_config.time_partitioning.field == "collected_at"
    fields = {f.name: f for f in job_config.schema}
    assert {"google_groups", "workgroups", "group_roles", "collected_at"} <= set(fields)
    assert [f.name for f in fields["group_roles"].fields] == [
        "google_group",
        "workgroup",
        "role",
    ]
