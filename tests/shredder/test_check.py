import json
from pathlib import Path
from unittest import mock

import pytest
import yaml
from click.testing import CliRunner

from bigquery_etl.shredder import check as check_module
from bigquery_etl.shredder.check import (
    FindingKind,
    StaticLineage,
    changed_tables,
    check_tables,
    format_json,
    format_markdown,
    id_columns,
    tables_from_paths,
)
from bigquery_etl.shredder.cli import shredder
from bigquery_etl.shredder.config import (
    CLIENT_ID,
    GLEAN_CLIENT_ID,
    DeleteSource,
    DeleteTarget,
)
from tests.shredder.test_offline_targets import (
    CHANNELS,
    CLIENT_ID_FIELD,
    PROJECT,
    stable_schema,
)

DERIVED = "org_mozilla_firefox_derived"
STABLE = "org_mozilla_firefox_stable"
FIREFOX_SOURCE = DeleteSource(
    table=f"{STABLE}.deletion_request_v1", field=GLEAN_CLIENT_ID
)
BETA_SOURCE = DeleteSource(
    table="org_mozilla_firefox_beta_stable.deletion_request_v1", field=GLEAN_CLIENT_ID
)
LEGACY_SOURCE = DeleteSource(
    table=f"{STABLE}.deletion_request_v1", field="metrics.uuid.legacy_ids_client_id"
)
CONTEXT_ID_FIELD = {"name": "context_id", "type": "STRING", "mode": "NULLABLE"}


def table_id(dataset, table, project=PROJECT):
    return f"{project}.{dataset}.{table}"


def write_table(
    sql_dir,
    dataset,
    table,
    sql=None,
    fields=None,
    files=None,
    metadata=None,
    project=PROJECT,
):
    """Write a table directory. sql is written to query.sql unless files is given."""
    table_dir = Path(sql_dir, project, dataset, table)
    table_dir.mkdir(parents=True, exist_ok=True)
    if sql is not None:
        (table_dir / "query.sql").write_text(sql)
    for name, content in (files or {}).items():
        (table_dir / name).write_text(content)
    if fields is not None:
        (table_dir / "schema.yaml").write_text(yaml.dump({"fields": fields}))
    if metadata is not None:
        (table_dir / "metadata.yaml").write_text(yaml.dump(metadata))
    return table_dir


@pytest.fixture(autouse=True)
def no_stable_views():
    """Don't download schemas to map user-facing stable views."""
    with mock.patch("bigquery_etl.dependency.stable_views", {}):
        yield


@pytest.fixture
def schemas():
    return [
        stable_schema(channel, table)
        for channel in CHANNELS
        for table in ["deletion_request_v1", "metrics_v1"]
    ]


@pytest.fixture
def delete_targets():
    """Replace DELETE_TARGETS for the check and for stable table sources."""
    targets = {}
    with (
        mock.patch.object(check_module, "DELETE_TARGETS", targets),
        mock.patch("bigquery_etl.shredder.deletion_sources.DELETE_TARGETS", targets),
        mock.patch.object(check_module, "NOT_SHREDDED", {}),
    ):
        yield targets


@pytest.fixture
def mock_dry_run():
    with mock.patch.object(check_module, "dry_run_field_paths") as dry_run:
        dry_run.side_effect = lambda files, sql_dir: [
            (frozenset({CLIENT_ID}), None) for _ in files
        ]
        yield dry_run


def run_check(sql_dir, tables, schemas):
    return check_tables(
        tables, Path(sql_dir), schemas=schemas, channel_to_app_name=CHANNELS
    )


def findings_by_table(result):
    return {(finding.table, finding.kind) for finding in result.findings}


def test_changed_tables(tmp_path):
    base, pr = tmp_path / "base", tmp_path / "pr"
    for sql_dir in (base, pr):
        write_table(sql_dir, DERIVED, "same_v1", sql="SELECT 1")
        write_table(sql_dir, DERIVED, "checks_only_v1", sql="SELECT 1")
        write_table(sql_dir, DERIVED, "changed_v1", sql="SELECT 1")
        write_table(sql_dir, DERIVED, "schema_removed_v1", sql="SELECT 1")
        write_table(sql_dir, DERIVED, "metadata_only_v1", sql="SELECT 1", metadata={})
    write_table(pr, DERIVED, "checks_only_v1", files={"checks.sql": "SELECT 2"})
    write_table(pr, DERIVED, "metadata_only_v1", metadata={"labels": {"a": "b"}})
    write_table(pr, DERIVED, "changed_v1", sql="SELECT 2")
    write_table(base, DERIVED, "schema_removed_v1", fields=[CLIENT_ID_FIELD])
    # only in the generated sql, like a table added by a generator change
    write_table(pr, DERIVED, "added_v1", sql="SELECT 1")
    write_table(base, DERIVED, "removed_v1", sql="SELECT 1")

    assert changed_tables(pr, base) == {
        table_id(DERIVED, "changed_v1"),
        table_id(DERIVED, "schema_removed_v1"),
        table_id(DERIVED, "added_v1"),
    }


def test_tables_from_paths(tmp_path):
    table_dir = write_table(tmp_path, DERIVED, "a_v1", sql="SELECT 1")
    write_table(tmp_path, DERIVED, "b_v1", sql="SELECT 1")
    write_table(tmp_path, "other_derived", "c_v1", sql="SELECT 1")

    assert tables_from_paths([str(table_dir / "query.sql")], tmp_path) == {
        table_id(DERIVED, "a_v1")
    }
    assert tables_from_paths([str(tmp_path / PROJECT / DERIVED)], tmp_path) == {
        table_id(DERIVED, "a_v1"),
        table_id(DERIVED, "b_v1"),
    }
    assert len(tables_from_paths([str(tmp_path / PROJECT)], tmp_path)) == 3
    with pytest.raises(ValueError):
        tables_from_paths([str(tmp_path.parent)], tmp_path)


def test_id_columns():
    assert id_columns(
        [
            "client_id",
            "client_info.client_id",
            "metrics.uuid.legacy_telemetry_client_id",
            "context_id",
            "user_id",
            "submission_date",
            "client_info",
            "client_id_count_label",
        ]
    ) == {
        "client_id",
        "client_info.client_id",
        "metrics.uuid.legacy_telemetry_client_id",
        "context_id",
        "user_id",
    }


def test_static_lineage(tmp_path):
    write_table(
        tmp_path,
        DERIVED,
        "clients_v1",
        sql=f"SELECT * FROM {DERIVED}.baseline_v1 JOIN `mozdata.firefox.metrics` USING (client_id)",
    )
    write_table(
        tmp_path,
        DERIVED,
        "baseline_v1",
        sql="SELECT * FROM `moz-fx-data-shared-prod.org_mozilla_firefox_live.baseline_v1`",
    )
    write_table(
        tmp_path,
        "firefox",
        "metrics",
        files={"view.sql": f"SELECT * FROM `{PROJECT}.{STABLE}.metrics_v1`"},
    )

    stable, unresolved = StaticLineage(tmp_path).upstream_stable_tables(
        table_id(DERIVED, "clients_v1")
    )
    assert stable == {
        table_id(STABLE, "baseline_v1"),
        table_id(STABLE, "metrics_v1"),
    }
    assert unresolved == {}


def test_static_lineage_multipart_and_cycle(tmp_path):
    write_table(
        tmp_path,
        DERIVED,
        "multipart_v1",
        files={
            "part1.sql": f"SELECT * FROM `{PROJECT}.{STABLE}.metrics_v1`",
            "part2.sql": f"SELECT * FROM `{PROJECT}.{DERIVED}.cycle_v1`",
        },
    )
    write_table(
        tmp_path,
        DERIVED,
        "cycle_v1",
        sql=f"SELECT * FROM `{PROJECT}.{DERIVED}.multipart_v1` UNION ALL "
        f"SELECT * FROM `{PROJECT}.{STABLE}.baseline_v1`",
    )

    stable, unresolved = StaticLineage(tmp_path).upstream_stable_tables(
        table_id(DERIVED, "multipart_v1")
    )
    assert stable == {
        table_id(STABLE, "metrics_v1"),
        table_id(STABLE, "baseline_v1"),
    }
    assert unresolved == {}


def test_static_lineage_external_query(tmp_path):
    """An external query ends the lineage instead of being an unresolved table."""
    write_table(
        tmp_path,
        "stmo_external",
        "dashboards_v1",
        sql="SELECT * FROM EXTERNAL_QUERY('moz-fx-data-stmo-prod.us.stmo-cloudsql', "
        "'SELECT id, user_id FROM dashboards') "
        f"UNION ALL SELECT * FROM `{PROJECT}.{STABLE}.metrics_v1`",
    )

    stable, unresolved = StaticLineage(tmp_path).upstream_stable_tables(
        table_id("stmo_external", "dashboards_v1")
    )

    assert stable == {table_id(STABLE, "metrics_v1")}
    assert unresolved == {}


def test_static_lineage_unresolved(tmp_path):
    write_table(
        tmp_path,
        DERIVED,
        "clients_v1",
        sql=" UNION ALL ".join(
            f"SELECT * FROM `{PROJECT}.{DERIVED}.{table}`"
            for table in ["python_v1", "python_declared_v1", "script_v1", "external_v1"]
        ),
    )
    write_table(tmp_path, DERIVED, "python_v1", files={"query.py": ""})
    write_table(
        tmp_path,
        DERIVED,
        "python_declared_v1",
        files={"query.py": ""},
        metadata={
            "scheduling": {"referenced_tables": [[PROJECT, STABLE, "metrics_v1"]]}
        },
    )
    write_table(
        tmp_path,
        DERIVED,
        "script_v1",
        files={"script.sql": "DECLARE x INT64;\nSELECT * FROM t"},
    )

    stable, unresolved = StaticLineage(tmp_path).upstream_stable_tables(
        table_id(DERIVED, "clients_v1")
    )
    assert stable == {table_id(STABLE, "metrics_v1")}
    assert unresolved == {
        table_id(DERIVED, "python_v1"): "query.py without scheduling.referenced_tables",
        table_id(DERIVED, "script_v1"): "script.sql is a DECLARE script",
        table_id(DERIVED, "external_v1"): "not in the sql directory",
    }


def test_not_shredded_finding(tmp_path, schemas, delete_targets):
    write_table(
        tmp_path,
        "telemetry_derived",
        "firefox_clients_v1",
        sql=f"SELECT client_info.client_id AS client_id FROM `{PROJECT}.{STABLE}.metrics_v1`",
        fields=[CLIENT_ID_FIELD],
    )
    table = table_id("telemetry_derived", "firefox_clients_v1")

    result = run_check(tmp_path, [table], schemas)

    assert result.candidates == [table]
    assert [(f.table, f.kind, f.missing_sources) for f in result.findings] == [
        (table, FindingKind.NOT_SHREDDED, [FIREFOX_SOURCE])
    ]


def test_skipped_candidates(tmp_path, schemas, delete_targets):
    sql = f"SELECT client_id FROM `{PROJECT}.{STABLE}.metrics_v1`"
    write_table(
        tmp_path,
        "telemetry_derived",
        "no_id_v1",
        sql=sql,
        fields=[{"name": "n", "type": "INTEGER", "mode": "NULLABLE"}],
    )
    write_table(
        tmp_path,
        "telemetry_derived",
        "short_retention_v1",
        sql=sql,
        fields=[CLIENT_ID_FIELD],
        metadata={"bigquery": {"time_partitioning": {"expiration_days": 30}}},
    )
    write_table(
        tmp_path,
        "telemetry_derived",
        "excluded_v1",
        sql=sql,
        fields=[CLIENT_ID_FIELD],
    )
    write_table(
        tmp_path,
        "telemetry_derived",
        "clients",
        files={"view.sql": sql},
        fields=[CLIENT_ID_FIELD],
    )
    # metadata only, written by something outside the repo
    write_table(tmp_path, "telemetry_derived", "external_v1", metadata={})
    tables = [
        table_id("telemetry_derived", name)
        for name in [
            "no_id_v1",
            "short_retention_v1",
            "excluded_v1",
            "clients",
            "external_v1",
        ]
    ]

    with mock.patch.object(
        check_module,
        "NOT_SHREDDED",
        {table_id("telemetry_derived", "excluded_v1"): "reason"},
    ):
        result = run_check(tmp_path, tables, schemas)

    assert result.candidates == []
    assert result.findings == []


def test_missing_sources_finding(tmp_path, schemas, delete_targets):
    write_table(
        tmp_path,
        "telemetry_derived",
        "fenix_clients_v1",
        sql=f"SELECT client_id FROM `{PROJECT}.{STABLE}.metrics_v1` UNION ALL "
        f"SELECT client_id FROM `{PROJECT}.org_mozilla_firefox_beta_stable.metrics_v1`",
        fields=[CLIENT_ID_FIELD],
    )
    table = table_id("telemetry_derived", "fenix_clients_v1")
    delete_targets[
        DeleteTarget(table="telemetry_derived.fenix_clients_v1", field=CLIENT_ID)
    ] = DeleteSource(
        table=FIREFOX_SOURCE.table,
        field=FIREFOX_SOURCE.field,
        conditions=("submission_date > '2020-01-01'",),
    )

    result = run_check(tmp_path, [table], schemas)

    # the configured source has conditions but still counts as covered
    assert [(f.table, f.kind, f.missing_sources) for f in result.findings] == [
        (table, FindingKind.MISSING_SOURCES, [BETA_SOURCE])
    ]


def test_configured_app_view(tmp_path, schemas, delete_targets):
    """Configured per-app views are expanded before comparing."""
    write_table(
        tmp_path,
        "telemetry_derived",
        "fenix_clients_v1",
        sql=f"SELECT client_id FROM `{PROJECT}.{STABLE}.metrics_v1` UNION ALL "
        f"SELECT client_id FROM `{PROJECT}.org_mozilla_firefox_beta_stable.metrics_v1`",
        fields=[CLIENT_ID_FIELD],
    )
    delete_targets[
        DeleteTarget(table="telemetry_derived.fenix_clients_v1", field=CLIENT_ID)
    ] = DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID)

    result = run_check(
        tmp_path, [table_id("telemetry_derived", "fenix_clients_v1")], schemas
    )

    assert result.findings == []


def test_glean_auto_discovery_counts_as_configured(tmp_path, schemas, delete_targets):
    write_table(
        tmp_path,
        DERIVED,
        "clients_v1",
        sql=f"SELECT client_info.client_id AS client_id FROM `{PROJECT}.{STABLE}.metrics_v1`",
        fields=[CLIENT_ID_FIELD],
    )

    result = run_check(tmp_path, [table_id(DERIVED, "clients_v1")], schemas)

    assert result.candidates == [table_id(DERIVED, "clients_v1")]
    assert result.findings == []


CLIENT_INFO_FIELD = {
    "name": "client_info",
    "type": "RECORD",
    "mode": "NULLABLE",
    "fields": [CLIENT_ID_FIELD],
}


@pytest.mark.parametrize(
    "glean_id_field",
    [CLIENT_INFO_FIELD, CLIENT_ID_FIELD],
    ids=["client_info.client_id", "client_id"],
)
def test_uncovered_id_column_finding(tmp_path, schemas, delete_targets, glean_id_field):
    """Auto-discovery only deletes on the Glean id, not another *client_id column."""
    write_table(
        tmp_path,
        DERIVED,
        "events_v1",
        sql=f"SELECT * FROM `{PROJECT}.{STABLE}.metrics_v1`",
        fields=[glean_id_field, {"name": "legacy_client_id", "type": "STRING"}],
    )
    table = table_id(DERIVED, "events_v1")

    result = run_check(tmp_path, [table], schemas)

    assert findings_by_table(result) == {(table, FindingKind.UNCOVERED_ID_COLUMN)}
    assert result.findings[0].message.startswith("`legacy_client_id`.")


@pytest.mark.parametrize(
    "glean_id_field",
    [CLIENT_INFO_FIELD, CLIENT_ID_FIELD],
    ids=["client_info.client_id", "client_id"],
)
@pytest.mark.parametrize(
    "column",
    ["legacy_telemetry_client_id", "ga_client_id", "ga4_ga_client_id"],
)
def test_extra_id_columns_not_reported(
    tmp_path, schemas, delete_targets, glean_id_field, column
):
    """The Glean id covers the legacy telemetry id, and GA ids can't be deleted."""
    write_table(
        tmp_path,
        DERIVED,
        "baseline_clients_daily_v1",
        sql=f"SELECT * FROM `{PROJECT}.{STABLE}.metrics_v1`",
        fields=[glean_id_field, {"name": column, "type": "STRING"}],
    )

    result = run_check(
        tmp_path, [table_id(DERIVED, "baseline_clients_daily_v1")], schemas
    )

    assert result.findings == []


def test_unresolved_own_lineage(tmp_path, schemas, delete_targets):
    """A table whose own references can't be followed is unresolved unless configured."""
    write_table(
        tmp_path,
        "telemetry_derived",
        "python_v1",
        files={"query.py": ""},
        fields=[CLIENT_ID_FIELD],
    )
    write_table(
        tmp_path,
        "telemetry_derived",
        "configured_python_v1",
        files={"query.py": ""},
        fields=[CLIENT_ID_FIELD],
    )
    delete_targets[
        DeleteTarget(table="telemetry_derived.configured_python_v1", field=CLIENT_ID)
    ] = FIREFOX_SOURCE
    unconfigured = table_id("telemetry_derived", "python_v1")
    configured = table_id("telemetry_derived", "configured_python_v1")

    result = run_check(tmp_path, [unconfigured, configured], schemas)

    assert findings_by_table(result) == {(unconfigured, FindingKind.UNRESOLVED_TABLE)}
    assert "scheduling.referenced_tables" in result.findings[0].message
    assert result.unresolved_references == {}
    assert result.unresolved_lineage == {
        configured: "query.py without scheduling.referenced_tables"
    }
    assert result.upstream_stable_tables == {}
    with pytest.raises(ValueError, match="query.py without"):
        StaticLineage(tmp_path).upstream_stable_tables(configured)
    assert f"- `{configured}`: its own SQL (" in format_markdown(result)


@pytest.mark.parametrize(
    "metadata,reason",
    [
        ("scheduling: [unclosed", "metadata.yaml could not be loaded"),
        (
            yaml.dump({"scheduling": {"referenced_tables": [[STABLE, "metrics_v1"]]}}),
            "scheduling.referenced_tables has entries that aren't",
        ),
    ],
)
def test_bad_referenced_tables(tmp_path, metadata, reason):
    table_dir = write_table(tmp_path, DERIVED, "python_v1", files={"query.py": ""})
    (table_dir / "metadata.yaml").write_text(metadata)

    references, found_reason = StaticLineage(tmp_path).direct_references(
        table_id(DERIVED, "python_v1")
    )

    assert references == frozenset()
    assert found_reason.startswith(reason)


def test_legacy_mobile_sources_dropped(tmp_path, schemas, delete_targets):
    """Legacy mobile sources are dropped without dropping the Glean source."""
    ios_stable = "org_mozilla_ios_firefox_stable"
    ios_schemas = schemas + [
        stable_schema("org_mozilla_ios_firefox", "deletion_request_v1"),
        stable_schema("org_mozilla_ios_firefox", "metrics_v1"),
    ]
    channels = {**CHANNELS, "org_mozilla_ios_firefox": "firefox_ios"}
    delete_targets[DeleteTarget(table=f"{ios_stable}.metrics_v1", field=CLIENT_ID)] = (
        DeleteSource(table=f"{ios_stable}.deletion_request_v1", field=GLEAN_CLIENT_ID),
        DeleteSource(
            table=f"{ios_stable}.deletion_request_v1",
            field="metrics.uuid.legacy_ids_client_id",
        ),
    )
    write_table(
        tmp_path,
        "telemetry_derived",
        "ios_clients_v1",
        sql=f"SELECT client_info.client_id AS client_id FROM `{PROJECT}.{ios_stable}.metrics_v1`",
        fields=[CLIENT_ID_FIELD],
    )
    table = table_id("telemetry_derived", "ios_clients_v1")

    result = check_tables(
        [table], tmp_path, schemas=ios_schemas, channel_to_app_name=channels
    )

    assert [f.missing_sources for f in result.findings] == [
        [DeleteSource(table=f"{ios_stable}.deletion_request_v1", field=GLEAN_CLIENT_ID)]
    ]


def test_client_id_sources_need_client_id_column(tmp_path, schemas, delete_targets):
    """Tables without a client id, e.g. usage reporting, don't expect client id sources."""
    write_table(
        tmp_path,
        "telemetry_derived",
        "context_v1",
        sql=f"SELECT context_id FROM `{PROJECT}.{STABLE}.metrics_v1`",
        fields=[CONTEXT_ID_FIELD],
    )
    table = table_id("telemetry_derived", "context_v1")

    result = run_check(tmp_path, [table], schemas)

    assert result.candidates == [table]
    assert result.findings == []


def test_additional_deletion_requests(tmp_path, schemas, delete_targets):
    write_table(
        tmp_path,
        DERIVED,
        "additional_deletion_requests_v1",
        sql="SELECT 1",
        fields=[CLIENT_ID_FIELD],
    )
    write_table(
        tmp_path,
        "telemetry_derived",
        "firefox_clients_v1",
        sql=f"SELECT client_id FROM `{PROJECT}.{STABLE}.metrics_v1`",
        fields=[CLIENT_ID_FIELD],
    )
    table = table_id("telemetry_derived", "firefox_clients_v1")

    result = run_check(tmp_path, [table], schemas)

    assert result.findings[0].missing_sources == [
        DeleteSource(
            table=f"{DERIVED}.additional_deletion_requests_v1", field=CLIENT_ID
        ),
        FIREFOX_SOURCE,
    ]


def test_dry_run_without_schema(tmp_path, schemas, delete_targets, mock_dry_run):
    write_table(
        tmp_path,
        "telemetry_derived",
        "generated_v1",
        sql=f"SELECT client_id FROM `{PROJECT}.{STABLE}.metrics_v1`",
    )
    write_table(tmp_path, "telemetry_derived", "python_v1", files={"query.py": ""})
    generated = table_id("telemetry_derived", "generated_v1")
    python = table_id("telemetry_derived", "python_v1")

    result = run_check(tmp_path, [generated, python], schemas)

    assert result.candidates == [generated]
    assert findings_by_table(result) == {
        (generated, FindingKind.NOT_SHREDDED),
        (python, FindingKind.UNRESOLVED_TABLE),
    }


def test_dry_run_failure_is_unresolved(tmp_path, schemas, delete_targets):
    write_table(tmp_path, "telemetry_derived", "generated_v1", sql="SELECT 1")
    table = table_id("telemetry_derived", "generated_v1")

    with mock.patch.object(
        check_module,
        "dry_run_field_paths",
        return_value=[(frozenset(), "dry run returned no schema (skipped or empty)")],
    ):
        result = run_check(tmp_path, [table], schemas)

    assert findings_by_table(result) == {(table, FindingKind.UNRESOLVED_TABLE)}
    assert "skipped" in result.findings[0].message


def test_dry_run_columns_used_for_glean_targets(
    tmp_path, schemas, delete_targets, mock_dry_run
):
    """A Glean derived table without schema.yaml is auto-discovered from its dry run."""
    write_table(
        tmp_path,
        DERIVED,
        "generated_v1",
        sql=f"SELECT client_info.client_id AS client_id FROM `{PROJECT}.{STABLE}.metrics_v1`",
    )

    result = run_check(tmp_path, [table_id(DERIVED, "generated_v1")], schemas)

    assert result.findings == []
    mock_dry_run.assert_called_once()


def test_dry_run_table_in_other_project(
    tmp_path, schemas, delete_targets, mock_dry_run
):
    """Dry run columns of tables outside shared-prod don't break Glean auto-discovery."""
    other_project = "moz-fx-data-marketing-prod"
    write_table(
        tmp_path,
        DERIVED,
        "generated_v1",
        sql=f"SELECT client_id FROM `{PROJECT}.{STABLE}.metrics_v1`",
        project=other_project,
    )
    table = table_id(DERIVED, "generated_v1", project=other_project)

    result = run_check(tmp_path, [table], schemas)

    assert result.candidates == [table]
    assert findings_by_table(result) == {(table, FindingKind.NOT_SHREDDED)}


def test_format(tmp_path, schemas, delete_targets):
    write_table(
        tmp_path,
        "telemetry_derived",
        "firefox_clients_v1",
        sql=f"SELECT client_id FROM `{PROJECT}.{STABLE}.metrics_v1` "
        f"JOIN `{PROJECT}.{DERIVED}.external_v1` USING (client_id)",
        fields=[CLIENT_ID_FIELD],
    )
    table = table_id("telemetry_derived", "firefox_clients_v1")

    result = run_check(tmp_path, [table], schemas)
    markdown = format_markdown(result)

    assert f"### `{table}`" in markdown
    assert f"`{STABLE}.deletion_request_v1` on `client_info.client_id`" in markdown
    assert "NOT_SHREDDED" in markdown
    assert check_module.CONFIG_LINK in markdown
    assert f"`{table}`: `{table_id(DERIVED, 'external_v1')}`" in markdown
    assert "Tables downstream of these aren't checked" in markdown
    assert '"kind": "not shredded"' in format_json(result)


def test_format_counts_unresolved_tables_separately(tmp_path, schemas, delete_targets):
    write_table(
        tmp_path,
        DERIVED,
        "clean_v1",
        sql=f"SELECT client_info FROM `{PROJECT}.{STABLE}.metrics_v1`",
        fields=[{"name": "client_info", "type": "RECORD", "fields": [CLIENT_ID_FIELD]}],
    )
    write_table(
        tmp_path,
        DERIVED,
        "script_v1",
        files={"script.sql": f"SELECT 1 FROM `{PROJECT}.{STABLE}.metrics_v1`"},
    )
    tables = [table_id(DERIVED, "clean_v1"), table_id(DERIVED, "script_v1")]

    markdown = format_markdown(run_check(tmp_path, tables, schemas))

    assert "1 table(s) with id columns checked, 0 with findings." in markdown
    assert "1 more table(s) couldn't be checked" in markdown


@pytest.fixture
def cli_mocks(schemas, delete_targets):
    with (
        mock.patch("bigquery_etl.shredder.cli.is_authenticated", return_value=True),
        mock.patch("bigquery_etl.shredder.cli.get_id_token"),
        mock.patch.object(
            check_module, "get_stable_table_schemas", return_value=schemas
        ),
        mock.patch.object(
            check_module,
            "get_glean_app_id_to_app_name_mapping",
            return_value=CHANNELS,
        ),
    ):
        yield


def test_cli_exit_codes(tmp_path, cli_mocks):
    base, pr = tmp_path / "base", tmp_path / "pr"
    base.mkdir()
    write_table(
        pr,
        "telemetry_derived",
        "firefox_clients_v1",
        sql=f"SELECT client_id FROM `{PROJECT}.{STABLE}.metrics_v1`",
        fields=[CLIENT_ID_FIELD],
    )
    write_table(pr, DERIVED, "clients_v1", sql="SELECT 1", fields=[CLIENT_ID_FIELD])
    output = tmp_path / "report.md"
    runner = CliRunner()

    result = runner.invoke(
        shredder,
        [
            "check",
            "--sql-dir",
            str(pr),
            "--base-sql-dir",
            str(base),
            "--output",
            str(output),
        ],
    )
    assert result.exit_code == 3, result.output
    assert "firefox_clients_v1" in output.read_text()

    json_output = tmp_path / "report.json"
    result = runner.invoke(
        shredder,
        [
            "check",
            "--sql-dir",
            str(pr),
            "--base-sql-dir",
            str(base),
            "--json-output",
            str(json_output),
        ],
    )
    assert result.exit_code == 3, result.output
    assert result.stdout.startswith("## Shredder config check")
    findings = json.loads(json_output.read_text())["findings"]
    assert [finding["kind"] for finding in findings] == ["not shredded"]

    result = runner.invoke(
        shredder,
        ["check", "--sql-dir", str(pr), str(pr / PROJECT / DERIVED / "clients_v1")],
    )
    assert result.exit_code == 0, result.output
    assert result.stdout.startswith("## Shredder config check")


def test_cli_usage(tmp_path, cli_mocks):
    runner = CliRunner()
    assert runner.invoke(shredder, ["check", "--sql-dir", str(tmp_path)]).exit_code == 2
    assert (
        runner.invoke(
            shredder,
            [
                "check",
                "--sql-dir",
                str(tmp_path),
                "--base-sql-dir",
                str(tmp_path),
                str(tmp_path),
            ],
        ).exit_code
        == 2
    )


def test_cli_path_checked_before_credentials(tmp_path):
    sql_dir = tmp_path / "sql"
    sql_dir.mkdir()
    with mock.patch("bigquery_etl.shredder.cli.is_authenticated", return_value=False):
        # Wide terminal so rich-click doesn't wrap the error message.
        result = CliRunner().invoke(
            shredder,
            ["check", "--sql-dir", str(sql_dir), str(tmp_path)],
            env={"COLUMNS": "1000"},
        )
    assert result.exit_code == 2
    assert "is not in" in result.output


def test_cli_no_credentials(tmp_path):
    base, pr = tmp_path / "base", tmp_path / "pr"
    base.mkdir()
    write_table(pr, DERIVED, "clients_v1", sql="SELECT 1", fields=[CLIENT_ID_FIELD])
    with mock.patch("bigquery_etl.shredder.cli.is_authenticated", return_value=False):
        result = CliRunner().invoke(
            shredder,
            ["check", "--sql-dir", str(pr), "--base-sql-dir", str(base)],
        )
    assert result.exit_code == 1
    assert "credentials" in result.output


def test_cli_no_changed_tables(tmp_path):
    """Nothing is downloaded and no credentials are needed when no tables changed."""
    output = tmp_path / "report.md"
    with (
        mock.patch(
            "bigquery_etl.shredder.cli.is_authenticated", return_value=False
        ) as is_authenticated,
        mock.patch.object(check_module, "get_stable_table_schemas") as get_schemas,
    ):
        result = CliRunner().invoke(
            shredder,
            [
                "check",
                "--sql-dir",
                str(tmp_path),
                "--base-sql-dir",
                str(tmp_path),
                "--output",
                str(output),
            ],
        )
    assert result.exit_code == 0, result.output
    assert output.read_text().startswith("## Shredder config check")
    is_authenticated.assert_not_called()
    get_schemas.assert_not_called()


def test_no_candidates_skips_downloads(tmp_path):
    write_table(tmp_path, DERIVED, "counts_v1", sql="SELECT 1", fields=[])
    with (
        mock.patch.object(check_module, "get_stable_table_schemas") as get_schemas,
        mock.patch.object(
            check_module, "get_glean_app_id_to_app_name_mapping"
        ) as get_channels,
    ):
        result = check_tables([table_id(DERIVED, "counts_v1")], tmp_path)
    assert result.candidates == []
    get_schemas.assert_not_called()
    get_channels.assert_not_called()
