import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import click
import pytest
from click.testing import CliRunner
from click.utils import strip_ansi
from google.api_core.exceptions import Forbidden, NotFound
from google.cloud import bigquery

from bigquery_etl.cli.query import clean
from bigquery_etl.deprecation.orphaned_tables import (
    MERGED_TREE_MARKER,
    ORPHANED_LABEL,
    clean_orphaned_tables,
)

PROJECT = "moz-fx-data-shared-prod"
NOW = datetime.now(timezone.utc)


class FakeClient:
    """Stands in for a BigQuery client, holding managed tables by ID."""

    def __init__(self, *tables, failing=(), dropped=(), unreadable=()):
        self.tables = {t.table_id: t for t in tables}
        self.failing = {f"{PROJECT}.d.{name}" for name in failing}
        self.dropped = {f"{PROJECT}.d.{name}" for name in dropped}
        self.unreadable = {f"{PROJECT}.{dataset}" for dataset in unreadable}
        self.queried = set()
        self.updates = []

    def list_datasets(self, project):
        datasets = {t.split(".")[1] for t in self.tables}
        return [SimpleNamespace(dataset_id=d) for d in sorted(datasets)]

    def query(self, sql):
        # list_managed_tables queries one dataset's INFORMATION_SCHEMA
        dataset = re.search(r"`([^`]+)\.INFORMATION_SCHEMA\.TABLES`", sql).group(1)
        self.queried.add(dataset)
        if dataset in self.unreadable:
            raise Forbidden(dataset)
        rows = [
            SimpleNamespace(table_id=i, orphaned=ORPHANED_LABEL in t.table.labels)
            for i, t in self.tables.items()
            if i.startswith(f"{dataset}.")
        ]
        return SimpleNamespace(result=lambda: rows)

    def get_table(self, table_id):
        if table_id in self.dropped:
            raise NotFound(table_id)
        table = bigquery.Table(table_id)
        table.expires = self.tables[table_id].table.expires
        table.labels = dict(self.tables[table_id].table.labels)
        return table

    def update_table(self, table, fields):
        assert fields == ["expires", "labels"]
        if f"{table.project}.{table.dataset_id}.{table.table_id}" in self.failing:
            raise Forbidden("no access")
        self.updates.append(table)


def managed(name, expires=None, dataset="d", **labels):
    """Return a managed table <dataset>.<name>, as the fake client stores it."""
    table = bigquery.Table(f"{PROJECT}.{dataset}.{name}")
    table.expires = expires
    table.labels = {"managed": "", **labels}
    return SimpleNamespace(table_id=f"{PROJECT}.{dataset}.{name}", table=table)


@pytest.fixture
def sql_dir(tmp_path):
    """A sql dir with d.kept_v1, and d.empty_v1 holding no files."""
    (tmp_path / "sql" / PROJECT / "d" / "kept_v1").mkdir(parents=True)
    (tmp_path / "sql" / PROJECT / "d" / "kept_v1" / "metadata.yaml").touch()
    (tmp_path / "sql" / PROJECT / "d" / "empty_v1").mkdir()
    (tmp_path / "sql" / MERGED_TREE_MARKER).touch()
    return str(tmp_path / "sql")


def run(client, sql_dir, echoed=None, **kwargs):
    echoed = [] if echoed is None else echoed
    clean_orphaned_tables(client, PROJECT, sql_dir, echo=echoed.append, **kwargs)
    return "\n".join(echoed)


def summary(skipped=0, earlier=0):
    return f"Skipped {skipped} that are already set to expire, and {earlier} expiring from earlier runs."


def updates(client):
    return {
        t.table_id: (t.expires, t.labels.get(ORPHANED_LABEL, "unset"))
        for t in client.updates
    }


def test_expires_orphans_and_leaves_tables_with_a_directory(sql_dir):
    client = FakeClient(
        managed("kept_v1"),
        managed("empty_v1"),
        managed("gone_v1"),
        # raw ping data is never touched, though it has no directory
        managed("raw_v1", dataset="d_stable"),
        managed("raw_v1", dataset="d_live"),
    )

    before = datetime.now(timezone.utc)
    output = run(client, sql_dir)
    after = datetime.now(timezone.utc)

    # empty_v1's directory has no files, but still counts
    expires, orphaned_on = updates(client)["gone_v1"]
    assert updates(client).keys() == {"gone_v1"}
    # Table.expires keeps only milliseconds
    later = timedelta(days=30)
    assert before + later - timedelta(milliseconds=1) <= expires <= after + later
    assert orphaned_on in {f"{before:%Y-%m-%d}", f"{after:%Y-%m-%d}"}
    # the managed label is kept
    assert client.updates[0].labels["managed"] == ""
    assert client.queried == {f"{PROJECT}.d"}
    assert f"Expired {PROJECT}.d.gone_v1" in output
    assert output.endswith(f"Expired 1 tables and restored 0. {summary()}")


@pytest.mark.parametrize(
    "table, expected, skipped_line, counts",
    [
        # tables that already expire are going away anyway
        (managed("gone_v1", NOW + timedelta(days=90)), {}, True, summary(skipped=1)),
        # this job set the expiration on an earlier run
        (
            managed("gone_v1", NOW + timedelta(days=20), orphaned_on="2026-11-27"),
            {},
            False,
            summary(earlier=1),
        ),
        # orphaned before, but someone removed the expiration
        (
            managed("gone_v1", orphaned_on="2026-11-27"),
            {"gone_v1": "2026-11-27"},
            False,
            summary(),
        ),
    ],
)
def test_only_tables_without_an_expiration_are_expired(
    sql_dir, table, expected, skipped_line, counts
):
    client = FakeClient(table)

    output = run(client, sql_dir)

    # the date it was first found orphaned is kept
    assert {t: label for t, (_, label) in updates(client).items()} == expected
    skipped = f"Skipped {PROJECT}.d.gone_v1, which is already set to expire on "
    assert (skipped in output) == skipped_line
    assert output.endswith(counts)


def test_restores_tables_whose_directory_came_back(sql_dir):
    client = FakeClient(
        managed("kept_v1", NOW + timedelta(days=20), orphaned_on="2026-11-27")
    )

    output = run(client, sql_dir)

    # None removes the label
    assert updates(client) == {"kept_v1": (None, None)}
    assert f"Restored {PROJECT}.d.kept_v1" in output


def test_a_failed_table_or_dataset_doesnt_stop_the_others(sql_dir):
    client = FakeClient(
        managed("gone_v1"),
        managed("gone_v2"),
        managed("dropped_v1"),
        managed("kept_v1", orphaned_on="2026-11-27"),
        managed("other_v1", dataset="unreadable"),
        failing=["gone_v1"],
        dropped=["dropped_v1"],
        unreadable=["unreadable"],
    )
    echoed = []

    with pytest.raises(click.ClickException, match="2 tables or datasets failed"):
        run(client, sql_dir, echoed)

    # the restore still ran, and dropped_v1 was skipped
    assert updates(client).keys() == {"gone_v2", "kept_v1"}
    assert f"Failed to change {PROJECT}.d.gone_v1: " in "\n".join(echoed)
    assert f"Failed to list tables in {PROJECT}.unreadable: " in "\n".join(echoed)


def test_outside_the_merged_tree_only_dry_runs(sql_dir):
    (Path(sql_dir) / MERGED_TREE_MARKER).unlink()
    client = FakeClient(managed("gone_v1"))

    with pytest.raises(click.ClickException, match=MERGED_TREE_MARKER):
        run(client, sql_dir)
    output = run(client, sql_dir, dry_run=True)
    assert f"Would expire {PROJECT}.d.gone_v1" in output
    assert output.endswith(f"Would expire 1 tables and restore 0. {summary()}")
    assert not client.updates


def test_missing_project_directory_is_refused(tmp_path):
    (tmp_path / "sql").mkdir()
    (tmp_path / "sql" / MERGED_TREE_MARKER).touch()

    with pytest.raises(click.ClickException, match="doesn't exist"):
        run(FakeClient(managed("gone_v1")), str(tmp_path / "sql"))


def test_cli_passes_options_through(sql_dir):
    with (
        patch("bigquery_etl.cli.query.bigquery.Client"),
        patch("bigquery_etl.cli.query.clean_orphaned_tables") as clean_tables,
    ):
        result = CliRunner().invoke(
            clean,
            [f"--sql-dir={sql_dir}", f"--project-id={PROJECT}", "--dry-run"]
            + ["--expiration-days=7"],
        )

    assert result.exit_code == 0, result.output
    kwargs = clean_tables.call_args.kwargs
    assert (kwargs["dry_run"], kwargs["expiration_days"]) == (True, 7)


def test_cli_requires_a_project_id(sql_dir):
    with patch("bigquery_etl.cli.query.clean_orphaned_tables") as clean_tables:
        result = CliRunner().invoke(clean, [f"--sql-dir={sql_dir}", "--dry-run"])

    assert result.exit_code != 0
    assert "Missing option '--project-id'" in strip_ansi(result.output)
    assert not clean_tables.called


def test_public_sql_dir_never_has_the_merged_tree_marker():
    # it would make every bigquery-etl checkout look like the merged tree
    assert not (Path(__file__).parents[2] / "sql" / MERGED_TREE_MARKER).exists()
