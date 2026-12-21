from pathlib import Path
from textwrap import dedent
from unittest.mock import patch

from bigquery_etl.metadata.parse_metadata import Metadata
from bigquery_etl.metadata.publish_metadata import attach_metadata, publish_metadata

TEST_DIR = Path(__file__).parent.parent


METADATA_FILE = (
    TEST_DIR
    / "data"
    / "test_sql"
    / "moz-fx-data-test-project"
    / "test"
    / "incremental_query_v1"
    / "metadata.yaml"
)


class TestPublishMetadata(object):
    @patch("google.cloud.bigquery.Client")
    @patch("google.cloud.bigquery.Table")
    def test_publish_metadata_with_managed_label(
        self, mock_bigquery_table, mock_bigquery_client
    ):
        mock_bigquery_client().get_table.return_value = mock_bigquery_table()
        metadata = Metadata.from_file(METADATA_FILE)

        publish_metadata(
            mock_bigquery_client(),
            "test_project",
            "test_dataset",
            "test_table",
            metadata,
            add_managed_label=True,
        )

        labels = mock_bigquery_client().update_table.call_args[0][0].labels
        assert labels["managed"] == ""
        assert labels["owner1"] == "test"

    @patch("google.cloud.bigquery.Client")
    @patch("google.cloud.bigquery.Table")
    def test_publish_metadata_managed_label_skips_views(
        self, mock_bigquery_table, mock_bigquery_client
    ):
        mock_bigquery_table().table_type = "VIEW"
        mock_bigquery_client().get_table.return_value = mock_bigquery_table()
        metadata = Metadata.from_file(METADATA_FILE)

        publish_metadata(
            mock_bigquery_client(),
            "test_project",
            "test_dataset",
            "test_view",
            metadata,
            add_managed_label=True,
        )

        labels = mock_bigquery_client().update_table.call_args[0][0].labels
        assert "managed" not in labels
        assert labels["owner1"] == "test"

    @patch("google.cloud.bigquery.Client")
    @patch("google.cloud.bigquery.Table")
    def test_publish_metadata(self, mock_bigquery_table, mock_bigquery_client):
        mock_bigquery_client().get_table.return_value = mock_bigquery_table()

        metadata = Metadata.from_file(METADATA_FILE)

        project = "test_project"
        dataset = "test_dataset"
        table = "test_table"
        publish_metadata(mock_bigquery_client(), project, dataset, table, metadata)

        assert mock_bigquery_client().update_table.call_count == 1
        assert (
            mock_bigquery_client().update_table.call_args[0][0].friendly_name
            == "Test table for an incremental query"
        )
        assert (
            mock_bigquery_client().update_table.call_args[0][0].description
            == "Test table for an incremental query"
        )
        assert mock_bigquery_client().update_table.call_args[0][0].labels == {
            "dag": "bqetl_events",
            "deprecated": "true",
            "incremental": "",
            "incremental_export": "",
            "monitoring": "true",
            "owner1": "test",
            "public_json": "",
            "schedule": "daily",
        }
        assert (
            mock_bigquery_client()
            .get_table("moz-fx-data-test-project.test.incremental_query_v1")
            .friendly_name
            == "Test table for an incremental query"
        )
        assert (
            mock_bigquery_table().friendly_name == "Test table for an incremental query"
        )
        assert (
            mock_bigquery_table().description == "Test table for an incremental query"
        )
        assert mock_bigquery_table().labels == {
            "dag": "bqetl_events",
            "deprecated": "true",
            "incremental": "",
            "incremental_export": "",
            "monitoring": "true",
            "owner1": "test",
            "public_json": "",
            "schedule": "daily",
        }

    @patch("google.cloud.bigquery.Table")
    def test_attach_metadata_require_partition_filter(
        self, mock_bigquery_table, tmp_path
    ):
        metadata_yaml = dedent("""
            friendly_name: Test
            description: Test
            owners:
              - test@mozilla.com
            bigquery:
              time_partitioning:
                type: day
                field: submission_date
        """)
        metadata_file = tmp_path / "metadata.yaml"

        # (require_partition_filter line, initial table value, expected value)
        cases = [
            ("    require_partition_filter: true\n", False, True),
            ("    require_partition_filter: false\n", True, False),
            ("", True, False),
        ]
        for require_line, initial, expected in cases:
            metadata_file.write_text(metadata_yaml + require_line)
            table = mock_bigquery_table()
            table.require_partition_filter = initial

            attach_metadata(metadata_file, table)

            assert table.require_partition_filter is expected
