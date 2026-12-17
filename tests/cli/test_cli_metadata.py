import json
import os
import shutil
import subprocess
import tempfile
from datetime import date, datetime
from pathlib import Path
from unittest.mock import patch

import pytest
import requests
import yaml
from click.testing import CliRunner
from dateutil.relativedelta import relativedelta

from bigquery_etl.cli.metadata import (
    delete,
    deprecate,
    get_downstream_lineage,
    open_deletion_prs,
    publish,
    update,
)
from bigquery_etl.cli.metadata import validate as validate_command
from bigquery_etl.config import ConfigLoader
from bigquery_etl.datahub.auth import LoginError
from bigquery_etl.datahub.lineage import AuthError, LineageTooLargeError
from bigquery_etl.deprecation import delete_artifact
from bigquery_etl.metadata.parse_metadata import Metadata
from bigquery_etl.metadata.validate_metadata import (
    BIGEYE_PREDEFINED_FILE,
    CODEOWNERS_FILE,
    count_schema_fields,
    find_bigeye_checks,
    validate,
    validate_asset_level,
    validate_change_control,
    validate_col_desc_enforced,
    validate_query_parameters,
    validate_shredder_mitigation,
)
from bigquery_etl.schema import Schema

TEST_DIR = Path(__file__).parent.parent


class TestMetadata:
    test_path = "sql/moz-fx-data-shared-prod/telemetry_derived/query_v1"

    @property
    def codeowners_filename(self) -> str:
        return "CODEOWNERS_TEST"

    @pytest.fixture
    def runner(self):
        return CliRunner()

    def check_metadata(
        self, runner, metadata_conf, codeowners_conf=None, expected_result=None
    ):
        codeowners_file = os.path.join(self.test_path, self.codeowners_filename)
        with runner.isolated_filesystem():
            os.makedirs(self.test_path)
            with open(
                f"{self.test_path}/metadata.yaml",
                "w",
            ) as f:
                f.write(yaml.dump(metadata_conf))

            metadata = Metadata.from_file(f"{self.test_path}/metadata.yaml")
            with open(codeowners_file, "w") as codeowners:
                codeowners.write(codeowners_conf or "")

            assert self.codeowners_filename in os.listdir(self.test_path)
            assert (
                validate_change_control(
                    file_path=self.test_path,
                    metadata=metadata,
                    codeowners_file=codeowners_file,
                )
                is expected_result
            )

    def test_validate_change_control_no_owners_in_codeowners(self, runner):
        metadata = {
            "friendly_name": "test",
            "owners": ["test@example.org"],
            "labels": {"change_controlled": "true", "foo": "abc"},
        }
        self.check_metadata(
            runner=runner, metadata_conf=metadata, expected_result=False
        )

    def test_validate_change_control_no_owners_in_metadata(self, runner):
        metadata = {
            "friendly_name": "test",
            "labels": {"change_controlled": "true", "foo": "abc"},
        }
        self.check_metadata(
            runner=runner, metadata_conf=metadata, expected_result=False
        )

    def test_validate_change_control_ok(self, runner):
        metadata = {
            "friendly_name": "test",
            "owners": ["test@example.org"],
            "labels": {"change_controlled": "true"},
        }
        codeowners = (
            "/sql/moz-fx-data-shared-prod/telemetry_derived/query_v1 test@example.org"
        )
        self.check_metadata(
            runner=runner,
            metadata_conf=metadata,
            codeowners_conf=codeowners,
            expected_result=True,
        )

    def test_validate_change_control_at_lest_one_owner(self, runner):
        metadata = {
            "friendly_name": "test",
            "owners": [
                "test@example.org",
                "test2@example.org",
                "test3@example.org",
            ],
            "labels": {"change_controlled": "true", "foo": "abc"},
        }
        codeowners = (
            "/sql/moz-fx-data-shared-prod/telemetry_derived/query_v1 test2@example.org"
        )
        self.check_metadata(
            runner=runner,
            metadata_conf=metadata,
            codeowners_conf=codeowners,
            expected_result=True,
        )

    @patch("bigquery_etl.metadata.validate_metadata.validate_change_control")
    def test_validate_change_control_called_with_correct_project(
        self, mock_validate_change_control, runner
    ):
        project = "test-project"
        test_path = f"sql/{project}/fenix_derived/query_v1"
        metadata = {
            "friendly_name": "test",
            "owners": [
                "test@example.org",
                "test2@example.org",
                "test3@example.org",
            ],
            "labels": {"change_controlled": "true", "foo": "abc"},
        }
        with runner.isolated_filesystem():
            os.makedirs(test_path)
            with open(f"{test_path}/metadata.yaml", "w") as f:
                f.write(yaml.dump(metadata))

            validate(target=test_path)

            metadata = Metadata.from_file(f"{test_path}/metadata.yaml")

            mock_validate_change_control.assert_called_once()
            mock_validate_change_control.assert_called_once_with(
                file_path=test_path,
                metadata=metadata,
                codeowners_file=CODEOWNERS_FILE,
                project_id=project,
            )

    def test_validate_change_control_all_owners(self, runner):
        metadata = {
            "friendly_name": "test",
            "owners": [
                "test@example.org",
                "test2@example.org",
                "test3@example.org",
            ],
            "labels": {"change_controlled": "true", "foo": "abc"},
        }
        codeowners = "/sql/moz-fx-data-shared-prod/telemetry_derived/query_v1 test@example.org test2@example.org test3@example.org"
        self.check_metadata(
            runner=runner,
            metadata_conf=metadata,
            codeowners_conf=codeowners,
            expected_result=True,
        )

    def test_validate_change_control_all_owners_using_wildcard(self, runner):
        metadata = {
            "friendly_name": "test",
            "owners": [
                "test@example.org",
                "test2@example.org",
                "test3@example.org",
            ],
            "labels": {"change_controlled": "true", "foo": "abc"},
        }
        codeowners = (
            "/sql/**/query_v1 test@example.org test2@example.org test3@example.org"
        )
        self.check_metadata(
            runner=runner,
            metadata_conf=metadata,
            codeowners_conf=codeowners,
            expected_result=True,
        )

    def test_validate_change_control_github_identity(self, runner):
        metadata = {
            "friendly_name": "test",
            "owners": [
                "test@example.org",
                "test2@example.org",
                "mozilla/reviewers",
            ],
            "labels": {"change_controlled": "true", "foo": "abc"},
        }
        codeowners = (
            "/sql/moz-fx-data-shared-prod/telemetry_derived/query_v1 @mozilla/reviewers"
        )
        self.check_metadata(
            runner=runner,
            metadata_conf=metadata,
            codeowners_conf=codeowners,
            expected_result=True,
        )

    def test_validate_change_control_no_label(self, runner):
        metadata = {
            "friendly_name": "test",
            "owners": ["test@example.org"],
            "labels": {"foo": "abc"},
        }
        self.check_metadata(runner=runner, metadata_conf=metadata, expected_result=True)

    def test_validate_change_control_more_than_one_owner_but_not_all(self, runner):
        metadata = {
            "friendly_name": "test",
            "owners": ["test@example.org", "test2@example.org", "test3@example.org"],
            "labels": {"change_controlled": "true"},
        }
        codeowners = "/sql/moz-fx-data-shared-prod/telemetry_derived/query_v1 test@example.org test2@example.org"
        self.check_metadata(
            runner=runner,
            metadata_conf=metadata,
            codeowners_conf=codeowners,
            expected_result=True,
        )

    def test_validate_change_control_commented_line(self, runner):
        metadata = {
            "friendly_name": "test",
            "owners": ["test@example.org", "test2@example.org"],
            "labels": {"change_controlled": "true"},
        }
        codeowners = (
            "#/sql/moz-fx-data-shared-prod/telemetry_derived/query_v1 test@example.org"
        )
        self.check_metadata(
            runner=runner,
            metadata_conf=metadata,
            codeowners_conf=codeowners,
            expected_result=False,
        )

    def test_count_schema_fields_empty_file(self):
        schema = ""
        assert count_schema_fields(schema) == (0, 0)
        schema = []
        assert count_schema_fields(schema) == (0, 0)

    def test_count_schema_fields_empty_schema(self, runner):
        schema = {"fields": []}
        with runner.isolated_filesystem():
            os.makedirs(self.test_path, exist_ok=True)
            schema_path = Path(self.test_path) / "schema.yaml"
            with open(schema_path, "w") as f:
                f.write(yaml.safe_dump(schema))
            assert count_schema_fields(Schema.from_schema_file(schema_path)) == (0, 0)

    def test_count_schema_fields_flat_schema(self, runner):
        schema = {
            "fields": [
                {"name": "column_1", "type": "STRING", "description": "Description 1"},
                {"name": "column_2", "type": "INTEGER", "description": "Description 2"},
            ]
        }
        with runner.isolated_filesystem():
            os.makedirs(self.test_path, exist_ok=True)
            schema_path = Path(self.test_path) / "schema.yaml"
            with open(schema_path, "w") as f:
                f.write(yaml.safe_dump(schema))
            schema_from_file = Schema.from_schema_file(schema_path).to_bigquery_schema()
            assert count_schema_fields(schema_from_file) == (2, 2)

    def test_count_schema_fields_missing_description(self, runner):
        schema = {
            "fields": [
                {"name": "column_1", "type": "STRING"},
                {"name": "column_2", "type": "INTEGER", "description": "Description 2"},
            ]
        }
        with runner.isolated_filesystem():
            os.makedirs(self.test_path, exist_ok=True)
            schema_path = Path(self.test_path) / "schema.yaml"
            with open(schema_path, "w") as f:
                f.write(yaml.safe_dump(schema))
            schema_from_file = Schema.from_schema_file(schema_path).to_bigquery_schema()
            assert count_schema_fields(schema_from_file) == (2, 1)

    def test_count_schema_fields_nested_schema(self, runner):
        schema = {
            "fields": [
                {
                    "name": "column_1",
                    "type": "RECORD",
                    "description": "Parent field",
                    "fields": [
                        {
                            "name": "column_1_1",
                            "type": "STRING",
                            "description": "Description 1.1",
                        },
                        {"name": "column_1_2", "type": "INTEGER"},
                    ],
                }
            ]
        }
        with runner.isolated_filesystem():
            os.makedirs(self.test_path, exist_ok=True)
            schema_path = Path(self.test_path) / "schema.yaml"
            with open(schema_path, "w") as f:
                f.write(yaml.safe_dump(schema))
            schema_from_file = Schema.from_schema_file(schema_path).to_bigquery_schema()
            assert count_schema_fields(schema_from_file) == (3, 2)

    def test_count_schema_fields_deep_nested_schema(self, runner):
        schema = {
            "fields": [
                {
                    "name": "column_1",
                    "type": "RECORD",
                    "description": "Description 1",
                    "fields": [
                        {
                            "name": "column_1_1",
                            "type": "RECORD",
                            "fields": [
                                {
                                    "name": "column_1_1_1",
                                    "description": "Description 1_1",
                                },
                            ],
                        }
                    ],
                }
            ]
        }
        with runner.isolated_filesystem():
            os.makedirs(self.test_path, exist_ok=True)
            schema_path = Path(self.test_path) / "schema.yaml"
            with open(schema_path, "w") as f:
                f.write(yaml.safe_dump(schema))
            schema_from_file = Schema.from_schema_file(schema_path).to_bigquery_schema()
            assert count_schema_fields(schema_from_file) == (3, 2)

    def test_find_bigeye_checks_missing(self, runner):
        assert find_bigeye_checks(self.test_path) is False

    def test_find_bigeye_checks_missing_volume_check(self, runner, capfd):
        with runner.isolated_filesystem():
            os.makedirs(self.test_path, exist_ok=True)
            bigeye_file_path = Path(self.test_path) / BIGEYE_PREDEFINED_FILE

            data = {
                "type": "BIGCONFIG_FILE",
                "tag_deployments": [
                    {
                        "column_selectors": [
                            {
                                "name": [{"name": f"{self.test_path}.*"}],
                                "metrics": [
                                    {
                                        "metric_type": {
                                            "type": "PREDEFINED",
                                            "predefined_metric": "FRESHNESS",
                                        },
                                        "metric_name": "freshness",
                                    },
                                ],
                            }
                        ]
                    }
                ],
            }
            with open(bigeye_file_path, "w") as f:
                yaml.safe_dump(data, f)
            assert find_bigeye_checks(self.test_path) is False
            captured = capfd.readouterr()
            assert "ERROR: Missing Bigeye metrics: {'volume'}." in captured.out

    def test_find_bigeye_checks_missing_freshness_check(self, runner, capfd):
        with runner.isolated_filesystem():
            os.makedirs(self.test_path, exist_ok=True)
            bigeye_file_path = Path(self.test_path) / BIGEYE_PREDEFINED_FILE

            data = {
                "type": "BIGCONFIG_FILE",
                "tag_deployments": [
                    {
                        "column_selectors": [
                            {
                                "name": [{"name": f"{self.test_path}.*"}],
                                "metrics": [
                                    {
                                        "metric_type": {
                                            "type": "PREDEFINED",
                                            "predefined_metric": "VOLUME",
                                        },
                                        "metric_name": "volume",
                                    },
                                ],
                            }
                        ]
                    }
                ],
            }
            with open(bigeye_file_path, "w") as f:
                yaml.safe_dump(data, f)
            assert find_bigeye_checks(self.test_path) is False
            captured = capfd.readouterr()
            assert "ERROR: Missing Bigeye metrics: {'freshness'}." in captured.out

    def test_find_bigeye_checks_ok(self, runner):
        with runner.isolated_filesystem():
            bigeye_metrics = {
                "type": "BIGCONFIG_FILE",
                "tag_deployments": [
                    {
                        "column_selectors": {"name": "{query_path}.*"},
                        "metrics": [
                            {
                                "metric_type": {
                                    "type": "PREDEFINED",
                                    "predefined_metric": "FRESHNESS",
                                },
                                "metric_name": "freshness",
                            },
                            {
                                "metric_type": {
                                    "type": "PREDEFINED",
                                    "predefined_metric": "VOLUME",
                                },
                                "metric_name": "VOLUME [fail]",
                            },
                        ],
                    }
                ],
            }
            os.makedirs(self.test_path, exist_ok=True)
            bigeye_file_path = Path(self.test_path) / BIGEYE_PREDEFINED_FILE

            with open(bigeye_file_path, "w") as f:
                yaml.safe_dump(bigeye_metrics, f)
            result = find_bigeye_checks(str(self.test_path))
            assert result is True

    def check_test_level(
        self,
        runner,
        metadata,
        query=None,
        schema=None,
        with_unittests=None,
        with_bigeye_metrics=None,
        expected_result=None,
        expected_exception=None,
        capfd=None,
    ):
        with runner.isolated_filesystem():
            os.makedirs(self.test_path, exist_ok=True)
            metadata_path = Path(self.test_path) / "metadata.yaml"
            with open(metadata_path, "w") as f:
                f.write(yaml.safe_dump(metadata))

            if query:
                query_path = Path(self.test_path) / "query.sql"
                with open(query_path, "w") as f:
                    f.write(query)
            if schema:
                schema_path = Path(self.test_path) / "schema.yaml"
                with open(schema_path, "w") as f:
                    f.write(yaml.safe_dump(schema))

            if with_unittests:
                unittest_path = Path(self.test_path) / "tests"
                unittest_path.mkdir(exist_ok=True)
                (unittest_path / "test_query_v1.yaml").write_text("")

            if with_bigeye_metrics:
                bigeye_metrics = {
                    "type": "BIGCONFIG_FILE",
                    "tag_deployments": [
                        {
                            "column_selectors": {"name": "{query_path}.*"},
                            "metrics": [
                                {
                                    "metric_type": {
                                        "type": "PREDEFINED",
                                        "predefined_metric": "FRESHNESS",
                                    },
                                    "metric_name": "freshness",
                                },
                                {
                                    "metric_type": {
                                        "type": "PREDEFINED",
                                        "predefined_metric": "VOLUME",
                                    },
                                    "metric_name": "VOLUME [fail]",
                                },
                            ],
                        }
                    ],
                }

                bigeye_file_path = Path(self.test_path) / BIGEYE_PREDEFINED_FILE
                with open(bigeye_file_path, "w") as f:
                    yaml.safe_dump(bigeye_metrics, f)

            metadata_from_file = Metadata.from_file(metadata_path)
            result = validate_asset_level(self.test_path, metadata_from_file)
            assert result is expected_result

            if capfd:
                captured = capfd.readouterr()
                assert expected_exception in captured.out

    def test_level_is_not_set(self, runner):
        metadata = {
            "friendly_name": "test",
            "owners": ["test@example.org", "test2@example.org"],
        }

        self.check_test_level(runner=runner, metadata=metadata, expected_result=True)

    def test_level_is_not_string(self, runner, capfd):
        metadata = {"friendly_name": "test", "labels": {"level": ["gold", "silver"]}}

        with runner.isolated_filesystem():
            os.makedirs(self.test_path, exist_ok=True)
            metadata_path = Path(self.test_path) / "metadata.yaml"
            with open(metadata_path, "w") as f:
                f.write(yaml.safe_dump(metadata))

            with pytest.raises(ValueError) as e:
                _ = Metadata.from_file(metadata_path)
            expected_exc = "Invalid label format: ['gold', 'silver']"
            assert (str(e.value)) == expected_exc

    def test_level_multiple_values(self, runner, capfd):
        metadata = {"friendly_name": "test", "labels": {"level": "silver, gold"}}

        with runner.isolated_filesystem():
            os.makedirs(self.test_path, exist_ok=True)
            metadata_path = Path(self.test_path) / "metadata.yaml"
            with open(metadata_path, "w") as f:
                f.write(yaml.safe_dump(metadata))

            with pytest.raises(ValueError) as e:
                _ = Metadata.from_file(metadata_path)
            expected_exc = "Invalid label format: silver, gold"
            assert (str(e.value)) == expected_exc

    def test_level_unknown_value(self, runner, capfd):
        query = "SELECT column_1, column_2 FROM test_table group by column_1, column_2"
        schema = {
            "fields": [
                {
                    "mode": "NULLABLE",
                    "name": "column_1",
                    "type": "STRING",
                    "description": "Description 1",
                },
                {
                    "name": "column_2",
                    "type": "STRING",
                    "description": "Description 2",
                },
            ]
        }
        metadata = {"friendly_name": "test", "labels": {"level": "kpi"}}

        with runner.isolated_filesystem():
            os.makedirs(self.test_path, exist_ok=True)
            metadata_path = Path(self.test_path) / "metadata.yaml"
            with open(metadata_path, "w") as f:
                f.write(yaml.safe_dump(metadata))

            Metadata.from_file(metadata_path)
            expected_exception = "Invalid level in metadata: kpi. Must be one of "
            self.check_test_level(
                runner=runner,
                query=query,
                schema=schema,
                metadata=metadata,
                with_unittests=True,
                with_bigeye_metrics=True,
                expected_result=False,
                expected_exception=expected_exception,
                capfd=capfd,
            )

    def test_level_gold_comply_is_table(self, runner, capfd):
        metadata = {
            "friendly_name": "test",
            "description": "Table description.",
            "owners": ["test@example.org", "test2@example.org"],
            "scheduling": {"dag_name": "bqetl_default"},
            "labels": {"change_controlled": "true", "foo": "abc", "level": "gold"},
        }
        query = "SELECT column_1, column_2 FROM test_table group by column_1, column_2"
        schema = {
            "fields": [
                {
                    "mode": "NULLABLE",
                    "name": "column_1",
                    "type": "STRING",
                    "description": "Description 1",
                },
                {
                    "name": "column_2",
                    "type": "STRING",
                    "description": "Description 2",
                },
            ]
        }

        expected_exception = "Metadata level gold achieved!"
        self.check_test_level(
            runner=runner,
            metadata=metadata,
            query=query,
            schema=schema,
            with_unittests=True,
            with_bigeye_metrics=True,
            expected_result=True,
            expected_exception=expected_exception,
            capfd=capfd,
        )

    def test_level_gold_comply_is_view(self, runner, capfd):
        metadata = {
            "friendly_name": "test",
            "description": "Table description.",
            "owners": ["test@example.org", "test2@example.org"],
            "labels": {"change_controlled": "true", "foo": "abc", "level": "gold"},
        }
        schema = {
            "fields": [
                {
                    "mode": "NULLABLE",
                    "name": "column_1",
                    "type": "STRING",
                    "description": "Description 1",
                },
                {
                    "name": "column_2",
                    "type": "STRING",
                    "description": "Description 2",
                },
            ]
        }

        expected_exception = "Metadata level gold achieved!"
        self.check_test_level(
            runner=runner,
            metadata=metadata,
            schema=schema,
            with_unittests=True,
            with_bigeye_metrics=True,
            expected_result=True,
            expected_exception=expected_exception,
            capfd=capfd,
        )

    def test_level_gold_not_comply_missing_bigeye_metrics(self, runner, capfd):
        metadata = {
            "friendly_name": "test",
            "description": "Table description.",
            "owners": ["test@example.org", "test2@example.org"],
            "scheduling": {"dag_name": "bqetl_default"},
            "labels": {"change_controlled": "true", "foo": "abc", "level": "gold"},
        }
        query = "SELECT column_1, column_2 FROM test_table group by column_1, column_2"
        schema = {
            "fields": [
                {
                    "mode": "NULLABLE",
                    "name": "column_1",
                    "type": "STRING",
                    "description": "Description 1",
                },
                {
                    "name": "column_2",
                    "type": "STRING",
                    "description": "Description 2",
                },
            ]
        }

        expected_exception = "ERROR. Metadata Level 'gold' not achieved. Missing: bigeye_predefined_metrics"
        self.check_test_level(
            runner=runner,
            metadata=metadata,
            query=query,
            schema=schema,
            with_unittests=True,
            expected_result=False,
            expected_exception=expected_exception,
            capfd=capfd,
        )

    def test_level_gold_not_comply_missing_column_descriptions(self, runner, capfd):
        metadata = {
            "friendly_name": "test",
            "description": "Table description.",
            "owners": ["test@example.org", "test2@example.org"],
            "scheduling": {"dag_name": "bqetl_default"},
            "labels": {"change_controlled": "true", "foo": "abc", "level": "gold"},
        }
        query = "SELECT column_1, column_2 FROM test_table group by column_1, column_2"
        schema = {
            "fields": [
                {
                    "mode": "NULLABLE",
                    "name": "column_1",
                    "type": "STRING",
                    "description": "Description 1",
                },
                {
                    "name": "column_2",
                    "type": "STRING",
                },
            ]
        }

        expected_exception = "ERROR. Metadata Level 'gold' not achieved. Missing: column_descriptions_all"
        self.check_test_level(
            runner=runner,
            metadata=metadata,
            query=query,
            schema=schema,
            with_unittests=True,
            with_bigeye_metrics=True,
            expected_result=False,
            expected_exception=expected_exception,
            capfd=capfd,
        )

    def test_level_silver_not_comply_missing_column_descriptions(self, runner, capfd):
        metadata = {
            "friendly_name": "test",
            "description": "Table description.",
            "owners": ["test@example.org", "test2@example.org"],
            "scheduling": {"dag_name": "bqetl_default"},
            "labels": {"change_controlled": "true", "foo": "abc", "level": "silver"},
        }
        query = "SELECT column_1, column_2 FROM test_table group by column_1, column_2"
        schema = {
            "fields": [
                {
                    "mode": "NULLABLE",
                    "name": "column_1",
                    "type": "STRING",
                    "description": "Description 1",
                },
                {
                    "name": "column_2",
                    "type": "STRING",
                },
            ]
        }

        expected_exception = "ERROR. Metadata Level 'silver' not achieved. Missing: column_descriptions_70_percent"

        self.check_test_level(
            runner=runner,
            metadata=metadata,
            query=query,
            schema=schema,
            with_unittests=True,
            with_bigeye_metrics=True,
            expected_result=False,
            expected_exception=expected_exception,
            capfd=capfd,
        )

    def test_level_gold_not_comply_missing_unittests(self, runner, capfd):
        metadata = {
            "friendly_name": "test",
            "description": "Table description.",
            "owners": ["test@example.org", "test2@example.org"],
            "scheduling": {"dag_name": "bqetl_default"},
            "labels": {"change_controlled": "true", "foo": "abc", "level": "gold"},
        }
        query = "SELECT column_1, column_2 FROM test_table group by column_1, column_2"
        schema = {
            "fields": [
                {
                    "mode": "NULLABLE",
                    "name": "column_1",
                    "type": "STRING",
                    "description": "Description 1",
                },
                {
                    "name": "column_2",
                    "type": "STRING",
                    "description": "Description 2",
                },
            ]
        }

        expected_exception = (
            "ERROR. Metadata Level 'gold' not achieved. Missing: unittests"
        )
        self.check_test_level(
            runner=runner,
            metadata=metadata,
            query=query,
            schema=schema,
            with_unittests=False,
            with_bigeye_metrics=True,
            expected_result=False,
            expected_exception=expected_exception,
            capfd=capfd,
        )

    def write_generated_tree(self, with_tests_dir=True, with_test_case=True):
        """Create the absolute layout CI builds under /tmp/workspace/private-generated-sql:
        <root>/sql/<project>/<dataset>/<table> and, optionally, a `tests` folder in it,
        with or without the test_query_v1.yaml file that counts as a unit test.
        """
        root = Path.cwd() / "private-generated-sql"
        table_dir = (
            root / "sql" / "moz-fx-data-shared-prod" / "telemetry_derived" / "query_v1"
        )
        os.makedirs(table_dir, exist_ok=True)

        files = {
            "metadata.yaml": {
                "friendly_name": "test",
                "description": "Table description.",
                "owners": ["test@example.org"],
                "scheduling": {"dag_name": "bqetl_default"},
                "labels": {"change_controlled": "true", "level": "gold"},
            },
            "schema.yaml": {
                "fields": [
                    {"name": "column_1", "type": "STRING", "description": "Desc 1"}
                ]
            },
            BIGEYE_PREDEFINED_FILE: {
                "type": "BIGCONFIG_FILE",
                "tag_deployments": [
                    {
                        "column_selectors": {"name": "{query_path}.*"},
                        "metrics": [
                            {
                                "metric_type": {
                                    "type": "PREDEFINED",
                                    "predefined_metric": metric,
                                },
                                "metric_name": metric,
                            }
                            for metric in ("FRESHNESS", "VOLUME")
                        ],
                    }
                ],
            },
        }
        for name, content in files.items():
            (table_dir / name).write_text(yaml.safe_dump(content))
        (table_dir / "query.sql").write_text("SELECT column_1 FROM test_table")

        if with_tests_dir:
            tests_dir = table_dir / "tests"
            tests_dir.mkdir()
            if with_test_case:
                (tests_dir / "test_query_v1.yaml").write_text("")

        return table_dir

    def test_level_gold_absolute_sql_dir_finds_tests(self, runner, capfd):
        """Absolute query_dir with a test in its tests folder."""
        with runner.isolated_filesystem():
            table_dir = self.write_generated_tree(with_tests_dir=True)

            metadata_from_file = Metadata.from_file(table_dir / "metadata.yaml")
            result = validate_asset_level(str(table_dir), metadata_from_file)

            assert result is True
            assert "Metadata level gold achieved!" in capfd.readouterr().out

    def test_level_gold_absolute_sql_dir_without_tests(self, runner, capfd):
        """Same absolute layout without a tests folder: unittests are reported as
        missing.
        """
        with runner.isolated_filesystem():
            table_dir = self.write_generated_tree(with_tests_dir=False)

            metadata_from_file = Metadata.from_file(table_dir / "metadata.yaml")
            result = validate_asset_level(str(table_dir), metadata_from_file)

            assert result is False
            assert "Missing: unittests" in capfd.readouterr().out

    def test_level_gold_absolute_sql_dir_tests_dir_without_test_case(
        self, runner, capfd
    ):
        """The tests folder exists but holds no test_*.yaml file: unittests are
        reported as missing.
        """
        with runner.isolated_filesystem():
            table_dir = self.write_generated_tree(
                with_tests_dir=True, with_test_case=False
            )

            metadata_from_file = Metadata.from_file(table_dir / "metadata.yaml")
            result = validate_asset_level(str(table_dir), metadata_from_file)

            assert result is False
            assert "Missing: unittests" in capfd.readouterr().out

    def test_level_gold_not_comply_missing_description(self, runner, capfd):
        metadata = {
            "friendly_name": "test",
            "owners": ["test@example.org", "test2@example.org"],
            "labels": {"change_controlled": "true", "foo": "abc", "level": "gold"},
            "scheduling": {"dag_name": "bqetl_default"},
        }
        query = "SELECT column_1, column_2 FROM test_table group by column_1, column_2"
        schema = {
            "fields": [
                {
                    "mode": "NULLABLE",
                    "name": "column_1",
                    "type": "STRING",
                    "description": "Description 1",
                },
                {
                    "name": "column_2",
                    "type": "STRING",
                    "description": "Description 2",
                },
            ]
        }

        expected_exception = (
            "ERROR. Metadata Level 'gold' not achieved. Missing: description"
        )
        self.check_test_level(
            runner=runner,
            metadata=metadata,
            query=query,
            schema=schema,
            with_unittests=True,
            with_bigeye_metrics=True,
            expected_result=False,
            expected_exception=expected_exception,
            capfd=capfd,
        )

    def test_level_gold_not_comply_missing_scheduler(self, runner, capfd):
        metadata = {
            "friendly_name": "test",
            "description": "Table description.",
            "owners": ["test@example.org", "test2@example.org"],
            "labels": {"change_controlled": "true", "foo": "abc", "level": "gold"},
        }
        query = "SELECT column_1, column_2 FROM test_table group by column_1, column_2"
        schema = {
            "fields": [
                {
                    "mode": "NULLABLE",
                    "name": "column_1",
                    "type": "STRING",
                    "description": "Description 1",
                },
                {
                    "name": "column_2",
                    "type": "STRING",
                    "description": "Description 2",
                },
            ]
        }

        expected_exception = (
            "ERROR. Metadata Level 'gold' not achieved. Missing: scheduler"
        )
        self.check_test_level(
            runner=runner,
            metadata=metadata,
            query=query,
            schema=schema,
            with_unittests=True,
            with_bigeye_metrics=True,
            expected_result=False,
            expected_exception=expected_exception,
            capfd=capfd,
        )

    def test_level_silver_comply_nested_fields(self, runner, capfd):
        metadata = {
            "friendly_name": "test",
            "description": "Table description.",
            "owners": ["test@example.org", "test2@example.org"],
            "scheduling": {"dag_name": "bqetl_default"},
            "labels": {"level": "silver"},
        }
        query = "SELECT column_1, column_2 FROM test_table group by column_1, column_2"
        schema = {
            "fields": [
                {
                    "name": "column_1",
                    "type": "RECORD",
                    "mode": "REPEATED",
                    "fields": [
                        {
                            "name": "column 1a",
                            "type": "STRING",
                            "description": "Description 1",
                        },
                        {
                            "name": "column 1b",
                            "type": "STRING",
                            "description": "Description 1",
                        },
                    ],
                },
                {
                    "name": "column_2",
                    "type": "STRING",
                    "description": "Description 2",
                },
            ]
        }

        expected_exception = "Metadata level silver achieved!"
        self.check_test_level(
            runner=runner,
            metadata=metadata,
            query=query,
            schema=schema,
            with_unittests=True,
            with_bigeye_metrics=True,
            expected_result=True,
            expected_exception=expected_exception,
            capfd=capfd,
        )

    def test_level_silver_not_comply_missing_all(self, runner, capfd):
        metadata = {"friendly_name": "test", "labels": {"level": "silver"}}
        query = "SELECT column_1, column_2 FROM test_table group by column_1, column_2"
        schema = {
            "fields": [
                {
                    "name": "column_1",
                    "type": "RECORD",
                    "mode": "REPEATED",
                    "fields": [
                        {
                            "name": "column 1a",
                            "type": "STRING",
                            "description": "Description 1",
                        },
                        {
                            "name": "column 1b",
                            "type": "STRING",
                        },
                    ],
                },
                {
                    "name": "column_2",
                    "type": "STRING",
                    "description": "Description 2",
                },
            ]
        }

        expected_exception = (
            "ERROR. Metadata Level 'silver' not achieved. "
            "Missing: description, unittests, scheduler, "
            "bigeye_predefined_metrics, column_descriptions_70_percent"
        )
        self.check_test_level(
            runner=runner,
            metadata=metadata,
            query=query,
            schema=schema,
            expected_result=False,
            expected_exception=expected_exception,
            capfd=capfd,
        )

    def test_level_bronze_fail_missing_schema(self, runner, capfd):
        metadata = {
            "friendly_name": "test",
            "description": "Table description.",
            "labels": {"level": "bronze"},
        }
        query = "SELECT column_1, column_2 FROM test_table group by column_1, column_2"

        expected_exception = "missing the required schema.yaml"
        self.check_test_level(
            runner=runner,
            metadata=metadata,
            query=query,
            expected_result=False,
            expected_exception=expected_exception,
            capfd=capfd,
        )

    def test_level_bronze_comply(self, runner, capfd):
        metadata = {
            "friendly_name": "test",
            "description": "Table description.",
            "labels": {"level": "bronze"},
        }
        query = "SELECT column_1, column_2 FROM test_table group by column_1, column_2"
        schema = {
            "fields": [
                {
                    "name": "column_1",
                    "type": "STRING",
                },
                {
                    "name": "column_2",
                    "type": "STRING",
                },
            ]
        }

        expected_exception = "Metadata level bronze achieved!"
        self.check_test_level(
            runner=runner,
            metadata=metadata,
            query=query,
            schema=schema,
            expected_result=True,
            expected_exception=expected_exception,
            capfd=capfd,
        )

    def test_metadata_update_with_no_deprecation(self, runner):
        with tempfile.TemporaryDirectory() as tmpdirname:
            shutil.copytree(str(TEST_DIR), str(tmpdirname), dirs_exist_ok=True)
            name = [
                str(tmpdirname)
                + "/data/test_sql/moz-fx-data-shared-prod/telemetry_derived/clients_daily_v6/"
            ]
            runner.invoke(
                update, name, "--sql_dir=" + str(tmpdirname) + "/data/test_sql"
            )
            with open(
                tmpdirname
                + "/data/test_sql/moz-fx-data-shared-prod/telemetry_derived/clients_daily_v6/metadata.yaml",
                "r",
            ) as stream:
                metadata = yaml.safe_load(stream)
        assert metadata["workgroup_access"][0]["role"] == "roles/bigquery.dataViewer"
        assert metadata["workgroup_access"][0]["members"] == [
            "workgroup:mozilla-confidential/data-viewers",
            "workgroup:test/test",
        ]
        assert "deprecated" not in metadata

    def test_metadata_update_with_deprecation(self, runner):
        with tempfile.TemporaryDirectory() as tmpdirname:
            shutil.copytree(str(TEST_DIR), str(tmpdirname), dirs_exist_ok=True)
            name = [
                str(tmpdirname)
                + "/data/test_sql/moz-fx-data-shared-prod/telemetry_derived/clients_daily_scalar_aggregates_v1/"
            ]
            runner.invoke(
                update, name, "--sql_dir=" + str(tmpdirname) + "/data/test_sql"
            )
            with open(
                tmpdirname
                + "/data/test_sql/moz-fx-data-shared-prod/telemetry_derived/clients_daily_scalar_aggregates_v1/metadata.yaml",
                "r",
            ) as stream:
                metadata = yaml.safe_load(stream)

            with open(
                tmpdirname
                + "/data/test_sql/moz-fx-data-shared-prod/telemetry_derived/dataset_metadata.yaml",
                "r",
            ) as stream:
                dataset_metadata = yaml.safe_load(stream)

        assert metadata["workgroup_access"] == [
            {
                "members": ["workgroup:mozilla-foo"],
                "role": "roles/bigquery.dataEditor",
            }
        ]
        assert metadata["deprecated"]
        assert dataset_metadata["workgroup_access"] == [
            {
                "members": ["workgroup:mozilla-test"],
                "role": "roles/bigquery.dataEditor",
            },
            {
                "members": ["workgroup:mozilla-confidential/data-viewers"],
                "role": "roles/bigquery.metadataViewer",
            },
        ]
        assert dataset_metadata["default_table_workgroup_access"] == [
            {
                "members": ["workgroup:mozilla-confidential/data-viewers"],
                "role": "roles/bigquery.dataViewer",
            }
        ]

    @patch("google.cloud.bigquery.Client")
    @patch("google.cloud.bigquery.Table")
    def test_metadata_publish(self, mock_bigquery_table, mock_bigquery_client, runner):
        mock_bigquery_client().get_table.return_value = mock_bigquery_table()
        from distutils import log

        log.set_verbosity(log.WARN)
        log.set_threshold(log.WARN)

        with tempfile.TemporaryDirectory() as tmpdirname:
            shutil.copytree(str(TEST_DIR), str(tmpdirname), dirs_exist_ok=True)
            name = (
                str(tmpdirname)
                + "/data/test_sql/moz-fx-data-shared-prod/telemetry_derived/clients_daily_scalar_aggregates_v1/"
            )

            runner.invoke(
                publish,
                [
                    name,
                    "--parallelism=0",
                    "--sql_dir=" + str(tmpdirname) + "/data/test_sql",
                ],
                catch_exceptions=False,
            )

        assert mock_bigquery_client().update_table.call_count == 1
        assert (
            mock_bigquery_client().update_table.call_args[0][0].friendly_name
            == "Test metadata.yaml"
        )
        assert (
            mock_bigquery_client().update_table.call_args[0][0].description
            == "Clustering fields: `column1`"
        )
        assert mock_bigquery_client().update_table.call_args[0][0].labels == {
            "deletion_date": "2024-03-02",
            "deprecated": "true",
            "owner1": "test",
            "monitoring": "true",
        }
        assert (
            mock_bigquery_client()
            .get_table(
                "moz-fx-data-shared-prod.telemetry_derived.clients_daily_scalar_aggregates_v1"
            )
            .friendly_name
            == "Test metadata.yaml"
        )
        assert mock_bigquery_table().friendly_name == "Test metadata.yaml"
        assert mock_bigquery_table().description == "Clustering fields: `column1`"
        assert mock_bigquery_table().labels == {
            "deletion_date": "2024-03-02",
            "deprecated": "true",
            "owner1": "test",
            "monitoring": "true",
        }

    @patch("google.cloud.bigquery.Client")
    @patch("google.cloud.bigquery.Table")
    def test_metadata_publish_with_no_metadata_file(
        self, mock_bigquery_table, mock_bigquery_client, runner
    ):
        mock_bigquery_client().get_table.return_value = mock_bigquery_table()

        with tempfile.TemporaryDirectory() as tmpdirname:
            shutil.copytree(str(TEST_DIR), str(tmpdirname), dirs_exist_ok=True)
            name = [
                str(tmpdirname)
                + "/data/test_sql/moz-fx-data-shared-prod/telemetry_derived/clients_daily_scalar_aggregates_v2/"
            ]
            runner.invoke(
                publish, name, "--sql_dir=" + str(tmpdirname) + "/data/test_sql"
            )

        assert mock_bigquery_client().update_table.call_count == 0

    @patch("bigquery_etl.cli.metadata._publish_metadata")
    def test_metadata_publish_skip_ingestion_true(self, mock_publish, runner):
        with tempfile.TemporaryDirectory() as tmpdirname:
            shutil.copytree(
                str(TEST_DIR / "data" / "test_sql"), f"{tmpdirname}", dirs_exist_ok=True
            )

            def invoke_command(project_id, table_id):
                runner.invoke(
                    publish,
                    [
                        table_id,
                        f"--sql-dir={str(tmpdirname)}",
                        "--skip-stable-datasets=true",
                        "--parallelism=1",
                        f"--project-id={project_id}",
                    ],
                    catch_exceptions=False,
                )

            invoke_command("moz-fx-data-shared-prod", "test_derived.test_v1")
            invoke_command("moz-fx-data-shared-prod", "test_stable.test_v1")
            invoke_command("glam-fenix-dev", "test_stable.test_v1")

        assert mock_publish.call_count == 2
        mock_publish.assert_any_call(
            "moz-fx-data-shared-prod",
            credentials=None,
            metadata_file=Path(tmpdirname)
            / "moz-fx-data-shared-prod"
            / "test_derived"
            / "test_v1"
            / "metadata.yaml",
            add_managed_label=False,
        )
        mock_publish.assert_any_call(
            "glam-fenix-dev",
            credentials=None,
            metadata_file=Path(tmpdirname)
            / "glam-fenix-dev"
            / "test_stable"
            / "test_v1"
            / "metadata.yaml",
            add_managed_label=False,
        )

    @patch("bigquery_etl.cli.metadata._publish_metadata")
    def test_metadata_publish_skip_ingestion_false(self, mock_publish, runner):
        with tempfile.TemporaryDirectory() as tmpdirname:
            shutil.copytree(
                str(TEST_DIR / "data" / "test_sql"), f"{tmpdirname}", dirs_exist_ok=True
            )

            def invoke_command(project_id, table_id):
                runner.invoke(
                    publish,
                    [
                        table_id,
                        f"--sql-dir={str(tmpdirname)}",
                        "--skip-stable-datasets=false",
                        "--parallelism=1",
                        f"--project-id={project_id}",
                    ],
                    catch_exceptions=False,
                )

            invoke_command("moz-fx-data-shared-prod", "test_derived.test_v1")
            invoke_command("moz-fx-data-shared-prod", "test_stable.test_v1")
            invoke_command("glam-fenix-dev", "test_stable.test_v1")

        assert mock_publish.call_count == 3
        mock_publish.assert_any_call(
            "moz-fx-data-shared-prod",
            credentials=None,
            metadata_file=Path(tmpdirname)
            / "moz-fx-data-shared-prod"
            / "test_stable"
            / "test_v1"
            / "metadata.yaml",
            add_managed_label=False,
        )

    @patch("bigquery_etl.cli.metadata.get_credentials", return_value="creds")
    @patch("bigquery_etl.cli.metadata.Pool")
    @patch("bigquery_etl.cli.metadata._publish_metadata")
    def test_metadata_publish_add_managed_label_parallel(
        self, mock_publish, mock_pool, _creds, runner
    ):
        # Run the pool's work in-process so the mocked _publish_metadata records calls.
        mock_pool.return_value.__enter__.return_value.map.side_effect = (
            lambda func, items: [func(item) for item in items]
        )

        with tempfile.TemporaryDirectory() as tmpdirname:
            shutil.copytree(
                str(TEST_DIR / "data" / "test_sql"), tmpdirname, dirs_exist_ok=True
            )
            runner.invoke(
                publish,
                [
                    "test_derived.test_v1",
                    f"--sql-dir={tmpdirname}",
                    "--project-id=moz-fx-data-shared-prod",
                    "--parallelism=2",
                    "--add-managed-label",
                ],
                catch_exceptions=False,
            )

        mock_pool.assert_called_once_with(2)
        mock_publish.assert_called_once_with(
            "moz-fx-data-shared-prod",
            "creds",
            Path(tmpdirname)
            / "moz-fx-data-shared-prod"
            / "test_derived"
            / "test_v1"
            / "metadata.yaml",
            add_managed_label=True,
        )

    def test_metadata_deprecate_default_deletion_date(self, runner):
        with tempfile.TemporaryDirectory() as tmpdirname:
            shutil.copytree(str(TEST_DIR), str(tmpdirname), dirs_exist_ok=True)

            qualified_table_name = (
                "moz-fx-data-shared-prod.telemetry_derived.clients_daily_v6"
            )
            result = runner.invoke(
                deprecate,
                [
                    qualified_table_name,
                    "--sql_dir=" + str(tmpdirname) + "/data/test_sql",
                ],
            )
            with open(
                tmpdirname
                + "/data/test_sql/moz-fx-data-shared-prod/telemetry_derived/clients_daily_v6/metadata.yaml",
                "r",
            ) as stream:
                metadata = yaml.safe_load(stream)

        default_deletion_date = (datetime.today() + relativedelta(months=+3)).date()

        assert result.exit_code == 0
        assert metadata["deprecated"]
        assert metadata["deletion_date"] == default_deletion_date

    def test_metadata_deprecate_set_deletion_date(self, runner):
        with tempfile.TemporaryDirectory() as tmpdirname:
            shutil.copytree(str(TEST_DIR), str(tmpdirname), dirs_exist_ok=True)

            qualified_table_name = (
                "moz-fx-data-shared-prod.telemetry_derived.clients_daily_v6"
            )
            result = runner.invoke(
                deprecate,
                [
                    qualified_table_name,
                    "--deletion_date=2024-03-02",
                    "--sql_dir=" + str(tmpdirname) + "/data/test_sql",
                ],
            )
            with open(
                tmpdirname
                + "/data/test_sql/moz-fx-data-shared-prod/telemetry_derived/clients_daily_v6/metadata.yaml",
                "r",
            ) as stream:
                metadata = yaml.safe_load(stream)

        assert result.exit_code == 0
        assert metadata["deprecated"]
        assert metadata["deletion_date"] == datetime(2024, 3, 2).date()

    def test_metadata_deprecate_set_invalid_deletion_date_should_fail(self, runner):
        with tempfile.TemporaryDirectory() as tmpdirname:
            shutil.copytree(str(TEST_DIR), str(tmpdirname), dirs_exist_ok=True)

            qualified_table_name = (
                "moz-fx-data-shared-prod.telemetry_derived.clients_daily_v6"
            )
            result = runner.invoke(
                deprecate,
                [
                    qualified_table_name,
                    "--deletion_date=2024-02",
                    "--sql_dir=" + str(tmpdirname) + "/data/test_sql",
                ],
            )
            with open(
                tmpdirname
                + "/data/test_sql/moz-fx-data-shared-prod/telemetry_derived/clients_daily_v6/metadata.yaml",
                "r",
            ) as stream:
                metadata = yaml.safe_load(stream)

        assert result.exit_code == 2
        assert "deprecated" not in metadata
        assert "deletion_date" not in metadata
        assert "Invalid value for '--deletion_date'" in result.output

    def test_metadata_deprecate_no_metadata(self, runner):
        with tempfile.TemporaryDirectory() as tmpdirname:
            shutil.copytree(str(TEST_DIR), str(tmpdirname), dirs_exist_ok=True)

            qualified_table_name = "moz-fx-data-shared-prod.telemetry_derived.clients_daily_scalar_aggregates_v2"
            result = runner.invoke(
                deprecate,
                [
                    qualified_table_name,
                    "--deletion_date=2024-03-02",
                    "--sql_dir=" + str(tmpdirname) + "/data/test_sql",
                ],
            )

            assert result.exit_code == 1
            assert (
                f"No metadata file(s) were found for: {qualified_table_name}"
                in result.output
            )

    @patch("google.cloud.bigquery.Client")
    @patch("google.cloud.bigquery.Table")
    def test_validate_shredder_mitigation_schema_columns(
        self, mock_bigquery_table, mock_bigquery_client, runner, capfd
    ):
        """Test that validation fails when query contains id-level columns or descriptions are missing."""
        metadata = {
            "friendly_name": "Test",
            "labels": {"shredder_mitigation": "true"},
        }
        schema_1 = {
            "fields": [
                {
                    "mode": "REQUIRED",
                    "name": "profile_id",
                    "type": "STRING",
                    "description": "description 1",
                },
                {
                    "mode": "REQUIRED",
                    "name": "column_3",
                    "type": "STRING",
                    "description": "description 3",
                },
            ]
        }
        schema_2 = {
            "fields": [
                {
                    "mode": "NULLABLE",
                    "name": "column_1",
                    "type": "STRING",
                },
                {
                    "name": "column_2",
                    "type": "STRING",
                    "description": "description 3",
                },
            ]
        }

        mock_bigquery_client().get_table.return_value = mock_bigquery_table()

        with runner.isolated_filesystem():
            query_path = Path(self.test_path) / "query.sql"
            metadata_path = Path(self.test_path) / "metadata.yaml"
            schema_path = Path(self.test_path) / "schema.yaml"
            os.makedirs(self.test_path, exist_ok=True)

            with open(query_path, "w") as f:
                f.write("SELECT column_1 FROM test_table group by column_1")
            with open(metadata_path, "w") as f:
                f.write(yaml.safe_dump(metadata))
            with open(schema_path, "w") as f:
                f.write(yaml.safe_dump(schema_1))
            metadata_from_file = Metadata.from_file(metadata_path)

            result = validate_shredder_mitigation(self.test_path, metadata_from_file)
            captured = capfd.readouterr()
            assert result is False
            assert (
                "Shredder mitigation validation failed, profile_id is an id-level column "
                "that is not allowed for this type of backfill."
            ) in captured.out

            with open(schema_path, "w") as f:
                f.write(yaml.safe_dump(schema_2))
            result = validate_shredder_mitigation(self.test_path, metadata_from_file)
            captured = capfd.readouterr()
            assert result is False
            assert (
                "Shredder mitigation validation failed, column_1 does not have a description"
                " in the schema."
            ) in captured.out

    @patch("google.cloud.bigquery.Client")
    @patch("google.cloud.bigquery.Table")
    def test_validate_shredder_mitigation_group_by(
        self, mock_bigquery_table, mock_bigquery_client, runner, capfd
    ):
        """Test that validation fails and prints a notification when group by contains numbers."""
        metadata = {
            "friendly_name": "Test",
            "labels": {"shredder_mitigation": "true"},
        }

        schema = {
            "fields": [
                {
                    "mode": "REQUIRED",
                    "name": "column_1",
                    "type": "STRING",
                },
                {
                    "mode": "REQUIRED",
                    "name": "column_2",
                    "type": "STRING",
                    "description": "description 2",
                },
            ]
        }

        mock_bigquery_client().get_table.return_value = mock_bigquery_table()

        with runner.isolated_filesystem():
            query_path = Path(self.test_path) / "query.sql"
            metadata_path = Path(self.test_path) / "metadata.yaml"
            schema_path = Path(self.test_path) / "schema.yaml"
            os.makedirs(self.test_path, exist_ok=True)

            with open(query_path, "w") as f:
                f.write("SELECT column_1 FROM test_table GROUP BY ALL")
            with open(metadata_path, "w") as f:
                f.write(yaml.safe_dump(metadata))
            with open(schema_path, "w") as f:
                f.write(yaml.safe_dump(schema))

            metadata_from_file = Metadata.from_file(metadata_path)
            result = validate_shredder_mitigation(self.test_path, metadata_from_file)
            captured = capfd.readouterr()
            assert result is False
            assert (
                "Shredder mitigation validation failed, GROUP BY must use an explicit list of"
                " columns. Avoid expressions like `GROUP BY ALL` or `GROUP BY 1, 2, 3`."
            ) in captured.out

            with open(query_path, "w") as f:
                f.write("SELECT column_1 FROM test_table GROUP BY column_1, 2")
            result = validate_shredder_mitigation(self.test_path, metadata_from_file)
            captured = capfd.readouterr()
            assert result is False
            assert (
                "Shredder mitigation validation failed, GROUP BY must use an explicit list "
                "of columns. Avoid expressions like `GROUP BY ALL` or `GROUP BY 1, 2, 3`."
            ) in captured.out

    @patch("google.cloud.bigquery.Client")
    @patch("google.cloud.bigquery.Table")
    def test_validate_shredder_mitigation_table_empty_or_not_exists(
        self, mock_bigquery_table, mock_bigquery_client, runner, capfd
    ):
        """Test that validation fails when the table doesn't exist."""
        metadata = {
            "friendly_name": "Test",
            "labels": {"shredder_mitigation": "true"},
        }
        schema = {
            "fields": [
                {
                    "mode": "REQUIRED",
                    "name": "column_1",
                    "type": "STRING",
                    "description": "column 1.",
                },
            ]
        }

        mock_instance = mock_bigquery_client.return_value
        mock_instance.query.return_value.result.return_value = False

        expected_exc = (
            "The shredder-mitigation label can only be applied to existing and non-empty tables.\n"
            "Ensure that the table"
        )

        with runner.isolated_filesystem():
            query_path = Path(self.test_path) / "query.sql"
            metadata_path = Path(self.test_path) / "metadata.yaml"
            schema_path = Path(self.test_path) / "schema.yaml"
            os.makedirs(self.test_path, exist_ok=True)

            with open(query_path, "w") as f:
                f.write("SELECT column_1 FROM test_table GROUP BY column_1")
            with open(metadata_path, "w") as f:
                f.write(yaml.safe_dump(metadata))
            with open(schema_path, "w") as f:
                f.write(yaml.safe_dump(schema))

            metadata_from_file = Metadata.from_file(metadata_path)
            result = validate_shredder_mitigation(self.test_path, metadata_from_file)
            captured = capfd.readouterr()
            assert result is False
            assert expected_exc in captured.out

            mock_instance_true = mock_bigquery_client.return_value
            mock_instance_true.query.return_value.result.return_value = True

            result = validate_shredder_mitigation(self.test_path, metadata_from_file)
            captured = capfd.readouterr()
            assert result is True
            assert captured.out == ""

            mock_instance_true = mock_bigquery_client.return_value
            mock_instance_true.query.return_value.result.return_value = None

            result = validate_shredder_mitigation(self.test_path, metadata_from_file)
            captured = capfd.readouterr()
            assert result is False
            assert expected_exc in captured.out

    @patch("google.cloud.bigquery.Client")
    def test_capture_validate_exception(self, mock_bigquery_client, runner, capfd):
        mock_instance = mock_bigquery_client.return_value
        mock_instance.query.side_effect = Exception("Test")

        metadata = {
            "friendly_name": "Test",
            "labels": {"shredder_mitigation": "true"},
        }
        schema = {
            "fields": [
                {
                    "mode": "REQUIRED",
                    "name": "column_1",
                    "type": "STRING",
                    "description": "column 1.",
                },
            ]
        }

        expected_exc = (
            "Please check that the name is correct and if the table is in "
            "a private repository, ensure that it exists and has data before"
            " running a backfill with shredder mitigation."
        )

        with runner.isolated_filesystem():
            query_path = Path(self.test_path) / "query.sql"
            metadata_path = Path(self.test_path) / "metadata.yaml"
            schema_path = Path(self.test_path) / "schema.yaml"
            os.makedirs(self.test_path, exist_ok=True)

            with open(query_path, "w") as f:
                f.write("SELECT column_1 FROM test_table GROUP BY column_1")
            with open(metadata_path, "w") as f:
                f.write(yaml.safe_dump(metadata))
            with open(schema_path, "w") as f:
                f.write(yaml.safe_dump(schema))

            metadata_from_file = Metadata.from_file(metadata_path)

            result = validate_shredder_mitigation(self.test_path, metadata_from_file)
            captured = capfd.readouterr()
            assert result is True
            assert expected_exc in captured.out

    def _write_table(
        self, root, metadata, project="moz-fx-data-shared-prod", dataset="test_derived"
    ):
        table_dir = Path(root) / project / dataset / "test_v1"
        table_dir.mkdir(parents=True)
        (table_dir / "metadata.yaml").write_text(yaml.safe_dump(metadata))
        (table_dir / "query.sql").write_text("SELECT 1")

    def test_validate_command_valid(self, runner):
        with runner.isolated_filesystem():
            self._write_table("sql", {"friendly_name": "Test", "labels": {}})
            result = runner.invoke(
                validate_command, ["test_derived.test_v1", "--sql_dir=sql"]
            )
            assert result.exit_code == 0, result.output
            assert "Validated metadata for 1 tables" in result.output

    @property
    def _invalid_metadata(self):
        return {
            "friendly_name": "Test",
            "labels": {"public_json": True},
            "owners": ["test@example.org"],
        }

    def test_validate_command_all_projects(self, runner):
        with runner.isolated_filesystem():
            self._write_table("sql", {"friendly_name": "Test"})
            self._write_table(
                "sql",
                self._invalid_metadata,
                project="moz-fx-data-other",
            )
            assert runner.invoke(validate_command, ["--sql_dir=sql"]).exit_code == 1
            result = runner.invoke(
                validate_command,
                ["--sql_dir=sql", "--project-id=moz-fx-data-shared-prod"],
            )
            assert result.exit_code == 0, result.output

    def test_validate_command_honors_skip(self, runner):
        skip = ["sql/moz-fx-data-shared-prod/test_derived/test_v1/metadata.yaml"]
        real_get = ConfigLoader.get
        with (
            runner.isolated_filesystem(),
            patch.object(
                ConfigLoader,
                "get",
                side_effect=lambda *a, **kw: (
                    skip
                    if a == ("metadata", "validation", "skip")
                    else real_get(*a, **kw)
                ),
            ),
        ):
            self._write_table("sql", self._invalid_metadata)
            result = runner.invoke(validate_command, ["--sql_dir=sql"])
            assert result.exit_code == 0, result.output

    def test_validate_command_dataset_only_directory(self, runner):
        with runner.isolated_filesystem():
            dataset_dir = Path("sql/moz-fx-data-shared-prod/bad_live")
            dataset_dir.mkdir(parents=True)
            (dataset_dir / "dataset_metadata.yaml").write_text(
                yaml.safe_dump(
                    {
                        "friendly_name": "Bad",
                        "description": "Bad dataset",
                        "dataset_base_acl": "derived",
                        "user_facing": False,
                    }
                )
            )
            assert runner.invoke(validate_command, ["--sql_dir=sql"]).exit_code == 1

    def test_validate_metadata_without_labels(self, runner, capfd):
        """Test that metadata validation doesn't fail when labels are not present."""
        metadata = {
            "friendly_name": "Test",
            "labels": {},
        }
        schema = """
            fields:
              - name: column_1
                type: DATE
            """

        with runner.isolated_filesystem():
            os.makedirs(self.test_path, exist_ok=True)
            with open(Path(self.test_path) / "metadata.yaml", "w") as f:
                f.write(yaml.safe_dump(metadata))
            with open(Path(self.test_path) / "schema.yaml", "w") as f:
                f.write(schema)

            result = validate(self.test_path)
            captured = capfd.readouterr()
            assert result is None
            assert captured.out == ""

    def test_validate_col_desc_enforced(self, runner):
        """Test that validation fails when metadata says enforce column descriptions but a column desc is missing"""
        metadata = {"friendly_name": "Test", "require_column_descriptions": True}
        schema = {
            "fields": [
                {
                    "mode": "REQUIRED",
                    "name": "profile_id",
                    "type": "STRING",
                    "description": "description 1",
                },
                {"mode": "REQUIRED", "name": "column_3", "type": "STRING"},
            ]
        }

        with runner.isolated_filesystem():
            query_path = Path(self.test_path) / "query.sql"
            metadata_path = Path(self.test_path) / "metadata.yaml"
            schema_path = Path(self.test_path) / "schema.yaml"
            os.makedirs(self.test_path, exist_ok=True)

            with open(query_path, "w") as f:
                f.write("SELECT column_1 FROM test_table group by column_1")
            with open(metadata_path, "w") as f:
                f.write(yaml.safe_dump(metadata))
            with open(schema_path, "w") as f:
                f.write(yaml.safe_dump(schema))
            metadata_from_file = Metadata.from_file(metadata_path)

            result = validate_col_desc_enforced(self.test_path, metadata_from_file)
            assert result is False

    def test_validate_col_desc_passes_when_not_enforced(self, runner):
        """Test that validation passes when metadata says enforce column descriptions is False and a col desc is missing"""
        metadata = {"friendly_name": "Test", "require_column_descriptions": False}
        schema = {
            "fields": [
                {
                    "mode": "REQUIRED",
                    "name": "profile_id",
                    "type": "STRING",
                    "description": "description 1",
                },
                {"mode": "REQUIRED", "name": "column_3", "type": "STRING"},
            ]
        }

        with runner.isolated_filesystem():
            query_path = Path(self.test_path) / "query.sql"
            metadata_path = Path(self.test_path) / "metadata.yaml"
            schema_path = Path(self.test_path) / "schema.yaml"
            os.makedirs(self.test_path, exist_ok=True)

            with open(query_path, "w") as f:
                f.write("SELECT column_1 FROM test_table group by column_1")
            with open(metadata_path, "w") as f:
                f.write(yaml.safe_dump(metadata))
            with open(schema_path, "w") as f:
                f.write(yaml.safe_dump(schema))
            metadata_from_file = Metadata.from_file(metadata_path)

            result = validate_col_desc_enforced(self.test_path, metadata_from_file)
            assert result is True

    def test_validate_col_desc_passes_with_all_col_desc_and_enforcement(self, runner):
        """Test that validation passes when metadata says enforce column descriptions is True and all cols have a desc"""
        metadata = {"friendly_name": "Test", "require_column_descriptions": True}
        schema = {
            "fields": [
                {
                    "mode": "REQUIRED",
                    "name": "profile_id",
                    "type": "STRING",
                    "description": "description 1",
                },
                {
                    "mode": "REQUIRED",
                    "name": "column_3",
                    "type": "STRING",
                    "description": "description 2",
                },
            ]
        }

        with runner.isolated_filesystem():
            query_path = Path(self.test_path) / "query.sql"
            metadata_path = Path(self.test_path) / "metadata.yaml"
            schema_path = Path(self.test_path) / "schema.yaml"
            os.makedirs(self.test_path, exist_ok=True)

            with open(query_path, "w") as f:
                f.write("SELECT column_1 FROM test_table group by column_1")
            with open(metadata_path, "w") as f:
                f.write(yaml.safe_dump(metadata))
            with open(schema_path, "w") as f:
                f.write(yaml.safe_dump(schema))
            metadata_from_file = Metadata.from_file(metadata_path)

            result = validate_col_desc_enforced(self.test_path, metadata_from_file)
            assert result is True

    def test_nested_validate_col_desc1(self, runner):
        """Test that validation fails when metadata says enforce column descriptions is True and no desc on nested"""
        metadata = {"friendly_name": "Test", "require_column_descriptions": True}

        schema = {
            "fields": [
                {
                    "mode": "REQUIRED",
                    "name": "profile_id",
                    "type": "STRING",
                    "description": "description 1",
                },
                {
                    "mode": "REQUIRED",
                    "name": "column_3",
                    "type": "STRING",
                    "description": "description 2",
                },
                {
                    "mode": "REQUIRED",
                    "name": "metadata",
                    "type": "RECORD",
                    "description": "description 2",
                    "fields": [
                        {"mode": "REQUIRED", "name": "column_3", "type": "STRING"}
                    ],
                },
            ]
        }

        with runner.isolated_filesystem():
            query_path = Path(self.test_path) / "query.sql"
            metadata_path = Path(self.test_path) / "metadata.yaml"
            schema_path = Path(self.test_path) / "schema.yaml"
            os.makedirs(self.test_path, exist_ok=True)

            with open(query_path, "w") as f:
                f.write("SELECT column_1 FROM test_table group by column_1")
            with open(metadata_path, "w") as f:
                f.write(yaml.safe_dump(metadata))
            with open(schema_path, "w") as f:
                f.write(yaml.safe_dump(schema))
            metadata_from_file = Metadata.from_file(metadata_path)

            result = validate_col_desc_enforced(self.test_path, metadata_from_file)
            assert result is False

    def test_nested_validate_col_desc2(self, runner):
        """Test that validation passes when metadata says enforce column descriptions is True and there are desc"""
        metadata = {"friendly_name": "Test", "require_column_descriptions": True}

        schema = {
            "fields": [
                {
                    "mode": "REQUIRED",
                    "name": "profile_id",
                    "type": "STRING",
                    "description": "description 1",
                },
                {
                    "mode": "REQUIRED",
                    "name": "column_3",
                    "type": "STRING",
                    "description": "description 2",
                },
                {
                    "mode": "REQUIRED",
                    "name": "metadata",
                    "type": "RECORD",
                    "description": "description 2",
                    "fields": [
                        {
                            "mode": "REQUIRED",
                            "name": "column_3",
                            "type": "STRING",
                            "description": "nested desc",
                        }
                    ],
                },
            ]
        }

        with runner.isolated_filesystem():
            query_path = Path(self.test_path) / "query.sql"
            metadata_path = Path(self.test_path) / "metadata.yaml"
            schema_path = Path(self.test_path) / "schema.yaml"
            os.makedirs(self.test_path, exist_ok=True)

            with open(query_path, "w") as f:
                f.write("SELECT column_1 FROM test_table group by column_1")
            with open(metadata_path, "w") as f:
                f.write(yaml.safe_dump(metadata))
            with open(schema_path, "w") as f:
                f.write(yaml.safe_dump(schema))
            metadata_from_file = Metadata.from_file(metadata_path)

            result = validate_col_desc_enforced(self.test_path, metadata_from_file)
            assert result is True

    def make_metadata_with_scheduling(self, scheduling):
        return Metadata(
            friendly_name="Test",
            description="Test",
            owners=["test@example.com"],
            scheduling=scheduling,
        )

    def test_empty_parameters(self):
        metadata = self.make_metadata_with_scheduling(
            scheduling={"dag_name": "bqetl_test", "parameters": []}
        )
        assert validate_query_parameters(metadata, "") is True

    def test_no_parameters(self):
        metadata = self.make_metadata_with_scheduling(
            scheduling={"dag_name": "bqetl_test"}
        )
        assert validate_query_parameters(metadata, "") is True

    def test_multiline_value(self):
        metadata = self.make_metadata_with_scheduling(
            scheduling={
                "parameters": [
                    """submission_date:DATE:SELECT
                    1
                    FROM
                    table
                    """
                ]
            }
        )
        assert validate_query_parameters(metadata, "") is True

    def test_valid_parameter(self):
        metadata = self.make_metadata_with_scheduling(
            scheduling={"parameters": ["submission_date:DATE:2026-01-01"]}
        )
        assert validate_query_parameters(metadata, "") is True

    def test_valid_multiple_parameters(self):
        metadata = self.make_metadata_with_scheduling(
            scheduling={
                "parameters": [
                    "submission_date:DATE:2026-01-01",
                    "abc:INT64:123",
                    "a:STRING:abc",
                ]
            }
        )
        assert validate_query_parameters(metadata, "") is True


class TestGetDownstreamLineage:
    asset = {
        "degree": 1,
        "type": "DATASET",
        "subtype": "Table",
        "platform": "bigquery",
        "name": "b",
        "qualified_name": "moz-fx-data-shared-prod.d.b",
        "urn": "urn:li:dataset:(urn:li:dataPlatform:bigquery,moz-fx-data-shared-prod.d.b,PROD)",
        "deleted": False,
        "queries_30d": 0,
        "users_30d": None,
        "last_query": None,
    }
    chart = {
        "degree": 2,
        "type": "CHART",
        "subtype": None,
        "platform": "redash",
        "name": "Retention",
        "qualified_name": "Retention",
        "urn": "urn:li:chart:(redash,1)",
        "deleted": False,
        "queries_30d": None,
        "users_30d": None,
        "last_query": None,
    }

    @pytest.fixture
    def runner(self):
        return CliRunner()

    @pytest.fixture
    def lineage(self):
        with (
            patch("bigquery_etl.cli.metadata.DataHubClient"),
            patch(
                "bigquery_etl.cli.metadata.get_downstream_lineage_from_datahub"
            ) as lineage,
        ):
            lineage.return_value = [dict(self.asset), dict(self.chart)]
            yield lineage

    def test_dataset_table_gets_the_default_project(self, runner, lineage):
        result = runner.invoke(get_downstream_lineage, ["d.a"])
        assert result.exit_code == 0
        assert lineage.call_args[0][1] == ["moz-fx-data-shared-prod.d.a"]
        assert "BIGQUERY (1)" in result.output
        assert "moz-fx-data-shared-prod.d.b" in result.output

    def test_fully_qualified_table_is_used_as_is(self, runner, lineage):
        result = runner.invoke(get_downstream_lineage, ["other-project.d.a"])
        assert result.exit_code == 0
        assert lineage.call_args[0][1] == ["other-project.d.a"]

    def test_rejects_a_bare_table_name(self, runner, lineage):
        result = runner.invoke(get_downstream_lineage, ["a"])
        assert result.exit_code == 2
        assert "dataset.table" in result.output
        lineage.assert_not_called()

    def test_passes_options_through(self, runner, lineage):
        result = runner.invoke(
            get_downstream_lineage,
            ["d.a", "--since-days=90", "--include-deleted", "--looker-tmp-days=0"],
        )
        assert result.exit_code == 0
        kwargs = lineage.call_args[1]
        assert kwargs["since_days"] == 90
        assert kwargs["include_deleted"] is True
        assert kwargs["looker_tmp_days"] == 0

    def test_type_is_case_insensitive_and_passed_through(self, runner, lineage):
        result = runner.invoke(
            get_downstream_lineage, ["d.a", "--type=chart", "--type=Dashboard"]
        )
        assert result.exit_code == 0
        assert lineage.call_args[1]["types"] == {"CHART", "DASHBOARD"}

    @pytest.mark.parametrize("choice,max_degree", [("1", 1), ("2", 2), ("3+", 3)])
    def test_max_degree_choices(self, runner, lineage, choice, max_degree):
        result = runner.invoke(
            get_downstream_lineage, ["d.a", f"--max-degree={choice}"]
        )
        assert result.exit_code == 0
        assert lineage.call_args[1]["max_degree"] == max_degree

    def test_max_degree_defaults_to_all(self, runner, lineage):
        result = runner.invoke(get_downstream_lineage, ["d.a"])
        assert result.exit_code == 0
        assert lineage.call_args[1]["max_degree"] == 3

    def test_csv_output(self, runner, lineage):
        result = runner.invoke(get_downstream_lineage, ["d.a", "--output-format=csv"])
        assert result.exit_code == 0
        lines = result.output.splitlines()
        assert lines[0] == "degree,type,subtype,platform,name,qualified_name,urn"
        assert len(lines) == 3

    def test_json_output(self, runner, lineage):
        result = runner.invoke(
            get_downstream_lineage, ["d.a", "--output-format=json", "--since-days=90"]
        )
        assert result.exit_code == 0
        output = json.loads(result.stdout)
        assert output["table"] == "moz-fx-data-shared-prod.d.a"
        assert output["since_days"] == 90
        assert output["count"] == 2
        assert list(output["downstream"][0]) == [
            "degree",
            "type",
            "subtype",
            "platform",
            "name",
            "qualified_name",
            "urn",
        ]

    def test_include_deleted_adds_the_deleted_field(self, runner, lineage):
        result = runner.invoke(
            get_downstream_lineage, ["d.a", "--include-deleted", "--output-format=json"]
        )
        assert result.exit_code == 0
        assert json.loads(result.stdout)["downstream"][0]["deleted"] is False

        result = runner.invoke(get_downstream_lineage, ["d.a", "--include-deleted"])
        assert "DELETED" in result.output

    def test_since_days_note_goes_to_stderr(self, runner, lineage):
        result = runner.invoke(get_downstream_lineage, ["d.a", "--since-days=90"])
        assert result.exit_code == 0
        assert "last 90 days" in result.stderr
        assert "last 90 days" not in result.stdout

    def test_rejected_token_is_reported(self, runner, lineage):
        lineage.side_effect = AuthError("HTTP 401 from https://datahub.example")
        result = runner.invoke(get_downstream_lineage, ["d.a"])
        assert result.exit_code == 1
        assert "HTTP 401" in result.output
        assert "DATAHUB_GMS_TOKEN" in result.output

    @pytest.mark.parametrize(
        "error",
        [
            requests.ConnectionError("down"),
            RuntimeError("Failed to execute PIT search"),
        ],
    )
    def test_datahub_errors_are_reported(self, runner, lineage, error):
        lineage.side_effect = error
        result = runner.invoke(get_downstream_lineage, ["d.a"])
        assert result.exit_code == 1
        assert f"Could not get lineage from DataHub: {error}" in result.output

    def test_too_large_lineage_suggests_since_days(self, runner, lineage):
        lineage.side_effect = LineageTooLargeError("maxRelations")
        result = runner.invoke(get_downstream_lineage, ["d.a"])
        assert result.exit_code == 1
        assert "--since-days" in result.output

    @patch("bigquery_etl.datahub.lineage.auth.get_token")
    def test_failed_sign_in_is_reported(self, get_token, runner, monkeypatch):
        monkeypatch.delenv("DATAHUB_GMS_TOKEN", raising=False)
        get_token.side_effect = LoginError("DataHub sign-in failed: access_denied")
        result = runner.invoke(get_downstream_lineage, ["d.a"])
        assert result.exit_code == 1
        assert "access_denied" in result.output

    def test_usage_is_off_by_default(self, runner, lineage):
        result = runner.invoke(get_downstream_lineage, ["d.a"])
        assert result.exit_code == 0
        assert lineage.call_args[1]["include_usage"] is False
        assert "QUERIES 30D" not in result.output

    def test_include_usage_adds_columns_and_fields(self, runner, lineage):
        result = runner.invoke(get_downstream_lineage, ["d.a", "--include-usage"])
        assert result.exit_code == 0
        assert lineage.call_args[1]["include_usage"] is True
        assert "QUERIES 30D" in result.output

        result = runner.invoke(
            get_downstream_lineage, ["d.a", "--include-usage", "--output-format=csv"]
        )
        lines = result.output.splitlines()
        assert lines[0].endswith(",urn,queries_30d,users_30d,last_query")
        assert lines[1].endswith(",0,,")


class TestDeprecateDownstream:
    project = "moz-fx-data-shared-prod"

    def asset(self, table, queries):
        qualified = f"{self.project}.d.{table}"
        return {
            "degree": 1,
            "type": "DATASET",
            "subtype": "Table",
            "platform": "bigquery",
            "name": table,
            "qualified_name": qualified,
            "urn": f"urn:li:dataset:(urn:li:dataPlatform:bigquery,{qualified},PROD)",
            "deleted": False,
            "queries_30d": queries,
            "users_30d": None,
            "last_query": None,
        }

    @pytest.fixture
    def runner(self):
        return CliRunner()

    @pytest.fixture
    def sql_dir(self, tmp_path):
        for table in ("target_v1", "target_v2", "unused_v1", "used_v1"):
            path = tmp_path / self.project / "d" / table
            path.mkdir(parents=True)
            (path / "metadata.yaml").write_text(
                yaml.dump({"friendly_name": table, "owners": ["test@example.com"]})
            )
        # Committed long ago, so the tables aren't treated as recently added.
        old = "2020-01-01T00:00:00"
        for command in (
            ["init", "-q"],
            ["add", "."],
            ["-c", "user.name=test", "-c", "user.email=test@example.com"]
            + ["-c", "commit.gpgsign=false", "commit", "-q", "-m", "x"],
        ):
            subprocess.run(
                ["git", *command],
                cwd=tmp_path,
                check=True,
                env={**os.environ, "GIT_AUTHOR_DATE": old, "GIT_COMMITTER_DATE": old},
            )
        return tmp_path

    @pytest.fixture
    def lineage(self):
        with (
            patch("bigquery_etl.cli.metadata.DataHubClient"),
            patch(
                "bigquery_etl.cli.metadata.get_downstream_lineage_from_datahub"
            ) as lineage,
        ):
            lineage.return_value = [
                self.asset("target_v1", 1),
                self.asset("unused_v1", 0),
                self.asset("used_v1", 5),
            ]
            yield lineage

    @pytest.fixture
    def pick(self):
        with patch("bigquery_etl.cli.metadata.pick") as pick:
            yield pick

    def interactive(self, value):
        return patch("bigquery_etl.cli.metadata._is_interactive", return_value=value)

    def deprecated(self, sql_dir):
        return {
            p.parent.name
            for p in sql_dir.glob("*/*/*/metadata.yaml")
            if yaml.safe_load(p.read_text()).get("deprecated")
        }

    def invoke(self, runner, sql_dir, *args, input=None, name="d.target_v1"):
        return runner.invoke(
            deprecate,
            [name, "--deletion-date=2026-12-01", f"--sql-dir={sql_dir}"] + list(args),
            input=input,
        )

    def test_declining_the_prompt_skips_lineage(self, runner, sql_dir, lineage):
        with self.interactive(True):
            result = self.invoke(runner, sql_dir, input="n\n")
        assert result.exit_code == 0, result.output
        assert "Show downstream lineage?" in result.output
        lineage.assert_not_called()
        assert self.deprecated(sql_dir) == {"target_v1"}

    def test_name_must_match_whole_dataset_and_table(self, runner, sql_dir):
        # a suffix match on d.target_v1 would also deprecate xd.target_v1
        other = sql_dir / self.project / "xd" / "target_v1"
        shutil.copytree(sql_dir / self.project / "d" / "target_v1", other)

        with self.interactive(False):
            result = self.invoke(runner, sql_dir)

        assert result.exit_code == 0, result.output
        assert self.deprecated(sql_dir) == {"target_v1"}
        assert not yaml.safe_load((other / "metadata.yaml").read_text()).get(
            "deprecated"
        )

    def test_prompt_defaults_to_yes(self, runner, sql_dir, lineage, pick):
        pick.return_value = [sql_dir / self.project / "d" / "used_v1"]
        with self.interactive(True):
            result = self.invoke(runner, sql_dir, input="\n")
        assert result.exit_code == 0, result.output
        lineage.assert_called_once()
        assert lineage.call_args[1]["include_usage"] is True
        targets, candidates, external, preselected, note = pick.call_args.args
        assert note == ""
        assert targets == f"{self.project}.d.target_v1"
        assert [c.path.name for c in candidates] == ["unused_v1", "used_v1"]
        assert preselected == set()
        assert self.deprecated(sql_dir) == {"target_v1", "used_v1"}

    def test_flag_skips_the_prompt_and_preselects(self, runner, sql_dir, lineage, pick):
        pick.return_value = []
        with self.interactive(True):
            result = self.invoke(
                runner, sql_dir, "--include-downstream=unused", "--since-days=90"
            )
        assert result.exit_code == 0, result.output
        assert "Show downstream lineage?" not in result.output
        assert pick.call_args.args[4] == (
            " (lineage seen in the last 90 days; pre-selected: unused)"
        )
        assert pick.call_args.args[3] == {sql_dir / self.project / "d" / "unused_v1"}
        assert self.deprecated(sql_dir) == {"target_v1"}

    def test_cancel_writes_nothing(self, runner, sql_dir, lineage, pick):
        pick.return_value = None
        with self.interactive(True):
            result = self.invoke(runner, sql_dir, "--include-downstream=all")
        assert result.exit_code == 0, result.output
        assert "nothing was changed" in result.output
        assert self.deprecated(sql_dir) == set()

    def test_non_interactive_without_flag_skips_lineage(self, runner, sql_dir, lineage):
        with self.interactive(False):
            result = self.invoke(runner, sql_dir)
        assert result.exit_code == 0, result.output
        lineage.assert_not_called()
        assert self.deprecated(sql_dir) == {"target_v1"}

    def test_non_interactive_applies_preselection(self, runner, sql_dir, lineage, pick):
        with self.interactive(False):
            result = self.invoke(runner, sql_dir, "--include-downstream=unused")
        assert result.exit_code == 0, result.output
        pick.assert_not_called()
        assert (
            f"Downstream lineage of {self.project}.d.target_v1 (pre-selected: unused)"
            in result.output
        )
        assert f"Deprecating 1 downstream:\n  {self.project}.d.unused_v1" in (
            result.output
        )
        assert f"{self.project}.d.used_v1 (5 queries in 30 days)" in result.output
        assert self.deprecated(sql_dir) == {"target_v1", "unused_v1"}
        metadata = yaml.safe_load(
            (sql_dir / self.project / "d" / "unused_v1" / "metadata.yaml").read_text()
        )
        assert str(metadata["deletion_date"]) == "2026-12-01"

    def test_datahub_errors_write_nothing(self, runner, sql_dir, lineage):
        lineage.side_effect = AuthError("HTTP 401")
        with self.interactive(False):
            result = self.invoke(runner, sql_dir, "--include-downstream=all")
        assert result.exit_code == 1
        assert "DataHub rejected the token" in result.output
        assert self.deprecated(sql_dir) == set()

    @pytest.mark.parametrize(
        "answer,deprecated", [("y", {"target_v1"}), ("n", set()), ("", set())]
    )
    def test_datahub_error_after_prompt_offers_tables_only(
        self, runner, sql_dir, lineage, pick, answer, deprecated
    ):
        lineage.side_effect = AuthError("HTTP 401")
        with self.interactive(True):
            result = self.invoke(runner, sql_dir, input=f"\n{answer}\n")
        assert result.exit_code == 0, result.output
        assert "DataHub rejected the token" in result.stderr
        pick.assert_not_called()
        assert self.deprecated(sql_dir) == deprecated

    @pytest.mark.parametrize("answer", ["", "2027-06-01"])
    def test_deletion_date_is_asked_last_with_the_default(
        self, runner, sql_dir, lineage, pick, answer
    ):
        used = sql_dir / self.project / "d" / "used_v1"
        pick.return_value = [used]
        default = (datetime.today() + relativedelta(months=+3)).date()
        with self.interactive(True):
            result = runner.invoke(
                deprecate,
                ["d.target_v1", f"--sql-dir={sql_dir}"],
                input=f"\n{answer}\n",
            )
        assert result.exit_code == 0, result.output
        assert (
            f"Deletion date (default is 3 months from today) [{default}]"
            in result.output
        )
        expected = answer or str(default)
        for table in ("target_v1", "used_v1"):
            metadata = yaml.safe_load(
                (sql_dir / self.project / "d" / table / "metadata.yaml").read_text()
            )
            assert str(metadata["deletion_date"]) == expected

    def test_deletion_date_is_not_asked_without_a_terminal(self, runner, sql_dir):
        with self.interactive(False):
            result = runner.invoke(deprecate, ["d.target_v1", f"--sql-dir={sql_dir}"])
        assert result.exit_code == 0, result.output
        assert "Deletion date" not in result.output
        assert self.deprecated(sql_dir) == {"target_v1"}

    def test_several_tables_are_fetched_together(self, runner, sql_dir, lineage):
        with self.interactive(False):
            result = self.invoke(
                runner, sql_dir, "--include-downstream=none", name="d.target_v*"
            )
        assert result.exit_code == 0, result.output
        lineage.assert_called_once()
        assert lineage.call_args[0][1] == [
            f"{self.project}.d.target_v1",
            f"{self.project}.d.target_v2",
        ]
        assert self.deprecated(sql_dir) == {"target_v1", "target_v2"}

    def test_since_days_without_lineage_warns(self, runner, sql_dir, lineage):
        with self.interactive(True):
            result = self.invoke(runner, sql_dir, "--since-days=30", input="n\n")
        assert result.exit_code == 0, result.output
        assert "--since-days is ignored" in result.stderr
        assert self.deprecated(sql_dir) == {"target_v1"}


class TestMetadataDelete:
    PROJECT = "moz-fx-data-shared-prod"

    @pytest.fixture
    def repo(self, tmp_path):
        """A git repo with one past-due, one future and one live table in sql/d."""
        today = datetime.today().date()
        for name, extra in {
            # date objects, so yaml.dump writes them unquoted like real metadata
            "past_v1": {"deprecated": True, "deletion_date": date(2020, 1, 1)},
            "future_v1": {
                "deprecated": True,
                "deletion_date": today + relativedelta(years=1),
            },
            "live_v1": {},
        }.items():
            path = tmp_path / "sql" / self.PROJECT / "d" / name
            path.mkdir(parents=True)
            (path / "metadata.yaml").write_text(
                yaml.dump(
                    {
                        "friendly_name": "x",
                        "description": "x",
                        "owners": ["a@example.com"],
                        **extra,
                    }
                )
            )
            (path / "query.sql").write_text("SELECT 1")
        (tmp_path / "sql" / self.PROJECT / "d" / "live_v1" / "query.sql").write_text(
            "SELECT * FROM d.past_v1"
        )
        tests_dir = tmp_path / "sql" / self.PROJECT / "d" / "past_v1" / "tests"
        tests_dir.mkdir()
        (tests_dir / "test_x.yaml").write_text("expect: []")
        shredder = tmp_path / "bigquery_etl" / "shredder"
        shredder.mkdir(parents=True)
        (shredder / "config.py").write_text('table="d.past_v1"')
        subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
        subprocess.run(["git", "add", "."], cwd=tmp_path, check=True)
        return tmp_path

    def invoke(self, repo, name, *args):
        return CliRunner().invoke(
            delete,
            [name, f"--sql-dir={repo / 'sql'}", f"--project-id={self.PROJECT}", *args],
        )

    def table(self, repo, name):
        return repo / "sql" / self.PROJECT / "d" / name

    def test_warns_about_references_in_other_repos(self, repo, tmp_path_factory):
        private = tmp_path_factory.mktemp("repos") / "private"
        (private / "sql").mkdir(parents=True)
        (private / "sql" / "query.sql").write_text("SELECT * FROM d.past_v1")
        subprocess.run(["git", "init", "-q"], cwd=private, check=True)
        subprocess.run(["git", "add", "."], cwd=private, check=True)

        result = self.invoke(repo, "d.past_v1", f"--reference-repo={private}")

        assert result.exit_code == 0, result.output
        assert "private/sql/query.sql" in result.stderr
        assert "weren't searched for references" not in result.stderr

    def test_deletes_past_due_artifact(self, repo):
        result = self.invoke(repo, "d.past_v1")

        assert result.exit_code == 0, result.output
        assert not self.table(repo, "past_v1").exists()
        warning, note = result.stderr.split("Note: ")
        assert "files still reference" in warning
        assert f"sql/{self.PROJECT}/d/live_v1/query.sql" in warning
        # shredder still needs its config until the table expires
        assert note.startswith("bigquery_etl/shredder/config.py references")
        assert "shredder still processes" in note
        # private SQL wasn't searched, and the output says so
        assert "weren't searched for references" in result.stderr

    def test_future_deletion_date_needs_force(self, repo):
        result = self.invoke(repo, "d.future_v1")
        assert result.exit_code != 0
        assert "use --force" in result.output
        assert self.table(repo, "future_v1").exists()

        result = self.invoke(repo, "d.future_v1", "-f")
        assert result.exit_code == 0, result.output
        assert not self.table(repo, "future_v1").exists()

    def test_missing_deletion_date_needs_force(self, repo):
        metadata = self.table(repo, "past_v1") / "metadata.yaml"
        content = yaml.safe_load(metadata.read_text())
        del content["deletion_date"]
        metadata.write_text(yaml.dump(content))

        result = self.invoke(repo, "d.past_v1")

        assert result.exit_code != 0
        assert "has no deletion_date, use --force" in result.output

    def test_deletes_nothing_if_any_match_is_not_deprecated(self, repo):
        result = self.invoke(repo, "d.*", "--force")

        assert result.exit_code != 0
        # blocking matches are listed first, then the ones that could be deleted
        output = result.output
        cant, can = output.index("Can't delete:"), output.index("Can delete:")
        assert cant < output.index("live_v1 is not deprecated") < can
        assert can < output.index("d.future_v1") and can < output.index("d.past_v1")
        for name in ("past_v1", "future_v1", "live_v1"):
            assert self.table(repo, name).exists()

    def test_deletes_nothing_if_any_match_has_invalid_metadata(self, repo):
        (self.table(repo, "live_v1") / "metadata.yaml").write_text("owners: oops")

        result = self.invoke(repo, "d.*", "--force")

        assert result.exit_code != 0
        assert "live_v1/metadata.yaml is invalid" in result.output
        assert self.table(repo, "past_v1").exists()

    def add_copy_of_past(self, repo, name, track=True):
        """Add a past-due table named name, tracked by git unless track is False."""
        shutil.copytree(self.table(repo, "past_v1"), self.table(repo, name))
        if track:
            subprocess.run(["git", "add", "."], cwd=repo, check=True)

    def test_untracked_artifacts_are_not_deleted(self, repo):
        self.add_copy_of_past(repo, "untracked_v1", track=False)

        result = self.invoke(repo, "d.*_v1", "-f")

        assert result.exit_code != 0
        assert "untracked_v1 isn't tracked by git" in result.output
        assert self.table(repo, "untracked_v1").exists()
        assert self.table(repo, "past_v1").exists()

    def test_failed_deletion_reports_what_was_not_deleted(self, repo):
        self.add_copy_of_past(repo, "third_v1")
        real_delete = delete_artifact

        def fail_on_past(artifact):
            if artifact.name == "past_v1":
                raise PermissionError("Permission denied")
            return real_delete(artifact)

        # sorted, so future_v1 is deleted, then past_v1 fails before third_v1
        with patch("bigquery_etl.cli.metadata.delete_artifact", fail_on_past):
            result = self.invoke(repo, "d.[fpt]*", "-f")

        assert result.exit_code != 0
        assert "Failed while deleting" in result.output and "past_v1" in result.output
        assert "Not attempted:" in result.output and "third_v1" in result.output
        assert "git restore" in result.output
        assert not self.table(repo, "future_v1").exists()
        assert self.table(repo, "third_v1").exists()

    @pytest.mark.parametrize("file_name", ["query.sql", "metadata.yaml"])
    def test_file_path_deletes_its_table(self, repo, file_name):
        result = self.invoke(repo, str(self.table(repo, "past_v1") / file_name))

        assert result.exit_code == 0, result.output
        assert not self.table(repo, "past_v1").exists()

    @pytest.mark.parametrize("name", ["d.past_v1", "past_v1"])
    def test_name_must_match_whole_dataset_and_table(self, repo, name):
        # a suffix match on d.past_v1 would also delete xd.past_v1
        other = repo / "sql" / self.PROJECT / "xd" / "past_v1"
        shutil.copytree(self.table(repo, "past_v1"), other)

        result = self.invoke(repo, name)

        if name == "past_v1":  # a bare table name matches nothing
            assert result.exit_code != 0
            assert "No metadata file(s) were found" in result.output
            assert "Try including the dataset, e.g. <dataset>.past_v1" in result.output
            assert self.table(repo, "past_v1").exists()
        else:
            assert result.exit_code == 0, result.output
            assert not self.table(repo, "past_v1").exists()
        assert other.exists()


class TestOpenDeletionPrs:
    @pytest.fixture
    def repo(self, tmp_path):
        path = tmp_path / "sql" / "moz-fx-data-shared-prod" / "d" / "past_v1"
        path.mkdir(parents=True)
        (path / "metadata.yaml").write_text(
            yaml.dump(
                {
                    "friendly_name": "x",
                    "owners": ["a@mozilla.com"],
                    "deprecated": True,
                    "deletion_date": date(2020, 1, 1),
                }
            )
        )
        subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
        subprocess.run(["git", "add", "."], cwd=tmp_path, check=True)
        return tmp_path

    def test_dry_run_is_the_default_and_only_prints(self, repo):
        with (
            patch("bigquery_etl.deprecation.deletion_prs.DeletionPrs.run") as run,
            patch("bigquery_etl.cli.metadata.find_github_usernames", return_value={}),
        ):
            result = CliRunner().invoke(
                open_deletion_prs, [f"--sql-dir={repo / 'sql'}"]
            )

        assert result.exit_code == 0, result.output
        assert not run.called
        assert "No GitHub username found for: a@mozilla.com" in result.output
        assert "owned by a@mozilla.com" in result.output
        assert "bqetl-auto/delete-deprecated/a" in result.output
        assert "moz-fx-data-shared-prod.d.past_v1" in result.output
        assert "weren't searched for references" in result.output

    def test_no_dry_run_fails_when_a_batch_fails(self, repo):
        with patch("bigquery_etl.cli.metadata.DeletionPrs") as prs:
            prs.return_value.run.return_value = False
            result = CliRunner().invoke(
                open_deletion_prs,
                [f"--sql-dir={repo / 'sql'}", "--no-dry-run", "--owner=a@mozilla.com"]
                + [f"--reference-repo={repo}"],
            )

        assert result.exit_code != 0
        assert "could not be opened, updated or closed" in result.output
        assert prs.call_args.args[1:] == (("a@mozilla.com",), [repo])
