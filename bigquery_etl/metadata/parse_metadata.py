"""Parsing of metadata yaml files."""

import enum
import os
import re
import string
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Optional

import attr
import cattrs
import yaml
from google.cloud import bigquery

from bigquery_etl.query_scheduling.utils import is_email, is_email_or_github_identity

METADATA_FILE = "metadata.yaml"
DATASET_METADATA_FILE = "dataset_metadata.yaml"
DEFAULT_DESCRIPTION_IN_METADATA = "Please provide a description for the query"
DEFAULT_WORKGROUP_ACCESS = [
    dict(
        role="roles/bigquery.dataViewer",
        members=["workgroup:mozilla-confidential/data-viewers"],
    )
]
DEFAULT_TABLE_WORKGROUP_ACCESS = DEFAULT_WORKGROUP_ACCESS


class Literal(str):
    """Represents a YAML literal."""

    pass


def literal_presenter(dumper, data):
    """Literal representer for YAML output."""
    return dumper.represent_scalar("tag:yaml.org,2002:str", data, style="|")


yaml.add_representer(Literal, literal_presenter)


class AssetLevel(enum.Enum):
    """Represents BigQuery table level based on requirements for quality and maturity."""

    GOLD = "gold"
    SILVER = "silver"
    BRONZE = "bronze"


class PartitionType(enum.Enum):
    """Represents BigQuery table partition types."""

    HOUR = "hour"
    DAY = "day"
    MONTH = "month"
    YEAR = "year"

    @property
    def bigquery_type(self):
        """Map to the BigQuery data type."""
        d = {
            "hour": bigquery.TimePartitioningType.HOUR,
            "day": bigquery.TimePartitioningType.DAY,
            "month": bigquery.TimePartitioningType.MONTH,
            "year": bigquery.TimePartitioningType.YEAR,
        }
        return d[self.value]


@attr.s(auto_attribs=True)
class PartitionMetadata:
    """Metadata for defining BigQuery table partitions."""

    type: PartitionType
    field: Optional[str] = attr.ib(None)
    require_partition_filter: Optional[bool] = attr.ib(None)
    expiration_days: Optional[float] = attr.ib(None)

    @property
    def expiration_ms(self) -> Optional[float]:
        """Convert partition expiration from days to milliseconds."""
        if self.expiration_days is None:
            return None

        return int(self.expiration_days * 86400000)


@attr.s(auto_attribs=True)
class PartitionRange:
    """Metadata for defining the partition range."""

    start: int
    end: int
    interval: int


@attr.s(auto_attribs=True)
class RangePartitionMetadata:
    """Metadata for defining range partitioned tables."""

    range: PartitionRange
    field: str


@attr.s(auto_attribs=True)
class ClusteringMetadata:
    """Metadata for defining BigQuery table clustering."""

    fields: List[str]


@attr.s(auto_attribs=True)
class BigQueryMetadata:
    """
    Metadata related to BigQuery configurations for the query.

    For example, partitioning or clustering of the destination table.
    """

    time_partitioning: Optional[PartitionMetadata] = attr.ib(None)
    range_partitioning: Optional[RangePartitionMetadata] = attr.ib(None)
    clustering: Optional[ClusteringMetadata] = attr.ib(None)


@attr.s(auto_attribs=True)
class SchemaDerivedMetadata:
    """Metadata specifying parent schema."""

    table: List[str]
    # list of excluded columns
    exclude: Optional[List[str]] = attr.ib(None)


@attr.s(auto_attribs=True)
class SchemaMetadata:
    """Metadata related to additional schema information."""

    derived_from: Optional[List[SchemaDerivedMetadata]] = attr.ib(None)
    # indicates that the schema might change over time and should be updated even with --skip-existing
    allow_field_addition: Optional[bool] = attr.ib(None)


@attr.s(auto_attribs=True)
class WorkgroupAccessMetadata:
    """Workgroup access metadata."""

    role: str
    members: List[str]


class ExternalDataFormat(enum.Enum):
    """Represents the external types fo data that are supported to be integrated."""

    GOOGLE_SHEETS = "google_sheets"
    CSV = "csv"


@attr.s(auto_attribs=True)
class ExternalDataMetadata:
    """Metadata for specifying external data."""

    format: ExternalDataFormat
    source_uris: List[str] = attr.ib()
    options: Optional[Dict[str, Any]] = attr.ib(None)

    @source_uris.validator
    def validate_source_uris(self, attribute, value):
        """Check that Google Sheets URIs contain only the sheet ID and tab."""
        if self.format != ExternalDataFormat.GOOGLE_SHEETS:
            return
        for uri in value:
            if not re.fullmatch(
                r"https://docs\.google\.com/spreadsheets/d/[A-Za-z0-9_-]+"
                r"(/|/edit([?#]gid=[0-9]+)*)?",
                uri,
            ):
                raise ValueError(
                    f"Invalid external_data {attribute.name} {uri!r}: must be a "
                    "'https://docs.google.com/spreadsheets/d/<id>' URL."
                )


@attr.s(auto_attribs=True)
class MonitoringMetricMetadata:
    """Metadata for specifying observability and monitoring metric configuration."""

    blocking: bool = attr.ib()


@attr.s(auto_attribs=True)
class MonitoringMetadata:
    """Metadata for specifying observability and monitoring configuration."""

    enabled: bool = attr.ib()
    collection: Optional[str] = attr.ib(None)
    partition_column: Optional[str] = attr.ib(None)
    partition_column_set: bool = attr.ib(False)
    freshness: Optional[MonitoringMetricMetadata] = attr.ib(
        MonitoringMetricMetadata(blocking=False)
    )
    volume: Optional[MonitoringMetricMetadata] = attr.ib(
        MonitoringMetricMetadata(blocking=True)
    )
    # Bigeye workspace ID this table is registered in. When unset, monitoring
    # commands fall back to the default workspace. Must be one of
    # `monitoring.bigeye_workspaces` in bqetl_project.yaml.
    workspace: Optional[int] = attr.ib(None)


@attr.s(auto_attribs=True)
class ExternalSharingMetadata:
    """Metadata to configure sharing of a dataset with external partners."""

    exchange: str
    data_review: str  # link to bug
    subscribers: List[str] = attr.ib()
    # Listing display name shown in the BigQuery Sharing console. Defaults to
    # `Mozilla - <dataset>` when unset.
    display_name: Optional[str] = attr.ib(None)
    # Listing description. Defaults to the dataset description when unset.
    listing_description: Optional[str] = attr.ib(None)
    # Listing resource ID. Defaults to the dataset name when unset. Set
    # explicitly to adopt an existing listing with a specific ID.
    listing_id: Optional[str] = attr.ib(None)
    # Data exchange resource ID. Defaults to a sanitized `exchange` when unset.
    # Set explicitly to adopt an existing exchange with a specific ID.
    exchange_id: Optional[str] = attr.ib(None)
    # Data exchange display name. Defaults to a title-cased `exchange` when unset.
    exchange_display_name: Optional[str] = attr.ib(None)
    # Data exchange description. Has a generated default when unset.
    exchange_description: Optional[str] = attr.ib(None)
    # Enable restricted export on the listing (blocks exporting/copying shared
    # query results). Defaults to false.
    restrict_export: Optional[bool] = attr.ib(None)

    @subscribers.validator
    def validate_subscribers(self, attribute, value):
        """Check that each subscriber is a group: email or workgroup: identity."""
        for subscriber in value:
            is_group = subscriber.startswith("group:") and is_email(
                subscriber[len("group:") :]
            )
            # workgroups are `<namespace>/<group>` (e.g.
            # workgroup:braze/data-viewers); fail fast here instead of at
            # `terraform apply` in cloudops-infra
            is_workgroup = bool(
                re.fullmatch(r"workgroup:[a-z0-9-]+/[a-z0-9-]+", subscriber)
            )
            if not (is_group or is_workgroup):
                raise ValueError(
                    f"Invalid external_sharing subscriber {subscriber!r}: must be "
                    "a 'group:<email>' or 'workgroup:<name>' identity."
                )

    @listing_id.validator
    @exchange_id.validator
    def validate_resource_id(self, attribute, value):
        """Check resource IDs contain only letters, numbers and underscores.

        BigQuery Sharing restricts exchange/listing IDs to this set; validating
        here fails fast instead of at `terraform apply` in cloudops-infra.
        """
        if value is not None and not re.fullmatch(r"[A-Za-z0-9_]+", value):
            raise ValueError(
                f"Invalid external_sharing {attribute.name} {value!r}: must "
                "contain only letters, numbers and underscores."
            )


@attr.s(auto_attribs=True)
class ExternalDataSubscriptionMetadata:
    """Metadata to configure subscribing to data an external partner shares with us.

    This is the inbound counterpart of `ExternalSharingMetadata`: instead of
    Mozilla sharing a dataset out, a partner shares a BigQuery Sharing
    (Analytics Hub) listing with us. Subscribing to it links a read-only dataset
    into our project. Provisioned from this config by Terraform in cloudops-infra.
    """

    # Source project (id or number), exchange and listing identifying the
    # partner's listing to subscribe to. Read access to the linked dataset is
    # granted via the dataset's own `workgroup_access` (not configured here).
    source_project: str
    data_exchange_id: str = attr.ib()
    listing_id: str = attr.ib()
    # Linked (destination) dataset properties; sensible defaults when unset.
    # Location is intentionally not configurable here: it is fixed by
    # cloudops-infra to a region with GCPv2 networking allocated.
    friendly_name: Optional[str] = attr.ib(None)
    description: Optional[str] = attr.ib(None)
    labels: Optional[Dict] = attr.ib(None)

    @data_exchange_id.validator
    @listing_id.validator
    def validate_resource_id(self, attribute, value):
        """Check resource IDs contain only letters, numbers and underscores.

        BigQuery Sharing restricts exchange/listing IDs to this set; validating
        here fails fast instead of at `terraform apply` in cloudops-infra.
        """
        if not re.fullmatch(r"[A-Za-z0-9_]+", value):
            raise ValueError(
                f"Invalid external_data_subscription {attribute.name} {value!r}: "
                "must contain only letters, numbers and underscores."
            )


@attr.s(auto_attribs=True)
class Metadata:
    """
    Representation of a table or view Metadata configuration.

    Uses attrs to simplify the class definition and provide validation.
    Docs: https://www.attrs.org
    """

    friendly_name: str = attr.ib()
    description: str = attr.ib()
    owners: List[str] = attr.ib()
    labels: Dict = attr.ib({})
    scheduling: Optional[Dict] = attr.ib({})
    bigquery: Optional[BigQueryMetadata] = attr.ib(None)
    schema: Optional[SchemaMetadata] = attr.ib(None)
    workgroup_access: Optional[List[WorkgroupAccessMetadata]] = attr.ib(None)
    references: Optional[Dict] = attr.ib(None)
    external_data: Optional[ExternalDataMetadata] = attr.ib(None)
    deprecated: Optional[bool] = attr.ib(None)
    deletion_date: Optional[date] = attr.ib(None)
    monitoring: Optional[MonitoringMetadata] = attr.ib(None)
    require_column_descriptions: Optional[bool] = attr.ib(None)
    deprecated_app: Optional[bool] = attr.ib(None)

    @owners.validator
    def validate_owners(self, attribute, value):
        """Check that provided email addresses or github identities for owners are valid."""
        if not all(map(lambda e: is_email_or_github_identity(e), value)):
            raise ValueError(f"Invalid email or Github identity for owners: {value}.")

    @labels.validator
    def validate_labels(self, attribute, value):
        """Check that labels are valid."""
        for key, label in value.items():
            if key == "review_bugs" and label != "":
                if isinstance(label, list):
                    for bug in label:
                        if not Metadata.is_valid_label(str(bug)):
                            raise ValueError(f"Invalid label format: {bug}")
                else:
                    raise ValueError("Error: review_bugs needs to be a list.")
            elif not isinstance(label, bool):
                if not Metadata.is_valid_label(str(key)):
                    raise ValueError(f"Invalid label format: {key}")
                elif not Metadata.is_valid_label(str(label)) and label != "":
                    raise ValueError(f"Invalid label format: {label}")

    @staticmethod
    def is_valid_label(label):
        """
        Check if a label has the right format.

        Only hyphens (-), underscores (_), lowercase characters, and
        numbers are allowed. International characters are not allowed.

        Keys have a minimum length of 1 character and a maximum length of
        63 characters, and cannot be empty. Values can be empty, and have
        a maximum length of 63 characters.
        """
        return re.fullmatch(r"[0-9a-z-_]{1,63}", label) is not None

    @staticmethod
    def is_metadata_file(file_path):
        """
        Check if the provided file is a metadata file.

        Checks if the name and file format match the metadata file requirements.
        """
        # todo: we should probably also check if the file actually exists etc.
        return os.path.basename(file_path) == METADATA_FILE

    @classmethod
    def of_table(cls, dataset, table, version, target_dir):
        """
        Return metadata that is associated with the provided table.

        The provided directory is searched for metadata files and is expected to
        have the following structure: /<dataset>/<table>_<version>/metadata.yaml.
        """
        path = os.path.join(target_dir, dataset, table + "_" + version)
        metadata_file = os.path.join(path, METADATA_FILE)
        cls = Metadata.from_file(metadata_file)
        return cls

    @classmethod
    def from_file(cls, metadata_file):
        """Parse metadata from the provided file and create a new Metadata instance."""
        friendly_name = None
        description = None
        owners = []
        labels = {}
        scheduling = {}
        bigquery = None
        schema = None
        workgroup_access = None
        references = None
        external_data = None
        deprecated = None
        deletion_date = None
        monitoring = None
        require_column_descriptions = None
        deprecated_app = None

        with open(metadata_file, "r") as yaml_stream:
            try:
                metadata = yaml.safe_load(yaml_stream)
                table_name = str(Path(metadata_file).parent.name)
                friendly_name = metadata.get(
                    "friendly_name", string.capwords(table_name.replace("_", " "))
                )
                description = metadata.get(
                    "description",
                    DEFAULT_DESCRIPTION_IN_METADATA,
                )

                if "labels" in metadata:
                    for key, label in metadata["labels"].items():
                        if isinstance(label, bool):
                            # publish key-value pair with bool value as tag
                            if label:
                                labels[str(key)] = ""
                        elif isinstance(label, list):
                            labels[str(key)] = list(map(str, label))
                        else:
                            # all other pairs get published as key-value pair label
                            labels[str(key)] = str(label)

                if "scheduling" in metadata:
                    scheduling = metadata["scheduling"]
                    if "date_partition_parameter" in scheduling:
                        raise ValueError(
                            "`date_partition_parameter` is no longer supported, use `partition_parameter` instead."
                        )
                    if "date_partition_offset" in scheduling:
                        raise ValueError(
                            "`date_partition_offset` is no longer supported, use `partition_offset` instead."
                        )
                    if "dag_name" in scheduling and cls.is_valid_label(
                        scheduling["dag_name"]
                    ):
                        labels["dag"] = scheduling["dag_name"]

                if "bigquery" in metadata and metadata["bigquery"]:
                    converter = cattrs.BaseConverter()
                    bigquery = converter.structure(
                        metadata["bigquery"], BigQueryMetadata
                    )

                if "owners" in metadata:
                    owners = metadata["owners"]
                    owner_idx = 1
                    for owner in filter(is_email, owners):
                        label = owner.split("@")[0]
                        if Metadata.is_valid_label(label):
                            labels[f"owner{owner_idx}"] = label
                            owner_idx += 1

                if "schema" in metadata:
                    converter = cattrs.BaseConverter()
                    schema = converter.structure(metadata["schema"], SchemaMetadata)

                if "workgroup_access" in metadata:
                    converter = cattrs.BaseConverter()
                    workgroup_access = converter.structure(
                        metadata["workgroup_access"], List[WorkgroupAccessMetadata]
                    )

                if "references" in metadata:
                    references = metadata["references"]

                if "external_data" in metadata:
                    converter = cattrs.BaseConverter()
                    external_data = converter.structure(
                        metadata["external_data"], ExternalDataMetadata
                    )
                if "deprecated" in metadata:
                    deprecated = metadata["deprecated"]
                if "deletion_date" in metadata:
                    deletion_date = metadata["deletion_date"]
                if "deprecated_app" in metadata:
                    deprecated_app = metadata["deprecated_app"]

                if "monitoring" in metadata:
                    converter = cattrs.BaseConverter()
                    monitoring = converter.structure(
                        metadata["monitoring"], MonitoringMetadata
                    )

                    if "partition_column" in metadata["monitoring"]:
                        # check if partition column metadata has been set explicitly;
                        # needed for monitoring config validation for views where partition
                        # column needs to be set explicitly
                        monitoring.partition_column_set = True

                if "require_column_descriptions" in metadata:
                    require_column_descriptions = metadata[
                        "require_column_descriptions"
                    ]

                return cls(
                    friendly_name,
                    description,
                    owners,
                    labels,
                    scheduling,
                    bigquery,
                    schema,
                    workgroup_access,
                    references,
                    external_data,
                    deprecated,
                    deletion_date,
                    monitoring,
                    require_column_descriptions,
                    deprecated_app,
                )
            except yaml.YAMLError as e:
                raise e

    @classmethod
    def of_query_file(cls, sql_file):
        """Return the metadata that is associated with the provided SQL file."""
        path, _ = os.path.split(sql_file)
        metadata_file = os.path.join(path, METADATA_FILE)
        cls = Metadata.from_file(metadata_file)
        return cls

    def write(self, file):
        """Write metadata information to the provided file."""
        # Omit metadata fields with default values, except for the partition metadata fields because
        # it's helpful to always show the partition field, filter requirement, and expiration options.
        converter = cattrs.Converter(omit_if_default=True)
        unstructure_partition_metadata = cattrs.gen.make_dict_unstructure_fn(
            PartitionMetadata, converter, _cattrs_omit_if_default=False
        )
        converter.register_unstructure_hook(
            PartitionMetadata, unstructure_partition_metadata
        )

        metadata_dict = converter.unstructure(self)

        if "labels" in metadata_dict:
            for label_key, label_value in metadata_dict["labels"].items():
                # handle tags
                if label_value == "":
                    metadata_dict["labels"][label_key] = True

        if "description" in metadata_dict:
            metadata_dict["description"] = Literal(metadata_dict["description"])

        file.write_text(
            yaml.dump(
                metadata_dict,
                default_flow_style=False,
                sort_keys=False,
            )
        )

    def is_public_bigquery(self):
        """Return true if the public_bigquery flag is set."""
        return "public_bigquery" in self.labels

    def is_public_json(self):
        """Return true if the public_json flag is set."""
        return "public_json" in self.labels

    def is_incremental(self):
        """Return true if the incremental flag is set."""
        return "incremental" in self.labels

    def is_incremental_export(self):
        """Return true if the incremental_export flag is set."""
        return "incremental_export" in self.labels

    def review_bugs(self):
        """Return the bug ID of the data review bug in bugzilla."""
        return self.labels.get("review_bugs", None)

    def set_bigquery_partitioning(
        self, field, partition_type, required, expiration_days=None
    ):
        """Update the BigQuery partitioning metadata."""
        clustering = None
        if self.bigquery and self.bigquery.clustering:
            clustering = self.bigquery.clustering

        self.bigquery = BigQueryMetadata(
            time_partitioning=PartitionMetadata(
                field=field,
                type=PartitionType(partition_type),
                require_partition_filter=required,
                expiration_days=expiration_days,
            ),
            clustering=clustering,
        )

    def set_bigquery_clustering(self, clustering_fields):
        """Update the BigQuery partitioning metadata."""
        if self.bigquery:
            time_partitioning = self.bigquery.time_partitioning
            range_partitioning = self.bigquery.range_partitioning

            self.bigquery = BigQueryMetadata(
                time_partitioning=time_partitioning,
                range_partitioning=range_partitioning,
                clustering=ClusteringMetadata(fields=clustering_fields),
            )


def _structure_external_sharing(value):
    """Structure a raw dict into ExternalSharingMetadata for attrs conversion.

    Rejects unrecognized keys so a typo (e.g. `restrict_exports`) is a hard
    error rather than silently dropped and then missing from the resources
    Terraform provisions.
    """
    if value is None or isinstance(value, ExternalSharingMetadata):
        return value
    if isinstance(value, dict):
        unknown = set(value) - {
            field.name for field in attr.fields(ExternalSharingMetadata)
        }
        if unknown:
            raise ValueError(
                "Unknown external_sharing key(s): " + ", ".join(sorted(unknown))
            )
    return cattrs.BaseConverter().structure(value, ExternalSharingMetadata)


def _structure_external_data_subscription(value):
    """Structure a raw dict into ExternalDataSubscriptionMetadata for attrs.

    Rejects unrecognized keys so a typo is a hard error rather than silently
    dropped and then missing from the resources Terraform provisions.
    """
    if value is None or isinstance(value, ExternalDataSubscriptionMetadata):
        return value
    if isinstance(value, dict):
        unknown = set(value) - {
            field.name for field in attr.fields(ExternalDataSubscriptionMetadata)
        }
        if unknown:
            raise ValueError(
                "Unknown external_data_subscription key(s): "
                + ", ".join(sorted(unknown))
            )
    return cattrs.BaseConverter().structure(value, ExternalDataSubscriptionMetadata)


@attr.s(auto_attribs=True)
class DatasetMetadata:
    """
    Representation of a dataset-level metadata configuration.

    Uses attrs to simplify the class definition and provide validation.
    Docs: https://www.attrs.org
    """

    friendly_name: str = attr.ib()
    description: str = attr.ib()
    dataset_base_acl: str = attr.ib()
    user_facing: bool = attr.ib()
    labels: Dict = attr.ib({})
    default_table_workgroup_access: Optional[List[Dict[str, Any]]] = attr.ib(None)
    default_table_expiration_ms: Optional[str] = attr.ib(None)
    workgroup_access: Optional[List[Dict[str, Any]]] = attr.ib(None)
    syndication: Optional[Dict] = attr.ib(None)
    # External partner sharing via BigQuery Sharing; only valid on `_shared`
    # datasets. Provisioned from this config by Terraform in cloudops-infra.
    external_sharing: Optional[ExternalSharingMetadata] = attr.ib(
        None, converter=_structure_external_sharing
    )
    # Subscription to data an external partner shares with us via BigQuery
    # Sharing; only valid on `_external` datasets. Provisioned from this config
    # by Terraform in cloudops-infra.
    external_data_subscription: Optional[ExternalDataSubscriptionMetadata] = attr.ib(
        None, converter=_structure_external_data_subscription
    )

    def __attrs_post_init__(self):
        """Do additional updates after attrs is done initializing."""
        # Set workgroup access appropriately.
        if self.workgroup_access is None:
            self.workgroup_access = DEFAULT_WORKGROUP_ACCESS
        if self.default_table_workgroup_access is None:
            self.default_table_workgroup_access = self.workgroup_access

    @staticmethod
    def is_dataset_metadata_file(file_path):
        """
        Check if the provided file is a metadata file.

        Checks if the name and file format match the metadata file requirements.
        """
        # todo: we should probably also check if the file actually exists etc.
        return os.path.basename(file_path) == DATASET_METADATA_FILE

    def write(self, file):
        """Write dataset metadata information to the provided file."""
        # Omit metadata fields with default values.
        converter = cattrs.Converter(omit_if_default=True)
        metadata_dict = converter.unstructure(self)

        if "labels" in metadata_dict:
            for label_key, label_value in metadata_dict["labels"].items():
                # handle tags
                if label_value == "":
                    metadata_dict["labels"][label_key] = True

        if "description" in metadata_dict:
            metadata_dict["description"] = Literal(metadata_dict["description"])

        if (
            "workgroup_access" in metadata_dict
            and "default_table_workgroup_access" in metadata_dict
            and metadata_dict["default_table_workgroup_access"]
            == metadata_dict["workgroup_access"]
        ):
            del metadata_dict["default_table_workgroup_access"]

        file.write_text(
            yaml.dump(
                metadata_dict,
                default_flow_style=False,
                sort_keys=False,
            )
        )

    @classmethod
    def from_file(cls, metadata_file):
        """Parse dataset metadata from the provided file.

        Returns a new DatasetMetadata instance.
        """
        with open(metadata_file, "r") as yaml_stream:
            try:
                metadata = yaml.safe_load(yaml_stream)
                return cls(**metadata)
            except yaml.YAMLError as e:
                raise e
