"""Check the shredder config of tables in a generated sql directory without BigQuery.

For each table with an id column, the deletion sources it should have are derived from
the stable tables upstream of it, found by parsing the SQL, and compared with the
sources configured in DELETE_TARGETS or found by Glean auto-discovery. This runs in CI
against the tables changed in a PR.
"""

import filecmp
import json
import re
from collections import defaultdict
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Optional

import yaml

from bigquery_etl.cli.utils import get_glean_app_id_to_app_name_mapping
from bigquery_etl.dependency import extract_table_references_without_views
from bigquery_etl.schema import SCHEMA_FILE
from bigquery_etl.schema.stable_table_schema import SchemaFile, get_stable_table_schemas
from bigquery_etl.shredder.config import (
    CLIENT_ID,
    DELETE_TARGETS,
    LEGACY_MOBILE_SOURCES,
    NOT_SHREDDED,
    SHARED_PROD,
    DeleteIndex,
    DeleteSource,
)
from bigquery_etl.shredder.deletion_sources import (
    ADDITIONAL_DELETION_REQUESTS_TABLE,
    GLEAN_DELETION_REQUEST_TABLE,
    app_name_to_channels,
    expand_sources,
    get_associated_deletions,
)
from bigquery_etl.shredder.offline_targets import (
    METADATA_FILE,
    PYTHON_QUERY_FILE,
    QUERY_FILE,
    QUERY_FILES,
    SCRIPT_FILE,
    VIEW_FILES,
    dry_run_field_paths,
    find_glean_targets_offline,
    is_query_part,
    is_table_dir,
    schema_field_paths,
)

# Changes to other files, e.g. bigconfig.yml or checks.sql, can't change a table's
# columns or lineage. metadata.yaml is left out on purpose: generated metadata (e.g.
# workgroup_access, references) changes on hundreds of tables at a time, and changes
# to the parts the check reads (expiration_days, referenced_tables, external_data)
# without a query or schema change are rare.
RELEVANT_FILES = QUERY_FILES | {SCHEMA_FILE}
# files whose SQL is parsed for the tables it reads from, along with query parts
SQL_FILES = (QUERY_FILE, SCRIPT_FILE, *sorted(VIEW_FILES))
ID_COLUMN_SUFFIXES = (
    "client_id",
    "usage_profile_id",
    "profile_group_id",
    "context_id",
    "impression_id",
)
FXA_ID_COLUMNS = {"user_id", "uid", "fxa_uid", "hashed_fxa_uid"}
# Client id columns that don't need their own target in an auto-discovered table.
# Deleting on the Glean client id already covers the legacy telemetry id.
# There are no deletion requests for Google Analytics ids.
EXTRA_ID_COLUMNS_NOT_SHREDDED = {"legacy_telemetry_client_id", "ga_client_id"}
GA_CLIENT_ID_SUFFIX = "_ga_client_id"
# tables that keep data this long or less don't need to be shredded
MAX_UNSHREDDED_EXPIRATION_DAYS = 30
# extract_table_references returns nothing for these scripts
DECLARE_PATTERN = re.compile(r"^\s*DECLARE\b", flags=re.MULTILINE)
# extract_table_references returns EXTERNAL_QUERY('connection', 'sql') calls as if
# they were table names
EXTERNAL_QUERY_PATTERN = re.compile(r"\bEXTERNAL_QUERY\s*\(", flags=re.IGNORECASE)
USER_FACING_PROJECT = "mozdata"
LEGACY_MOBILE_SOURCE_KEYS = {
    (source.project, source.table, source.field) for source in LEGACY_MOBILE_SOURCES
}
CONFIG_LINK = (
    "[`config.py`](https://github.com/mozilla/bigquery-etl/blob/main/"
    "bigquery_etl/shredder/config.py)"
)


class FindingKind(Enum):
    """Types of findings."""

    NOT_SHREDDED = "not shredded"
    MISSING_SOURCES = "missing sources"
    UNCOVERED_ID_COLUMN = "id column not shredded"
    UNRESOLVED_TABLE = "unresolved"


@dataclass
class Finding:
    """A problem with the shredder config of a table."""

    kind: FindingKind
    table: str
    message: str
    missing_sources: list[DeleteSource] = field(default_factory=list)


@dataclass
class CheckResult:
    """Findings, plus references that couldn't be followed and what was checked.

    unresolved_references maps a candidate to the tables upstream of it that have no
    SQL to parse, and why. They don't count as findings because the author usually
    can't do anything about them, e.g. tables loaded from outside the repo.

    unresolved_lineage maps a candidate that has a shredder config to why its own
    references couldn't be determined, so its sources weren't checked. Candidates
    without a shredder config get a finding instead.
    """

    findings: list[Finding] = field(default_factory=list)
    unresolved_references: dict[str, dict[str, str]] = field(default_factory=dict)
    unresolved_lineage: dict[str, str] = field(default_factory=dict)
    upstream_stable_tables: dict[str, list[str]] = field(default_factory=dict)
    candidates: list[str] = field(default_factory=list)


def _table_dir(sql_dir: Path, table: str) -> Path:
    return sql_dir.joinpath(*table.split("."))


def _relevant_files(table_dir: Path) -> set[str]:
    return {
        path.name
        for path in table_dir.iterdir()
        if path.is_file() and (path.name in RELEVANT_FILES or is_query_part(path.name))
    }


def changed_tables(sql_dir: Path, base_sql_dir: Path) -> set[str]:
    """Return project.dataset.table for table directories added or changed since base.

    Only files that affect a table's columns or lineage are compared, so a change to
    only metadata.yaml isn't picked up. Removed tables aren't returned.
    """
    changed = set()
    for table_dir in sql_dir.glob("*/*/*"):
        if not table_dir.is_dir():
            continue
        files = _relevant_files(table_dir)
        if not files:
            continue
        relative = table_dir.relative_to(sql_dir)
        base_dir = base_sql_dir / relative
        base_files = _relevant_files(base_dir) if base_dir.is_dir() else set()
        if files != base_files or not all(
            filecmp.cmp(table_dir / name, base_dir / name, shallow=False)
            for name in files
        ):
            changed.add(".".join(relative.parts))
    return changed


def tables_from_paths(paths: Iterable[str], sql_dir: Path) -> set[str]:
    """Return project.dataset.table for the tables in or under the given paths.

    A path can be a file in a table directory, a table directory, or a project or
    dataset directory, in which case every table under it is returned.
    """
    root = sql_dir.resolve()
    tables = set()
    for path in map(Path, paths):
        path = path.resolve()
        if path.is_file():
            path = path.parent
        try:
            parts = path.relative_to(root).parts
        except ValueError:
            raise ValueError(f"{path} is not in {sql_dir}")
        if len(parts) >= 3:
            tables.add(".".join(parts[:3]))
        else:
            pattern = "/".join(["*"] * (3 - len(parts)))
            tables |= {
                ".".join(table_dir.relative_to(root).parts)
                for table_dir in path.glob(pattern)
                if table_dir.is_dir()
            }
    return tables


def id_columns(field_paths: Iterable[str]) -> set[str]:
    """Return the field paths that look like an id deletion requests can match."""
    return {
        path
        for path in field_paths
        if (leaf := path.rsplit(".", 1)[-1]).endswith(ID_COLUMN_SUFFIXES)
        or leaf in FXA_ID_COLUMNS
    }


def _has_client_id_column(field_paths: Iterable[str]) -> bool:
    return any(path.rsplit(".", 1)[-1].endswith(CLIENT_ID) for path in field_paths)


def _query_parts(table_dir: Path) -> list[Path]:
    """Return the files of a multipart query in order, if the table has one."""
    return sorted(path for path in table_dir.iterdir() if is_query_part(path.name))


def _expiration_days(table_dir: Path) -> Optional[float]:
    metadata_file = table_dir / METADATA_FILE
    if not metadata_file.is_file():
        return None
    try:
        metadata = yaml.safe_load(metadata_file.read_text()) or {}
    except yaml.YAMLError:
        return None
    partitioning = (metadata.get("bigquery") or {}).get("time_partitioning") or {}
    return partitioning.get("expiration_days")


def _is_stable(table: str) -> bool:
    parts = table.split(".")
    return len(parts) == 3 and parts[1].endswith("_stable")


def _normalize_reference(table: str) -> Optional[str]:
    """Return a table reference as project.dataset.table, or None to ignore it.

    External queries are ignored because they read from a database outside BigQuery,
    which has no deletion requests, so the lineage ends there.
    """
    if EXTERNAL_QUERY_PATTERN.search(table):
        return None
    parts = table.split(".")
    if len(parts) != 3 or "INFORMATION_SCHEMA" in parts:
        return None
    project, dataset, name = parts
    if project == USER_FACING_PROJECT:
        project = SHARED_PROD
    if dataset.endswith("_live"):
        dataset = dataset.removesuffix("_live") + "_stable"
    return f"{project}.{dataset}.{name}"


class StaticLineage:
    """Upstream tables found by parsing the SQL in a sql directory."""

    def __init__(self, sql_dir: Path):
        """Initialize with the sql directory to read queries from."""
        self.sql_dir = sql_dir
        self._references: dict[str, tuple[frozenset[str], Optional[str]]] = {}

    def direct_references(self, table: str) -> tuple[frozenset[str], Optional[str]]:
        """Return the tables a table reads from, or why they can't be determined.

        Views in the sql directory are followed, so the references are tables.
        """
        if table not in self._references:
            self._references[table] = self._direct_references(table)
        return self._references[table]

    def _direct_references(self, table: str) -> tuple[frozenset[str], Optional[str]]:
        table_dir = _table_dir(self.sql_dir, table)
        if not table_dir.is_dir():
            return frozenset(), "not in the sql directory"

        # the first of SQL_FILES that exists, or every part of a multipart query
        sql_files = next(
            ([table_dir / name] for name in SQL_FILES if (table_dir / name).is_file()),
            _query_parts(table_dir),
        )
        if sql_files:
            references = set()
            for sql_file in sql_files:
                if DECLARE_PATTERN.search(sql_file.read_text()):
                    return frozenset(), f"{sql_file.name} is a DECLARE script"
                try:
                    found = list(extract_table_references_without_views(sql_file))
                except Exception as e:
                    return frozenset(), f"{sql_file.name} could not be parsed: {e}"
                references |= {
                    normalized
                    for reference in found
                    if (normalized := _normalize_reference(reference))
                }
            return frozenset(references - {table}), None

        if (table_dir / PYTHON_QUERY_FILE).is_file():
            referenced: list[list[str]] = []
            metadata_file = table_dir / METADATA_FILE
            if metadata_file.is_file():
                try:
                    metadata = yaml.safe_load(metadata_file.read_text()) or {}
                except yaml.YAMLError as e:
                    return frozenset(), f"metadata.yaml could not be loaded: {e}"
                scheduling = (
                    metadata.get("scheduling") if isinstance(metadata, dict) else None
                ) or {}
                referenced = scheduling.get("referenced_tables") or []
            if not referenced:
                return frozenset(), "query.py without scheduling.referenced_tables"
            if not all(
                isinstance(reference, list) and len(reference) == 3
                for reference in referenced
            ):
                return frozenset(), (
                    "scheduling.referenced_tables has entries that aren't "
                    "[project, dataset, table]"
                )
            return (
                frozenset(
                    normalized
                    for reference in referenced
                    if (normalized := _normalize_reference(".".join(reference)))
                )
                - {table},
                None,
            )

        return frozenset(), "no SQL in the sql directory"

    def upstream_stable_tables(self, table: str) -> tuple[set[str], dict[str, str]]:
        """Return the stable tables upstream of a table, and tables that couldn't be followed.

        The second value maps each upstream table whose references couldn't be
        determined to the reason. Raises ValueError if the references of the table
        itself can't be determined, so check direct_references first.
        """
        _, reason = self.direct_references(table)
        if reason is not None:
            raise ValueError(f"references of {table} can't be determined: {reason}")
        stable_tables: set[str] = set()
        unresolved: dict[str, str] = {}
        seen = {table}
        to_visit = [table]
        while to_visit:
            current = to_visit.pop()
            references, reason = self.direct_references(current)
            if reason is not None:
                unresolved[current] = reason
                continue
            for reference in references - seen:
                seen.add(reference)
                if _is_stable(reference):
                    stable_tables.add(reference)
                else:
                    to_visit.append(reference)
        return stable_tables, unresolved


def _source_key(source: DeleteSource) -> tuple[str, str, str]:
    """Identify a source for comparisons, ignoring conditions.

    Configured sources often have conditions, and sources derived from lineage never
    do, so comparing whole DeleteSources would report every conditioned source as
    missing.
    """
    return (source.project, source.table, source.field)


def expected_sources(
    upstream_stable_tables: Mapping[str, Collection[str]],
    columns: Mapping[str, Collection[str]],
    sql_dir: Path,
    channel_to_app_name: Mapping[str, str],
    deletion_request_tables: Collection[str],
) -> dict[str, set[DeleteSource]]:
    """Return the deletion sources each table should have, based on its lineage.

    LEGACY_MOBILE_SOURCES are left out because they attach to anything downstream
    of the legacy mobile pings, most of which have no legacy id. Sources on a client
    id field are left out for tables without a client id column, e.g. usage
    reporting tables, which are shredded on usage_profile_id instead.
    """
    keys: dict[str, Collection[str]] = dict(upstream_stable_tables)
    # get_associated_deletions only adds an additional_deletion_requests_v1 source
    # when that table is one of its keys
    for table_dir in sql_dir.glob(
        f"{SHARED_PROD}/*/{ADDITIONAL_DELETION_REQUESTS_TABLE}"
    ):
        table = ".".join(table_dir.relative_to(sql_dir).parts)
        keys.setdefault(table, ())

    associated = get_associated_deletions(
        keys, channel_to_app_name, deletion_request_tables
    )
    expected = {}
    for table in upstream_stable_tables:
        has_client_id = _has_client_id_column(columns.get(table, ()))
        expected[table] = {
            source
            for source in associated[table]
            if _source_key(source) not in LEGACY_MOBILE_SOURCE_KEYS
            and (has_client_id or not source.field.endswith(CLIENT_ID))
        }
    return expected


def _has_other_query(table_dir: Path) -> bool:
    """Return whether the table is written by a query other than query.sql."""
    return bool(_query_parts(table_dir)) or any(
        (table_dir / name).is_file() for name in QUERY_FILES - {QUERY_FILE}
    )


def _unresolved(table: str, reason: str) -> Finding:
    return Finding(
        kind=FindingKind.UNRESOLVED_TABLE,
        table=table,
        message=f"Columns couldn't be determined ({reason}), so the shredder config "
        "wasn't checked.",
    )


def _unresolved_lineage(table: str, reason: str) -> Finding:
    message = (
        f"The tables it reads from couldn't be determined ({reason}), so the "
        "deletion sources it needs weren't checked. Add a `DELETE_TARGETS` entry in "
        f"{CONFIG_LINK}, or add the table to `NOT_SHREDDED` with the reason it "
        "doesn't need to be shredded."
    )
    if reason.startswith("query.py"):
        message += (
            " Listing its upstream tables in `scheduling.referenced_tables` in "
            "metadata.yaml also lets this check work out its sources."
        )
    return Finding(kind=FindingKind.UNRESOLVED_TABLE, table=table, message=message)


def _not_shredded(table: str, sources: list[DeleteSource]) -> Finding:
    return Finding(
        kind=FindingKind.NOT_SHREDDED,
        table=table,
        message="Reads from tables with deletion requests, but has no shredder "
        f"config. Add a `DELETE_TARGETS` entry in {CONFIG_LINK} with these sources, "
        "or add the table to `NOT_SHREDDED` with the reason it doesn't need to be "
        "shredded:",
        missing_sources=sources,
    )


def _missing_sources(
    table: str, sources: list[DeleteSource], in_delete_targets: bool
) -> Finding:
    if in_delete_targets:
        message = (
            "Add these sources of the tables it reads from to its `DELETE_TARGETS` "
            f"entry in {CONFIG_LINK}:"
        )
    else:
        message = (
            "Glean auto-discovery doesn't cover these sources of the tables it reads "
            f"from. Add a `DELETE_TARGETS` entry in {CONFIG_LINK} with every source "
            "the table needs, including these:"
        )
    return Finding(
        kind=FindingKind.MISSING_SOURCES,
        table=table,
        message=message,
        missing_sources=sources,
    )


def _uncovered_id_columns(
    table: str, columns: list[str], deleted_fields: Collection[str]
) -> Finding:
    return Finding(
        kind=FindingKind.UNCOVERED_ID_COLUMN,
        table=table,
        message=", ".join(f"`{column}`" for column in columns)
        + ". Glean auto-discovery only deletes rows matching "
        + ", ".join(f"`{name}`" for name in sorted(deleted_fields))
        + ". If these ids need to be deleted too, add a `DELETE_TARGETS` entry in "
        f"{CONFIG_LINK} for them.",
    )


def _resolve_columns(
    tables: Collection[str], sql_dir: Path
) -> tuple[dict[str, frozenset[str]], list[Finding]]:
    """Return the columns of each table, and a finding for each table without any.

    Columns come from schema.yaml, or from a dry run of query.sql when there's no
    usable schema.yaml. Directories that aren't tables are left out of both, and so
    are tables without a schema.yaml that are written by something outside the repo.
    """
    columns: dict[str, frozenset[str]] = {}
    findings: list[Finding] = []
    to_dry_run: list[tuple[str, str]] = []
    for table in sorted(tables):
        table_dir = _table_dir(sql_dir, table)
        if not table_dir.is_dir() or not is_table_dir(table_dir):
            continue
        paths, reason = schema_field_paths(table_dir, sql_dir)
        if reason is None:
            columns[table] = paths
        elif (table_dir / QUERY_FILE).is_file():
            to_dry_run.append((table, reason))
        elif _has_other_query(table_dir):
            findings.append(_unresolved(table, f"{reason}, no {QUERY_FILE}"))
    dry_run_results = dry_run_field_paths(
        [_table_dir(sql_dir, table) / QUERY_FILE for table, _ in to_dry_run], sql_dir
    )
    for (table, reason), (paths, error) in zip(to_dry_run, dry_run_results):
        if error is None:
            columns[table] = paths
        else:
            findings.append(_unresolved(table, f"{reason}, {error}"))
    return columns, findings


@dataclass
class ConfiguredTargets:
    """The shredder config of each table, from DELETE_TARGETS and Glean auto-discovery.

    Fields and sources are combined per table (project.dataset.table) across all of
    its targets, so a source attached to the wrong field of a target still counts as
    configured. delete_target_tables are the tables with a DELETE_TARGETS entry. The
    other tables are only covered by auto-discovery.
    """

    fields: dict[str, set[str]]
    source_keys: dict[str, set[tuple[str, str, str]]]
    delete_target_tables: set[str]


def _configured_targets(
    glean_targets: DeleteIndex,
    channel_to_app_name: Mapping[str, str],
    deletion_request_tables: Collection[str],
) -> ConfiguredTargets:
    app_channels = app_name_to_channels(channel_to_app_name)
    fields: dict[str, set[str]] = defaultdict(set)
    source_keys: dict[str, set[tuple[str, str, str]]] = defaultdict(set)
    for target, sources in (*DELETE_TARGETS.items(), *glean_targets.items()):
        table = f"{target.project}.{target.table}"
        fields[table] |= set(target.fields)
        source_keys[table] |= {
            _source_key(source)
            for source in expand_sources(sources, app_channels, deletion_request_tables)
        }
    return ConfiguredTargets(
        fields=dict(fields),
        source_keys=dict(source_keys),
        delete_target_tables={
            f"{target.project}.{target.table}" for target in DELETE_TARGETS
        },
    )


def _table_findings(
    table: str,
    expected: Collection[DeleteSource],
    columns: Collection[str],
    configured: ConfiguredTargets,
) -> list[Finding]:
    """Return the findings for a candidate, given the sources its lineage expects."""
    sources = sorted(expected, key=_source_key)
    if table not in configured.fields:
        return [_not_shredded(table, sources)] if sources else []

    findings = []
    in_delete_targets = table in configured.delete_target_tables
    missing = [
        source
        for source in sources
        if _source_key(source) not in configured.source_keys[table]
    ]
    if missing:
        findings.append(_missing_sources(table, missing, in_delete_targets))

    # Auto-discovery only deletes on the one field it picks, so other top-level
    # client id columns may have ids that need their own target
    if not in_delete_targets:
        uncovered = sorted(
            column
            for column in columns
            if "." not in column
            and column.endswith(CLIENT_ID)
            and column != CLIENT_ID
            and column not in configured.fields[table]
            and column not in EXTRA_ID_COLUMNS_NOT_SHREDDED
            and not column.endswith(GA_CLIENT_ID_SUFFIX)
        )
        if uncovered:
            findings.append(
                _uncovered_id_columns(table, uncovered, configured.fields[table])
            )
    return findings


def check_tables(
    tables: Collection[str],
    sql_dir: Path,
    schemas: Optional[Collection[SchemaFile]] = None,
    channel_to_app_name: Optional[Mapping[str, str]] = None,
) -> CheckResult:
    """Check the shredder config of the given tables (project.dataset.table).

    Tables without a usable schema.yaml are dry run to get their columns, which
    needs dry run access. schemas defaults to get_stable_table_schemas() and
    channel_to_app_name to the probeinfo app listing. Neither is loaded if none of
    the tables have id columns.
    """
    result = CheckResult()
    columns, result.findings = _resolve_columns(tables, sql_dir)
    result.candidates = sorted(
        table
        for table, paths in columns.items()
        if id_columns(paths)
        and table not in NOT_SHREDDED
        and (
            (days := _expiration_days(_table_dir(sql_dir, table))) is None
            or days > MAX_UNSHREDDED_EXPIRATION_DAYS
        )
    )
    if not result.candidates:
        return result

    if schemas is None:
        schemas = get_stable_table_schemas()
    if channel_to_app_name is None:
        channel_to_app_name = get_glean_app_id_to_app_name_mapping()
    deletion_request_tables = {
        schema.stable_table
        for schema in schemas
        if schema.bq_table == GLEAN_DELETION_REQUEST_TABLE
    }

    glean_targets = find_glean_targets_offline(
        sql_dir,
        schemas=schemas,
        channel_to_app_name=channel_to_app_name,
        # so tables that were dry run above aren't dry run again
        known_field_paths=columns,
    ).targets
    configured = _configured_targets(
        glean_targets, channel_to_app_name, deletion_request_tables
    )

    lineage = StaticLineage(sql_dir)
    upstream: dict[str, set[str]] = {}
    for table in result.candidates:
        _, reason = lineage.direct_references(table)
        if reason is None:
            upstream[table], unresolved = lineage.upstream_stable_tables(table)
            result.upstream_stable_tables[table] = sorted(upstream[table])
            if unresolved:
                result.unresolved_references[table] = unresolved
        elif table in configured.fields:
            # configured, but its sources can't be checked
            result.unresolved_lineage[table] = reason
        else:
            result.findings.append(_unresolved_lineage(table, reason))

    expected = expected_sources(
        upstream, columns, sql_dir, channel_to_app_name, deletion_request_tables
    )
    for table, sources in expected.items():
        result.findings += _table_findings(table, sources, columns[table], configured)

    result.findings.sort(key=lambda finding: (finding.table, finding.kind.value))
    return result


def _format_source(source: DeleteSource) -> str:
    table = source.table
    if source.project != SHARED_PROD:
        table = f"{source.project}.{table}"
    return f"`{table}` on `{source.field}`"


def format_markdown(result: CheckResult) -> str:
    """Return the result as markdown for a step summary or PR comment."""
    lines = ["## Shredder config check", ""]
    tables_with_findings = sorted({finding.table for finding in result.findings})
    candidates = set(result.candidates)
    checked_with_findings = sum(table in candidates for table in tables_with_findings)
    # tables whose columns couldn't be determined, so they aren't candidates
    unchecked = len(tables_with_findings) - checked_with_findings
    summary = (
        f"{len(result.candidates)} table(s) with id columns checked, "
        f"{checked_with_findings} with findings."
    )
    if unchecked:
        summary += (
            f" {unchecked} more table(s) couldn't be checked because their columns "
            "couldn't be determined."
        )
    lines.append(
        f"{summary} Tables downstream of these aren't checked, and neither are "
        "changes to only `config.py` or `metadata.yaml`."
    )

    by_table: dict[str, list[Finding]] = defaultdict(list)
    for finding in result.findings:
        by_table[finding.table].append(finding)
    for table in tables_with_findings:
        lines += ["", f"### `{table}`", ""]
        for finding in by_table[table]:
            lines.append(f"- {finding.kind.value.capitalize()}: {finding.message}")
            for source in finding.missing_sources:
                lines.append(f"  - {_format_source(source)}")
        upstream = result.upstream_stable_tables.get(table)
        if upstream:
            lines += [
                "",
                "<details><summary>Upstream stable tables</summary>",
                "",
                *(f"- `{stable_table}`" for stable_table in upstream),
                "",
                "</details>",
            ]

    unresolved_tables = sorted(
        {*result.unresolved_lineage, *result.unresolved_references}
    )
    if unresolved_tables:
        lines += [
            "",
            "### Unresolved references",
            "",
            "The tables these checked tables read from couldn't all be followed, so "
            "any deletion sources upstream of the listed tables weren't considered.",
            "",
        ]
        for table in unresolved_tables:
            if table in result.unresolved_lineage:
                reason = result.unresolved_lineage[table]
                lines.append(f"- `{table}`: its own SQL ({reason})")
            references = result.unresolved_references.get(table, {})
            for reference, reason in sorted(references.items()):
                lines.append(f"- `{table}`: `{reference}` ({reason})")
    return "\n".join(lines) + "\n"


def format_json(result: CheckResult) -> str:
    """Return the result as JSON."""
    return json.dumps(
        {
            "candidates": result.candidates,
            "findings": [
                {
                    "kind": finding.kind.value,
                    "table": finding.table,
                    "message": finding.message,
                    "missing_sources": [
                        {
                            "project": source.project,
                            "table": source.table,
                            "field": source.field,
                        }
                        for source in finding.missing_sources
                    ],
                }
                for finding in result.findings
            ],
            "unresolved_references": result.unresolved_references,
            "unresolved_lineage": result.unresolved_lineage,
            "upstream_stable_tables": result.upstream_stable_tables,
        },
        indent=2,
    )
