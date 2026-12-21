"""Flag risky data flows in SQL queries.

Detects when a query reads *sensitive* (restricted / narrowly workgroup-gated)
data and writes it to a *more broadly readable* destination.

Only handles SQL (`query.sql`); `query.py` builds table names dynamically and
can't be resolved statically.
"""

import logging
import os
import re
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Set, Tuple

import pathspec

from bigquery_etl.config import ConfigLoader
from bigquery_etl.dependency import extract_table_references
from bigquery_etl.metadata.parse_metadata import (
    DATASET_METADATA_FILE,
    METADATA_FILE,
    DatasetMetadata,
    Metadata,
)
from bigquery_etl.util.common import render

logger = logging.getLogger(__name__)

# a parsed CODEOWNERS entry: a compiled matcher and the owners for that pattern
CodeownersEntry = Tuple[pathspec.PathSpec, List[str]]


def _config(key: str, default):
    """Read a `sensitivity.<key>` value from bqetl_project.yaml, or `default`."""
    value = ConfigLoader.get("sensitivity", key, fallback=None)
    return value if value is not None else default


# roles that grant the ability to read row-level data (dataEditor/dataOwner also
# confer read, so they count as readers even though they're rare here)
READ_ROLES = set(
    _config(
        "read_roles",
        [
            "roles/bigquery.dataViewer",
            "roles/bigquery.dataEditor",
            "roles/bigquery.dataOwner",
        ],
    )
)
# the org-wide "everyone with confidential access" reader; anything scoped only
# to this (or broader) is not considered sensitive
BROAD_READERS = set(
    _config("broad_readers", ["workgroup:mozilla-confidential/data-viewers"])
)
# projects whose datasets are public/non-sensitive and safe to read from.
# mozfun is the shared public UDF library; every other unresolved source is
# treated as sensitive (can't be verified) rather than skipped.
SAFE_PROJECTS = set(_config("safe_projects", ["mozfun"]))
# stable/live dataset suffixes: unless listed in `gated_datasets`, a stable/live
# dataset in an ingestion project is granted the broad default and treated as
# non-sensitive.
INGESTION_SUFFIXES = tuple(_config("ingestion_suffixes", ["_stable", "_live"]))
# CODEOWNERS file used to decide whether a flagged flow is already owned/reviewed.
CODEOWNERS_FILE = _config("codeowners_file", "CODEOWNERS")
# version suffix on stable/live table names (e.g. main_v5); gated_datasets keys
# tables by the version-stripped doctype.
_VERSION_RE = re.compile(r"_v[0-9]+$")


def load_gated_datasets() -> Dict[str, Dict]:
    """Load the `sensitivity.gated_datasets` map (keyed by project, then dataset).

    Every entry is expected to set `default` (enforced by a test on the project
    config); a missing key is read as `default: []`, readable by nobody.
    """
    return ConfigLoader.get("sensitivity", "gated_datasets", fallback={}) or {}


def gated_readers(
    gated: Dict[str, Dict], project: str, dataset: str, table: str
) -> Optional[Set[str]]:
    """Resolve a gated dataset/table's dataViewer members, or None if unlisted.

    Table-level entries (keyed by version-stripped doctype) override the dataset
    `default`; a listed dataset with no matching table falls back to `default`.
    """
    entry = (gated.get(project) or {}).get(dataset)
    if entry is None:
        return None
    tables = entry.get("tables") or {}
    doctype = _VERSION_RE.sub("", table)
    members = tables.get(doctype, tables.get(table, entry.get("default", [])))
    return set(members)


def _narrow_stable_readers(
    project_gated: Dict[str, Dict], family: str
) -> Optional[Set[str]]:
    """Readers of `{family}_stable` if narrower than broad, else None."""
    stable = f"{family}_stable"
    if stable not in project_gated:
        return None
    # an entry with no body parses to None, read it as `default: []`
    readers = set((project_gated[stable] or {}).get("default", []))
    if readers and readers <= BROAD_READERS:
        return None
    return readers


def is_gated_family(
    project: str, family: str, gated: Optional[Dict[str, Dict]] = None
) -> bool:
    """Whether `{family}_stable` is readable by less than the broad default.

    The glean_usage generator uses this to keep gated app datasets out of
    cross-app tables, which are written to broadly readable datasets.

    Only the dataset `default` is checked, not table-level entries. A broad app with
    individually gated pings (e.g. firefox_desktop microsurvey) is still included, so
    those pings must be kept out of cross-app tables some other way, currently
    `generate.glean_usage.events_monitoring.skip_pings`. The sensitivity CI check
    only runs on checked-in queries, so it won't catch this in generated SQL.
    """
    gated = load_gated_datasets() if gated is None else gated
    return _narrow_stable_readers(gated.get(project) or {}, family) is not None


def restricted_dataset_acl(
    project: str,
    dataset: str,
    dataset_families: Iterable[str],
    base_acl: str,
    gated: Optional[Dict[str, Dict]] = None,
) -> Optional[Tuple[str, List[Dict]]]:
    """Return (dataset_base_acl, workgroup_access) for a dataset on gated data.

    An explicit `gated_datasets` entry for `dataset` takes priority. Otherwise readers are
    the intersection of the narrow `{family}_stable` defaults; broad (moz-confidential) and
    unlisted stable datasets are ignored. Returns None for the broad default.
    Raises ValueError if the narrow workgroups have no readers in common (also checked by tests).
    """
    gated = load_gated_datasets() if gated is None else gated
    project_gated = gated.get(project) or {}
    readers: Optional[Set[str]] = None
    if dataset in project_gated:
        readers = set((project_gated[dataset] or {}).get("default", []))
    else:
        narrow: Dict[str, Set[str]] = {}
        for family in dataset_families:
            family_readers = _narrow_stable_readers(project_gated, family)
            # broad rows mixed in are fine for the narrow workgroup, since its
            # membership is granted explicitly
            if family_readers is None:
                continue
            narrow[family] = family_readers
            readers = family_readers if readers is None else readers & family_readers
        # a stable dataset readable by nobody legitimately yields nobody, but
        # disjoint workgroups do not
        if readers == set() and all(narrow.values()):
            raise ValueError(
                f"{project}.{dataset} reads stable datasets gated to workgroups"
                f" with no readers in common ({sorted(narrow)}); add an explicit"
                f" sensitivity.gated_datasets entry for {dataset}"
            )

    # non-null but empty readers means nobody, so it's restricted even though set() <= broad
    if readers is None or (readers and readers <= BROAD_READERS):
        return None
    workgroup_access = (
        [{"role": "roles/bigquery.dataViewer", "members": sorted(readers)}]
        if readers
        else []
    )
    return f"{base_acl}_restricted", workgroup_access


class DatasetAccess:
    """Effective read access for a dataset, from its dataset_metadata.yaml."""

    def __init__(self, readers: Set[str], base_acl: str):
        """Hold a dataset's read-role members and its base ACL archetype."""
        self.readers = readers
        self.base_acl = base_acl

    @property
    def sensitive(self) -> bool:
        """Restricted base ACL, no authorized readers, or a non-broad workgroup."""
        if "restricted" in self.base_acl:
            return True
        if not self.readers:
            # empty readers == nobody authorized, strictly narrower than broad
            # (note: `set() <= BROAD_READERS` is True, so this must be explicit)
            return True
        return not self.readers <= BROAD_READERS


def dataset_access(sql_dir: str, project: str, dataset: str) -> Optional[DatasetAccess]:
    """Resolve a dataset's effective read access, or None if unresolved."""
    metadata_path = Path(sql_dir) / project / dataset / DATASET_METADATA_FILE
    if not metadata_path.exists():
        return None
    try:
        metadata = DatasetMetadata.from_file(metadata_path)
    except Exception:
        return None
    readers: Set[str] = set()
    for entry in metadata.workgroup_access or []:
        if entry.get("role") in READ_ROLES:
            readers.update(entry.get("members", []))
    return DatasetAccess(readers=readers, base_acl=metadata.dataset_base_acl or "")


def table_readers(sql_dir: str, project: str, dataset: str, table: str) -> Set[str]:
    """Read-role members granted at the table level.

    A table's own metadata.yaml `workgroup_access` only widens the dataset's
    grant, so these are unioned into the table's effective readers.
    """
    metadata_path = Path(sql_dir) / project / dataset / table / METADATA_FILE
    if not metadata_path.exists():
        return set()
    try:
        metadata = Metadata.from_file(metadata_path)
    except Exception:
        return set()
    readers: Set[str] = set()
    for entry in metadata.workgroup_access or []:
        if entry.role in READ_ROLES:
            readers.update(entry.members)
    return readers


def effective_access(
    sql_dir: str, project: str, dataset: str, table: str
) -> Optional[DatasetAccess]:
    """Dataset access widened by the table's own workgroup_access."""
    da = dataset_access(sql_dir, project, dataset)
    if da is None:
        return None
    return DatasetAccess(
        readers=da.readers | table_readers(sql_dir, project, dataset, table),
        base_acl=da.base_acl,
    )


def source_access(
    sql_dir: str,
    project: str,
    dataset: str,
    table: str,
    gated: Dict[str, Dict],
) -> Optional[DatasetAccess]:
    """Resolve a source table's effective read access.

    Resolution order:
      1. `gated_datasets` config: authoritative for ingestion (stable/live)
         ACLs, which have no dataset_metadata.yaml in this repo.
      2. in-repo dataset_metadata.yaml (derived/view datasets).
      3. an unlisted stable/live dataset in an ingestion project (a project keyed
         in `gated_datasets`): granted the broad default, so non-sensitive.
      4. None: genuinely unresolved (caller treats as sensitive).
    """
    readers = gated_readers(gated, project, dataset, table)
    if readers is not None:
        return DatasetAccess(readers=readers, base_acl="gated")

    da = effective_access(sql_dir, project, dataset, table)
    if da is not None:
        return da

    if project in gated and dataset.endswith(INGESTION_SUFFIXES):
        return DatasetAccess(readers=set(BROAD_READERS), base_acl="ingestion")

    return None


def _resolve_ref(ref: str, default_project: str) -> Optional[Tuple[str, str, str]]:
    """Return (project, dataset, table) for a table ref, or None if unusable."""
    parts = ref.split(".")
    if len(parts) == 3:
        project, dataset, table = parts
    elif len(parts) == 2:
        project, dataset, table = default_project, parts[0], parts[1]
    else:
        return None
    if dataset == "INFORMATION_SCHEMA":
        return None  # query/job metadata, not a data source
    return project, dataset, table


def load_codeowners(codeowners_file: str) -> List[CodeownersEntry]:
    """Parse CODEOWNERS into ordered (compiled matcher, owners) entries.

    The matcher is compiled once here rather than per path so that checking many
    query files against the same patterns stays cheap.
    """
    entries: List[CodeownersEntry] = []
    for line in Path(codeowners_file).read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        pattern, *owners = line.split()
        spec = pathspec.PathSpec.from_lines("gitwildmatch", [pattern])
        entries.append((spec, owners))
    return entries


def path_owners(rel_path: str, entries: List[CodeownersEntry]) -> List[str]:
    """Owners for a repo-relative path, honoring CODEOWNERS last-match-wins."""
    owners: List[str] = []
    for spec, pattern_owners in entries:
        if spec.match_file(rel_path):
            owners = pattern_owners
    return owners


def check_query(
    query_file: str,
    sql_dir: str,
    codeowners: Optional[List[CodeownersEntry]] = None,
    gated_datasets: Optional[Dict[str, Dict]] = None,
) -> List[Dict]:
    """Flag sensitive-source -> broader-destination flows for one query.sql.

    Returns one finding per sensitive source whose readers don't already cover
    the destination's readers (i.e. the write widens access). When `codeowners`
    is given, each finding records whether the query path is owned (i.e. review
    is required).

    A query whose destination access can't be resolved, or that can't be
    rendered/parsed, is logged and skipped (returns []) — visible rather than
    silently passing, since an un-analyzable query is exactly what a reviewer
    should hear about for a guardrail.
    """
    query_file_path = Path(query_file)
    dest_table = query_file_path.parent.name
    dest_dataset = query_file_path.parent.parent.name
    dest_project = query_file_path.parent.parent.parent.name
    dest = effective_access(sql_dir, dest_project, dest_dataset, dest_table)
    if dest is None:
        logger.warning(
            "%s: destination %s.%s has no resolvable dataset_metadata.yaml; "
            "skipping sensitivity analysis",
            query_file_path,
            dest_project,
            dest_dataset,
        )
        return []

    # query.sql is a Jinja template; render before parsing
    try:
        sql = render(query_file_path.name, template_folder=query_file_path.parent)
        refs = extract_table_references(sql)
    except Exception as exc:
        logger.warning(
            "%s: could not render/parse for sensitivity analysis (%s); skipping",
            query_file_path,
            exc,
        )
        return []

    owners = (
        path_owners(os.path.relpath(query_file_path), codeowners)
        if codeowners is not None
        else None
    )
    gated = load_gated_datasets() if gated_datasets is None else gated_datasets

    findings: List[Dict] = []
    for ref in refs:
        resolved = _resolve_ref(ref, dest_project)
        if resolved is None:
            continue
        src_project, src_dataset, src_table = resolved
        if src_project in SAFE_PROJECTS:
            continue  # mozfun etc.: public, safe to read
        if (src_project, src_dataset) == (dest_project, dest_dataset):
            continue  # self-reference
        src = source_access(sql_dir, src_project, src_dataset, src_table, gated)
        if src is None:
            # unresolved and not a known-safe project (e.g. other-project refs):
            # can't verify its access, so treat it as sensitive.
            src_readers: Set[str] = set()
            src_base_acl = "unresolved (treated as sensitive)"
        elif src.sensitive:
            src_readers = src.readers
            src_base_acl = src.base_acl
        else:
            continue  # resolved and not sensitive
        # readers the destination grants that the source does not authorize
        widened = dest.readers - src_readers
        if widened:
            findings.append(
                {
                    "query_path": str(query_file_path),
                    "query": f"{dest_project}.{dest_dataset}",
                    "source": f"{src_project}.{src_dataset}",
                    "source_readers": sorted(src_readers),
                    "source_base_acl": src_base_acl,
                    "destination_readers": sorted(dest.readers),
                    "extra_readers": sorted(widened),
                    "owners": owners,
                    # gated == a reviewer is required for this path
                    "gated": bool(owners) if owners is not None else None,
                }
            )
    return findings


def check_paths(
    paths: List[str],
    sql_dir: str,
    codeowners_file: Optional[str] = None,
) -> List[Dict]:
    """Run check_query over query.sql files under the given paths."""
    codeowners = load_codeowners(codeowners_file) if codeowners_file else None
    findings: List[Dict] = []
    for p in paths:
        path = Path(p)
        if path.name == "query.sql":
            query_files = [path]
        elif path.is_dir():
            query_files = sorted(path.rglob("query.sql"))
        else:
            continue  # non-SQL artifact (e.g. query.py)
        for query_file_path in query_files:
            findings.extend(check_query(str(query_file_path), sql_dir, codeowners))
    return findings


def format_findings(findings: List[Dict]) -> str:
    """Human-readable advisory, one block per source -> destination pair."""
    pairs: Dict[Tuple[str, str], Dict] = {}
    for f in findings:
        pairs.setdefault((f["source"], f["query"]), f)
    lines = []
    for (source, dest), f in sorted(pairs.items()):
        gate = (
            "needs Data Platform (@mozilla/dataplatform-developers-wg) review"
            if not f["gated"]
            else f"already reviewed by {', '.join(f['owners'])}"
        )
        lines.append(
            f"- {source} ({f['source_base_acl'] or 'gated'}) -> {dest}\n"
            f"    grants read to {', '.join(f['extra_readers'])} "
            f"not authorized on the source\n"
            f"    {gate}"
        )
    return "\n".join(lines)
