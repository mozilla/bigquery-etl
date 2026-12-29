"""Tests for ParallelTopologicalSorter, using real worker processes."""

import json
import os
import sys
from functools import partial
from pathlib import Path

from bigquery_etl.util.parallel_topological_sorter import ParallelTopologicalSorter

DEPENDENCIES = {"c": {"a", "b"}, "b": {"a"}, "a": set(), "d": set()}

# Set at runtime by the test; workers only see the new value if they inherit parent state.
RUNTIME_STATE = {"value": "unset"}


def _record(item, followup_queue, out_dir):
    """Record which items were done before this one, and the worker's runtime state."""
    seen = sorted(os.listdir(out_dir))
    (Path(out_dir) / item).write_text(
        json.dumps({"seen": seen, "state": RUNTIME_STATE["value"], "pid": os.getpid()})
    )


def test_map(tmp_path, monkeypatch):
    # Impersonation is set up at runtime in the parent; forkserver workers would miss it.
    monkeypatch.setitem(RUNTIME_STATE, "value", "set-at-runtime")

    ParallelTopologicalSorter(DEPENDENCIES, parallelism=3).map(
        partial(_record, out_dir=str(tmp_path))
    )
    records = {
        item: json.loads((tmp_path / item).read_text()) for item in os.listdir(tmp_path)
    }

    assert set(records) == set(DEPENDENCIES)
    for item, deps in DEPENDENCIES.items():
        assert deps <= set(records[item]["seen"])
    assert os.getpid() not in {record["pid"] for record in records.values()}
    # fork is only forced on Linux, so only there do workers inherit runtime state
    if sys.platform == "linux":
        assert {record["state"] for record in records.values()} == {"set-at-runtime"}
