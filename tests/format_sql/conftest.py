"""PyTest plugin for running sql tests."""

import os

import pytest

from bigquery_etl.format_sql.formatter import reformat


def pytest_configure(config):
    """Register a custom marker."""
    config.addinivalue_line("markers", "format_sql: mark format_sql tests.")


def pytest_collect_file(parent, file_path):
    """Collect format_sql tests."""
    if file_path.name == "expect.sql":
        return FormatTest.from_parent(parent, path=file_path)


class FormatTest(pytest.Item, pytest.File):
    """Test a SQL query."""

    def __init__(self, *, parent, path, fspath=None, **kw):
        """Initialize."""
        # Item and File share a constructor here: the first positional argument
        # is the legacy fspath, so pass None and give the pathlib path instead.
        super().__init__(None, parent, path=path, **kw)
        self._nodeid += "::FORMAT_SQL"
        self.add_marker("format_sql")

    def reportinfo(self):
        """Append path to report title."""
        return super().reportinfo()[:2] + (os.path.relpath(self.path, os.getcwd()),)

    def _prunetraceback(self, excinfo):
        """Prune traceback to runtest method."""
        traceback = excinfo.traceback
        ntraceback = traceback.cut(path=__file__)
        excinfo.traceback = ntraceback.filter()

    def runtest(self):
        """Run."""
        with open(self.path) as fp:
            expect = fp.read()
        try:
            with open(self.path.parent / "input.sql") as fp:
                query = fp.read()
        except FileNotFoundError:
            query = expect
        assert reformat(query) + "\n" == expect

    def collect(self):
        """Collect files to test."""
        return super().collect()
