"""BigQuery ETL."""

import warnings

import sqlparse.engine.grouping

# Ignore annoying warnings from Google code (https://github.com/googleapis/google-cloud-python/issues/13974).
# TODO: Remove this filter when that Google Python SDK issue is resolved (or maybe once setuptools v81 is released).
warnings.filterwarnings("ignore", "pkg_resources is deprecated as an API")

# sqlparse >= 0.6 caps grouping at 10,000 tokens to protect against DoS from untrusted
# input. We only parse our own SQL, and some generated queries exceed that limit.
sqlparse.engine.grouping.MAX_GROUPING_TOKENS = None  # type: ignore[assignment]
