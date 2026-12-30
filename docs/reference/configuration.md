# Configuration

The behaviour of `bqetl` can be configured via the `bqetl_project.yaml` file. This file, for example, specifies the queries that should be skipped during dryrun, views that should not be published and contains various other configurations.

The general structure of `bqetl_project.yaml` is as follows:

```yaml
default:
  project: moz-fx-data-shared-prod
  sql_dir: sql/
  test_project: moz-fx-data-integration-tests
  non_user_facing_dataset_suffixes:
  - _derived
  - _external
  # - ...
  backfill_project: moz-fx-data-backfill
  public_project: mozilla-public-data
  # - ...

dry_run:
  function: https://us-central1-moz-fx-data-shared-prod.cloudfunctions.net/dryrun
  # function_accounts: service accounts used for dry runs
  cache_ttl_seconds: 900  # dry run results are cached for 15 minutes
  skip:
  - sql/moz-fx-data-shared-prod/account_ecosystem_derived/desktop_clients_daily_v1/query.sql
  - sql/**/braze_external*/**/query.sql
  # - ...

view:
  validation:
    skip:
    - sql/moz-fx-data-test-project/test/simple_view/view.sql
    - sql/moz-fx-data-shared-prod/**/client_deduplication/view.sql
    # - ...
  publish:
    skip:
    - activity_stream/tile_id_types/view.sql
    - pocket/pocket_reach_mau/view.sql
    # - ...

schema:
  skip_update:
  - sql/moz-fx-data-shared-prod/mozilla_vpn_derived/users_v1/schema.yaml
  # - ...
  skip_prefixes:
  - pioneer
  - rally

routine:
  publish:
    skip:
    - sql/moz-fx-data-shared-prod/udf/main_summary_scalars/udf.sql

format:
  skip:
  - bigquery_etl/glam/templates/*.sql
  - sql/moz-fx-data-shared-prod/telemetry/fenix_events_v1/view.sql
  - stored_procedures/safe_crc32_uuid.sql
  # - ...

coding_agents:
  # advisory guardrail for the --target that coding agents may use
  dev_project_allowlist:
  - moz-fx-data-proto

monitoring:
  # Bigeye settings: bigeye_conn_id, bigeye_workspaces, stable_tables_monitoring
  default_bigeye_workspace: 463
```

## Accessing configurations

`ConfigLoader` can be used in the bigquery_etl tooling codebase to access configuration parameters. `bqetl_project.yaml` is automatically loaded in `ConfigLoader` and parameters can be accessed via a `get()` method:

```python
from bigquery_etl.config import ConfigLoader

skipped_formatting = cfg.get("format", "skip", fallback=[])
dry_run_function = cfg.get("dry_run", "function", fallback=None)
schema_config_dict = cfg.get("schema")
```

The `ConfigLoader.get()` method allows multiple string parameters to reference a configuration value that is stored in a  nested structure. A `fallback` value can be optionally provided in case the configuration parameter is not set.

More than one `bqetl_project.yaml` can be loaded: the repo-root file, plus the nearest `bqetl_project.yaml` found walking up from the current working directory when running outside the repo root (for example in `private-bigquery-etl`). Dictionaries are merged recursively, lists are extended without duplicates and scalar values from the later file override earlier ones.

## Adding configuration parameters

New configuration parameters can simply be added to `bqetl_project.yaml`. `ConfigLoader.get()` allows for these new parameters simply to be referenced without needing to be changed or updated.
