# bqetl CLI

The `bqetl` command-line tool aims to simplify working with the bigquery-etl repository by supporting common workflows, such as creating, validating and scheduling queries or adding new UDFs.

Running some commands, for example to create or query tables, will [require Mozilla GCP access](https://docs.telemetry.mozilla.org/cookbooks/bigquery/access.html#bigquery-access-request). Coding agents are further restricted to allow-listed dev `--target` environments, impersonating the shared sandbox service account (`bq-dev-sandbox@moz-fx-data-proto.iam.gserviceaccount.com`, impersonable by members of the `dataplatform/developers` workgroup), as enforced via IAM (`--no-impersonate` is refused for coding agents on write, deploy and backfill commands); see [AGENTS.md](https://github.com/mozilla/bigquery-etl/blob/main/AGENTS.md) and the [development workflows cookbook](https://github.com/mozilla/bigquery-etl/blob/main/docs/cookbooks/development_workflows.md) for details on the target-based dev environment.

## Installation

Follow the [Quick Start](https://github.com/mozilla/bigquery-etl#quick-start) to set up bigquery-etl and the bqetl CLI.

## Configuration

`bqetl` can be configured via the `bqetl_project.yaml` file. See [Configuration](https://mozilla.github.io/bigquery-etl/reference/configuration/) to find available configuration options.

Targets for dev environments are configured in `bqetl_targets.yaml`. `bqetl target clean --target <target>` removes target deployments; it requires `--target` and at least one of `--older-than`, `--branch`, `--run-id` or `--all`, supports `--dry-run` and `--yes`, and is blocked for coding agents.

## Commands

The top-level `bqetl` command also accepts these global options for the target-based dev environment:

- `--target`: target environment from `bqetl_targets.yaml`; overrides the `BQETL_TARGET` environment variable and `default_target`
- `--no-target`: ignore the default target
- `--no-impersonate`: use your own credentials instead of impersonating the target's service account
- `--run-id`: rendered into target templates as `{{ run_id }}`; defaults to `$BQETL_RUN_ID`

To list all available commands in the bqetl CLI:

```bash
$ ./bqetl

Usage: bqetl [OPTIONS] COMMAND [ARGS]...

  CLI tools for working with bigquery-etl.

Options:
  --version  Show the version and exit.
  --help     Show this message and exit.

Commands:
  alchemer    Commands for importing alchemer data.
  dag         Commands for managing DAGs.
  dependency  Build and use query dependency graphs.
  deploy      Commands for deploying queries and UDFs to production.
  dryrun      Dry run SQL.
  format      Format SQL.
  glam        Tools for GLAM ETL.
  mozfun      Commands for managing mozfun routines.
  query       Commands for managing queries.
  routine     Commands for managing routines.
  stripe      Commands for Stripe ETL.
  view        Commands for managing views.
  backfill    Commands for managing backfills.
```


See help for any command:

```bash
$ ./bqetl [command] --help
```

The `check` command group has `render` and `run` subcommands for a table's `checks.sql`; `check run` supports `--marker` and `--dry_run`.

<!--- Documentation for comments is generated via ./bqetl docs generate -->

## Autocomplete

CLI autocomplete for `bqetl` can be enabled for bash and zsh shells using the `script/bqetl_complete` script:

```sh
source script/bqetl_complete
```

Then pressing tab after `bqetl` commands should print possible commands, e.g. for zsh:
```sh
% bqetl query<TAB><TAB>
backfill       -- Run a backfill for a query.
create         -- Create a new query with name...
info           -- Get information about all or specific...
initialize     -- Run a full backfill on the destination...
render         -- Render a query Jinja template.
run            -- Run a query.
...
```

`source script/bqetl_complete` can also be added to `~/.bashrc` or `~/.zshrc` to persist settings
across shell instances.

For more details on shell completion, see the [click documentation](https://click.palletsprojects.com/en/8.1.x/shell-completion/).

