# Checklist for reviewer:

- [ ] Commits should reference a bug or github issue, if relevant (if a bug is referenced, the pull request should include the bug number in the title).
- [ ] If the PR comes from a fork, ask the author to re-open it from a branch pushed to this repository. CI does not run on fork PRs (see [CONTRIBUTING.md](/CONTRIBUTING.md)).
- [ ] If adding a new field to a query, ensure that the schema and dependent downstream schemas have been updated.
- [ ] When adding a new derived dataset, ensure that data is not available already (fully or partially) and recommend extending an existing dataset in favor of creating new ones. Data can be available in the [bigquery-etl repository](https://github.com/mozilla/bigquery-etl), [looker-hub](https://github.com/mozilla/looker-hub) or in [looker-spoke-default](https://github.com/mozilla/looker-spoke-default/tree/e1315853507fc1ac6e78d252d53dc8df5f5f322b).
- [ ] If a `backfill.yaml` is edited, consult the [backfill documentation](/docs/cookbooks/backfilling_a_table.md) to ensure the backfill for the table is supported and the configuration is correct.
- [ ] If a new table has a client-level id column (e.g. `client_id`, `usage_profile_id`, `profile_group_id`, `context_id`, `impression_id`, or an FxA `user_id`), check whether it needs an entry in the [shredder config](/bigquery_etl/shredder/config.py):
  - No entry is needed if all of the following is true: the table is in a Glean app or channel `_derived` dataset (e.g. `fenix_derived`, `org_mozilla_firefox_derived`), only reads that app's or channel's data, and its id is the Glean `client_id` (top-level or `client_info`) or a `usage_profile_id` with no `client_id`. Shredder finds these automatically. Other ids in the same rows, like `legacy_telemetry_client_id`, are deleted along with the row and don't need their own entry.
  - Otherwise add a `DELETE_TARGETS` entry. This includes any other id column that needs deleting, like `context_id` or an FxA id.
  - Add a `NOT_SHREDDED` entry with a reason if no deletes are needed, e.g. the table is fully recreated each run from shredded tables, partitions expire within 30 days, or the id is always null. Replacing one partition per run doesn't count as fully recreated.

For modifications to schemas in restricted namespaces (see [`CODEOWNERS`](https://github.com/mozilla/bigquery-etl/blob/main/CODEOWNERS)):
- [ ] Follow the [change control procedure](https://docs.google.com/document/d/1TTJi4ht7NuzX6BPG_KTr6omaZg70cEpxe9xlpfnHj9k/edit#heading=h.ttegrcfy18ck)
