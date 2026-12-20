# table_workgroup_access_v1

Per-table inventory of **table-specific** BigQuery **Data Viewer**, **Data
Editor**, and **Data Owner** **group** grants across every table and view in
`moz-fx-data-shared-prod`.

One row per table, produced weekly by [`query.py`](query.py) as part of the
`bqetl_data_governance_metadata` DAG. Each run is a full snapshot written to the
run's `collected_at` date partition.

## What it records

For each table/view the job reads the IAM policy and keeps the `group:` members
(users and service accounts are excluded) that hold one of those roles, then
drops any grant whose group the table's **dataset** already gives the same or a
higher role (`dataViewer` < `dataEditor` < `dataOwner`). A group with dataset
Data Viewer and table Data Editor is kept, because the table grant adds write
access:

- `google_groups` — the raw group emails with a table-specific grant.
- `workgroups` — those groups parsed to workgroup names, e.g.
  `gcp-wg-ads--data-viewers@firefox.gcp.mozilla.com` → `ads/data-viewers`
  (non-`gcp-wg` groups are omitted from this column).
- `group_roles` — one `{google_group, workgroup, role}` record per
  table-specific grant.

Most tables have no table-specific access. They still get a row, so this table
remains a complete inventory of every table in the project — the access columns
are just empty:

| `source_table` | `google_groups` |
| --- | --- |
| `main_v5` | `[]` |
| `search_v2` | `[gcp-wg-ads--data-viewers@…]` |

BigQuery cannot store a NULL `ARRAY`, so "nothing specific to this table" reads
back as an **empty array** rather than NULL — filter with
`ARRAY_LENGTH(google_groups) > 0`.

## Running manually

```bash
# full project snapshot for a given date
python query.py --date 2026-07-24 --max-workers 16

# enumerate what would be inventoried, no writes
python query.py --date 2026-07-24 --dry-run
```

The job makes one `getIamPolicy` call per table. `moz-fx-data-shared-prod`
contains a large number of tables (the `*_stable` / `*_live` datasets alone hold
many thousands), so a full run is API-heavy and takes a while; `--max-workers`
controls concurrency. The executing principal needs `bigquery.tables.getIamPolicy`
on the tables, `bigquery.datasets.get` on the datasets, and `bigquery.jobs.create`.
