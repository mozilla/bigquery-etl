# dataset_workgroup_access_v1

Per-dataset inventory of **dataset-level** BigQuery **Data Viewer**, **Data
Editor**, and **Data Owner** **group** grants across every dataset in
`moz-fx-data-shared-prod`.

One row per dataset, produced weekly by [`query.py`](query.py) as part of the
`bqetl_data_governance_metadata` DAG. Each run is a full snapshot written to the
run's `collected_at` date partition.

## What it records

For each dataset the job reads its access entries and keeps the `groupByEmail`
entries (users and service accounts are excluded) that hold one of those
dataset-level roles. BigQuery stores them as the legacy `READER`, `WRITER`, and
`OWNER` roles; the job normalises them to the IAM role names:

- `google_groups` — the raw group emails holding any of the three roles (all of
  them grant read access).
- `workgroups` — those groups parsed to workgroup names, e.g.
  `gcp-wg-ads--data-viewers@firefox.gcp.mozilla.com` → `ads/data-viewers`
  (non-`gcp-wg` groups are omitted from this column).
- `group_roles` — one `{google_group, workgroup, role}` record per grant, so
  you can tell viewers from editors and owners.
- `mozilla_confidential` — `true` when
  `gcp-wg-mozilla-confidential--data-viewers@firefox.gcp.mozilla.com` is present.

## Relationship to table_workgroup_access_v1

Dataset-level grants apply to every table in the dataset, so they are recorded
once here rather than repeated on every table.
[`table_workgroup_access_v1`](../table_workgroup_access_v1/README.md) records
only the access set **directly** on a table that is not already granted at the
dataset level. The view `table_effective_access` gives the combination of the two.

## Running manually

```bash
# full project snapshot for a given date
python query.py --date 2026-07-24
```

The job makes one `datasets.get` call per dataset, so a full run is quick — far
cheaper than the per-table `getIamPolicy` pass in `table_workgroup_access_v1`.
The executing principal needs `bigquery.datasets.get` on the datasets.
