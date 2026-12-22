CREATE OR REPLACE VIEW
  `moz-fx-data-shared-prod.data_governance_metadata.table_effective_access`
AS
SELECT
  t.source_project,
  t.source_dataset,
  t.source_table,
  CONCAT(t.source_project, '.', t.source_dataset, '.', t.source_table) AS qualified_name,
  t.table_type,
  -- Readable by the mozilla-confidential data-viewers workgroup, whether granted
  -- on the dataset or directly on the table.
  IFNULL(d.mozilla_confidential, FALSE)
  OR EXISTS (
    SELECT
      1
    FROM
      UNNEST(t.workgroups) AS w
    WHERE
      w.name = 'mozilla-confidential/data-viewers'
  ) AS mozilla_confidential,
  ARRAY(SELECT w.name FROM UNNEST(d.workgroups) AS w ORDER BY w.name) AS dataset_workgroups,
  ARRAY(SELECT w.name FROM UNNEST(t.workgroups) AS w ORDER BY w.name) AS table_workgroups,
  -- Effective access is the union of dataset- and table-level grants. The two
  -- can overlap: table_workgroup_access keeps a table grant whose role is higher
  -- than the one the dataset gives the same group (e.g. dataset Data Viewer +
  -- table Data Editor), so deduplicate. IFNULL because the upstream views'
  -- ARRAY_AGG returns NULL rather than an empty array when there are no
  -- workgroups.
  ARRAY(
    SELECT DISTINCT
      g
    FROM
      UNNEST(ARRAY_CONCAT(IFNULL(d.google_groups, []), IFNULL(t.google_groups, []))) AS g
    ORDER BY
      g
  ) AS google_groups,
  -- Workgroup structs hold arrays (managers, owners), so dedupe by name rather
  -- than DISTINCT; entries with the same name come from the same
  -- mozcloud.workgroups row and are identical.
  ARRAY(
    SELECT AS VALUE
      ANY_VALUE(w)
    FROM
      UNNEST(ARRAY_CONCAT(IFNULL(d.workgroups, []), IFNULL(t.workgroups, []))) AS w
    GROUP BY
      w.name
    ORDER BY
      w.name
  ) AS workgroups,
  t.collected_at,
FROM
  `moz-fx-data-shared-prod.data_governance_metadata.table_workgroup_access` AS t
LEFT JOIN
  `moz-fx-data-shared-prod.data_governance_metadata.dataset_workgroup_access` AS d
  USING (source_project, source_dataset)
