CREATE OR REPLACE VIEW
  `moz-fx-data-shared-prod.bugzilla_metrics.fx_qa_public_bugs`
AS
WITH bug_counts AS (
  SELECT
    snapshot_date,
    -- Some snapshots contain the same bug twice, so count distinct bugs.
    COUNT(DISTINCT id) AS bug_count,
  FROM
    `moz-fx-data-shared-prod.bugzilla_metrics.bugs`
  GROUP BY
    snapshot_date
),
bug_counts_with_recent_max AS (
  SELECT
    snapshot_date,
    bug_count,
    MAX(bug_count) OVER (
      ORDER BY
        snapshot_date
      ROWS BETWEEN
        7 PRECEDING
        AND CURRENT ROW
    ) AS recent_max_bug_count,
  FROM
    bug_counts
),
-- The source tables sometimes (rarely) don't all load at on a day, so use the latest
-- day found in all tables to prevent partial data. Also check that bug count is close to
-- the max of the previous 7 snapshots to prevent partial loads.
latest AS (
  SELECT
    MAX(snapshot_date) AS snapshot_date
  FROM
    bug_counts_with_recent_max
  WHERE
    bug_count >= 0.999 * recent_max_bug_count
    AND snapshot_date IN (
      SELECT
        snapshot_date
      FROM
        `moz-fx-data-shared-prod.bugzilla_metrics.keywords`
    )
    AND snapshot_date IN (
      SELECT
        snapshot_date
      FROM
        `moz-fx-data-shared-prod.bugzilla_metrics.tracking_flags`
    )
    AND snapshot_date IN (
      SELECT
        snapshot_date
      FROM
        `moz-fx-data-shared-prod.bugzilla_metrics.bug_regressions`
    )
),
public_bugs AS (
  SELECT
    bugs.id,
    bugs.summary,
    bugs.product,
    bugs.component,
    bugs.platform,
    bugs.op_sys,
    bugs.status,
    bugs.resolution,
    bugs.type,
    bugs.severity,
    bugs.priority,
    bugs.creation_ts,
    bugs.updated_ts,
    bugs.snapshot_date,
  FROM
    `moz-fx-data-shared-prod.bugzilla_metrics.bugs` AS bugs
  JOIN
    latest
    USING (snapshot_date)
  -- is_public is true for bugs in a restricted group. Some restricted bugs
  -- have a NULL group, so both conditions are required. The summary of a
  -- restricted bug is NULL in the export, so the summary condition keeps
  -- restricted bugs out even if the meaning of is_public changes upstream.
  -- Some snapshots contain the same bug twice (retried load pages). Keep a bug
  -- only when every copy is public, then keep one copy.
  QUALIFY
    LOGICAL_AND(
      bugs.is_public IS FALSE
      AND bugs.`group` IS NULL
      AND bugs.summary IS NOT NULL
    ) OVER (PARTITION BY bugs.id)
    AND ROW_NUMBER() OVER (PARTITION BY bugs.id ORDER BY bugs.updated_ts DESC) = 1
),
keywords AS (
  SELECT
    bug_id AS id,
    ARRAY_AGG(DISTINCT keyword IGNORE NULLS ORDER BY keyword) AS keywords,
  FROM
    `moz-fx-data-shared-prod.bugzilla_metrics.keywords`
  JOIN
    latest
    USING (snapshot_date)
  GROUP BY
    bug_id
),
-- Some snapshots contain the same flag twice for a bug
distinct_firefox_status_flags AS (
  SELECT DISTINCT
    bug_id,
    name,
    value,
  FROM
    `moz-fx-data-shared-prod.bugzilla_metrics.tracking_flags`
  JOIN
    latest
    USING (snapshot_date)
  WHERE
    STARTS_WITH(name, "cf_status_firefox")
),
firefox_status_flags AS (
  SELECT
    bug_id AS id,
    ARRAY_AGG(STRUCT(name, value) ORDER BY name, value) AS firefox_status_flags,
  FROM
    distinct_firefox_status_flags
  GROUP BY
    bug_id
),
-- bug_regressions.regresses_id is the regressor, so bug_id is the bug that
-- was regressed. Only a flag is exposed since regressors may be private.
regressions AS (
  SELECT DISTINCT
    bug_id AS id,
  FROM
    `moz-fx-data-shared-prod.bugzilla_metrics.bug_regressions`
  JOIN
    latest
    USING (snapshot_date)
)
SELECT
  public_bugs.*,
  COALESCE(keywords.keywords, []) AS keywords,
  COALESCE(firefox_status_flags.firefox_status_flags, []) AS firefox_status_flags,
  regressions.id IS NOT NULL AS is_regression,
FROM
  public_bugs
LEFT JOIN
  keywords
  USING (id)
LEFT JOIN
  firefox_status_flags
  USING (id)
LEFT JOIN
  regressions
  USING (id)
