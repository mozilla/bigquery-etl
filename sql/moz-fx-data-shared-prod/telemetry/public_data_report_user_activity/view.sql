-- data.firefox.com's user activity figures: legacy weeks before the boundary, Glean weeks from it.
-- The boundary is 2026-10-05 for testing, and moves to 2027-02-01, the week the site switches.
CREATE OR REPLACE VIEW
  `moz-fx-data-shared-prod.telemetry.public_data_report_user_activity`
AS
-- the first week read from the Glean table; changing it moves or rolls back the switch
WITH boundary AS (
  SELECT
    DATE '2026-10-05' AS first_glean_week
)
SELECT
  legacy.submission_date,
  legacy.country_name,
  legacy.mau,
  legacy.avg_hours_usage_daily,
  legacy.intensity,
  legacy.new_profile_rate,
  legacy.latest_version_ratio,
  legacy.top_addons,
  legacy.has_addon_ratio,
  legacy.top_locales,
  legacy.mau_desktop,
  legacy.mau_mobile,
  legacy.dau,
  'legacy' AS source
FROM
  `moz-fx-data-shared-prod.telemetry_derived.public_data_report_user_activity_v1` AS legacy
CROSS JOIN
  boundary
WHERE
  legacy.submission_date < boundary.first_glean_week
UNION ALL
-- the six figures not computed from Glean are NULL, or empty for top_addons, on Glean weeks
SELECT
  glean.submission_date,
  glean.country_name,
  glean.mau,
  CAST(NULL AS NUMERIC) AS avg_hours_usage_daily,
  CAST(NULL AS FLOAT64) AS intensity,
  CAST(NULL AS FLOAT64) AS new_profile_rate,
  CAST(NULL AS FLOAT64) AS latest_version_ratio,
  ARRAY<STRUCT<addon_name STRING, ratio FLOAT64>>[] AS top_addons,
  CAST(NULL AS FLOAT64) AS has_addon_ratio,
  glean.top_locales,
  glean.mau_desktop,
  glean.mau_mobile,
  glean.dau,
  'glean' AS source
FROM
  `moz-fx-data-shared-prod.telemetry_derived.public_data_report_user_activity_glean_v1` AS glean
CROSS JOIN
  boundary
WHERE
  glean.submission_date >= boundary.first_glean_week
