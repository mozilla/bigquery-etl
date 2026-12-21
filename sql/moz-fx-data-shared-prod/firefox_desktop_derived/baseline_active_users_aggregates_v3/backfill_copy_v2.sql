-- DENG-12092: copy v2 rows into v3 for dates before 2025-01-01, the first date that v3 is
-- rebuilt from baseline_active_users_v1. Those older dates are past the client-level table's
-- retention, so the facts are unknown and stay NULL. The KPI rules label these rows
-- 'pre_facts_history' (rule R0b) and count them, so the KPI equals v2 on these dates.
-- Columns are listed in v3 schema order; SELECT * is not safe across versions.
SELECT
  submission_date,
  first_seen_year,
  channel,
  app_name,
  country,
  city,
  locale,
  os,
  os_grouped,
  os_version,
  os_version_major,
  os_version_minor,
  os_version_build,
  windows_build_number,
  app_version,
  app_version_major,
  app_version_minor,
  app_version_patch_revision,
  app_version_is_major_release,
  is_default_browser,
  distribution_id,
  activity_segment,
  attribution_medium,
  attribution_source,
  daily_users,
  weekly_users,
  monthly_users,
  dau,
  wau,
  mau,
  policies_is_enterprise,
  CAST(NULL AS STRING) AS launch_reason,
  CAST(NULL AS STRING) AS last_active_age,
  CAST(NULL AS STRING) AS profile_group_prior_profiles,
  CAST(NULL AS STRING) AS automation_service,
  CAST(NULL AS STRING) AS build_published,
FROM
  `moz-fx-data-shared-prod.firefox_desktop_derived.baseline_active_users_aggregates_v2`
WHERE
  submission_date = @submission_date
