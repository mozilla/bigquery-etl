-- Same as baseline_active_users_aggregates_v2, plus five fact columns about each profile:
-- launch_reason, last_active_age, profile_group_prior_profiles, automation_service and
-- build_published. The facts do not decide anything. `moz-fx-data-shared-prod.udf.desktop_kpi_population`, called by the
-- view firefox_desktop.kpi_active_users_aggregates, decides which rows count toward the KPI.
--
-- None of the five columns is NULL in rows this query writes. NULL in a fact column means a
-- shredder-mitigation residual row, or a row copied from v2 for a date older than the
-- client-level table's retention.
--
-- launch_reason and profile_group_prior_profiles come from the profile's first day
-- (baseline_clients_first_seen_v1). They are only joined for profiles first seen in the last
-- 28 days, because every rule that uses them also requires last_active_age '0' or '1', which
-- is only possible for those profiles. Older profiles get 'established'.
--
-- profile_group_prior_profiles_v1 has a row for every profile, also for profiles with no
-- group ID. So 'missing' (no row: the group table is late or incomplete) is kept apart from
-- 'unknown' (the profile reported no group ID). checks.sql fails the run if 'missing' is common.
WITH published_builds AS (
  SELECT DISTINCT
    build.build.id AS app_build,
  FROM
    `moz-fx-data-shared-prod.telemetry.buildhub2`
  WHERE
    build.build.id IS NOT NULL
),
first_day AS (
  SELECT
    client_id,
    startup_profile_selection_reason_first,
  FROM
    `moz-fx-data-shared-prod.firefox_desktop_derived.baseline_clients_first_seen_v1`
  WHERE
    -- A wider window than 28 days, in case the first_seen_date here and in
    -- baseline_active_users differ by a few days.
    first_seen_date >= DATE_SUB(@submission_date, INTERVAL 35 DAY)
    AND first_seen_date <= @submission_date
),
profile_groups AS (
  SELECT
    client_id,
    prior_profiles,
  FROM
    `moz-fx-data-shared-prod.firefox_desktop_derived.profile_group_prior_profiles_v1`
  WHERE
    first_seen_date >= DATE_SUB(@submission_date, INTERVAL 35 DAY)
    AND first_seen_date <= @submission_date
),
clients AS (
  SELECT
    active_users.*,
    first_seen_date >= DATE_SUB(submission_date, INTERVAL 28 DAY) AS is_recent_profile,
    DATE_DIFF(
      DATE_SUB(submission_date, INTERVAL days_since_desktop_active DAY),
      first_seen_date,
      DAY
    ) AS last_active_age_days,
    first_day.startup_profile_selection_reason_first AS first_day_launch_reason,
    profile_groups.client_id IS NOT NULL AS has_profile_group_row,
    profile_groups.prior_profiles,
    published_builds.app_build IS NOT NULL AS is_published_build,
  FROM
    `moz-fx-data-shared-prod.firefox_desktop.baseline_active_users` AS active_users
  LEFT JOIN
    first_day
    USING (client_id)
  LEFT JOIN
    profile_groups
    USING (client_id)
  LEFT JOIN
    published_builds
    USING (app_build)
  WHERE
    submission_date = @submission_date
),
facts AS (
  SELECT
    *,
    CASE
      WHEN NOT COALESCE(is_recent_profile, FALSE)
        THEN 'established'
      WHEN first_day_launch_reason IS NULL
        THEN 'unknown'
      WHEN first_day_launch_reason = 'argument-profile'
        THEN 'argument-profile'
      ELSE 'other'
    END AS launch_reason,
    CASE
      -- Not desktop-active in the last 28 days, or no first_seen_date.
      WHEN last_active_age_days IS NULL
        THEN 'not_active'
      WHEN last_active_age_days <= 0
        THEN '0'
      WHEN last_active_age_days = 1
        THEN '1'
      WHEN last_active_age_days <= 6
        THEN '2-6'
      WHEN last_active_age_days <= 27
        THEN '7-27'
      ELSE '28+'
    END AS last_active_age,
    CASE
      WHEN NOT COALESCE(is_recent_profile, FALSE)
        THEN 'established'
      WHEN NOT has_profile_group_row
        THEN 'missing'
      WHEN prior_profiles IS NULL
        THEN 'unknown'
      WHEN prior_profiles = 0
        THEN '0'
      WHEN prior_profiles = 1
        THEN '1'
      WHEN prior_profiles <= 5
        THEN '2-5'
      ELSE '6+'
    END AS profile_group_prior_profiles,
    IF(LOWER(IFNULL(isp, '')) = 'browserstack', 'browserstack', 'none') AS automation_service,
    CASE
      WHEN app_build IS NULL
        THEN 'unknown'
      WHEN is_published_build
        THEN 'yes'
      ELSE 'no'
    END AS build_published,
  FROM
    clients
)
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
  COUNTIF(is_daily_user) AS daily_users,
  COUNTIF(is_weekly_user) AS weekly_users,
  COUNTIF(is_monthly_user) AS monthly_users,
  COUNTIF(is_dau) AS dau,
  COUNTIF(is_wau) AS wau,
  COUNTIF(is_mau) AS mau,
  policies_is_enterprise,
  launch_reason,
  last_active_age,
  profile_group_prior_profiles,
  automation_service,
  build_published,
FROM
  facts
GROUP BY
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
  policies_is_enterprise,
  launch_reason,
  last_active_age,
  profile_group_prior_profiles,
  automation_service,
  build_published
