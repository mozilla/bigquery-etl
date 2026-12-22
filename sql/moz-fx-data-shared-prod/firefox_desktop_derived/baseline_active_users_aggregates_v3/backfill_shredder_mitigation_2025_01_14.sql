-- DENG-12092: shredder-mitigated rebuild of baseline_active_users_aggregates_v3 for
-- 2025-01-14 to 2025-02-09 only. All other dates use backfill_shredder_mitigation.sql.
--
-- Why these dates need their own query: v2 was written (2025-05-29) from an older state of
-- baseline_clients_last_seen_v1. In it, clients that were not active on the day, and whose last
-- active day was 2025-01-13 or later, carried different country, city, locale, app version and
-- OS version values. baseline_clients_last_seen_v1 is now consistent with
-- baseline_clients_daily_v1, so the rebuild is correct and v2 has about 14k MAU per date
-- (0.008%) in the wrong cells. backfill_shredder_mitigation.sql stops these dates with ERROR(),
-- because the rebuild is higher than v2 in up to about 13k cells.
--
-- What this query does differently:
--   1. new_rows: the same v3 rebuild as backfill_shredder_mitigation.sql (a copy of query.sql).
--   2. The guard compares at a coarser grain: v2's dimensions WITHOUT country, city, locale,
--      the app version and OS version dimensions, and activity_segment. If any coarse cell is
--      higher in the rebuild, the query fails with ERROR().
--   3. Residual rows (deleted profiles, NULL facts) keep all of v2's dimensions, including
--      activity_segment: one row per full v2 cell where v2 is higher. Inside each coarse cell,
--      the users who moved (where the rebuild is higher at full grain) are taken from these
--      residuals, in proportion to their size, rounded to whole numbers (largest remainder).
-- Result: v3 summed to the coarse grain equals v2 exactly, and so do all totals. At full grain,
-- v3 differs from v2 only by the moved users, about 14k MAU per date.
--
-- Cells are matched on TO_JSON_STRING of the dimensions, so NULLs and NUMERICs compare
-- exactly and the join stays an equality join.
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
),
new_rows AS (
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
),
new_full AS (
  SELECT
    TO_JSON_STRING(
      STRUCT(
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
        attribution_medium,
        attribution_source,
        policies_is_enterprise,
        activity_segment
      )
    ) AS full_cell,
    TO_JSON_STRING(
      STRUCT(
        submission_date,
        first_seen_year,
        channel,
        app_name,
        os,
        os_grouped,
        is_default_browser,
        distribution_id,
        attribution_medium,
        attribution_source,
        policies_is_enterprise
      )
    ) AS reduced_cell,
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
    attribution_medium,
    attribution_source,
    policies_is_enterprise,
    activity_segment,
    SUM(daily_users) AS daily_users,
    SUM(weekly_users) AS weekly_users,
    SUM(monthly_users) AS monthly_users,
    SUM(dau) AS dau,
    SUM(wau) AS wau,
    SUM(mau) AS mau,
  FROM
    new_rows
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
    attribution_medium,
    attribution_source,
    policies_is_enterprise,
    activity_segment
),
prev_full AS (
  SELECT
    TO_JSON_STRING(
      STRUCT(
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
        attribution_medium,
        attribution_source,
        policies_is_enterprise,
        activity_segment
      )
    ) AS full_cell,
    TO_JSON_STRING(
      STRUCT(
        submission_date,
        first_seen_year,
        channel,
        app_name,
        os,
        os_grouped,
        is_default_browser,
        distribution_id,
        attribution_medium,
        attribution_source,
        policies_is_enterprise
      )
    ) AS reduced_cell,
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
    attribution_medium,
    attribution_source,
    policies_is_enterprise,
    activity_segment,
    SUM(daily_users) AS daily_users,
    SUM(weekly_users) AS weekly_users,
    SUM(monthly_users) AS monthly_users,
    SUM(dau) AS dau,
    SUM(wau) AS wau,
    SUM(mau) AS mau,
  FROM
    `moz-fx-data-shared-prod.firefox_desktop_derived.baseline_active_users_aggregates_v2`
  WHERE
    submission_date = @submission_date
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
    attribution_medium,
    attribution_source,
    policies_is_enterprise,
    activity_segment
),
full_compared AS (
  SELECT
    prev_full.* EXCEPT (reduced_cell, daily_users, weekly_users, monthly_users, dau, wau, mau),
    COALESCE(prev_full.reduced_cell, new_full.reduced_cell) AS reduced_cell,
    prev_full.full_cell IS NULL AS only_in_rebuild,
    IFNULL(prev_full.daily_users, 0) - IFNULL(new_full.daily_users, 0) AS daily_users,
    IFNULL(prev_full.weekly_users, 0) - IFNULL(new_full.weekly_users, 0) AS weekly_users,
    IFNULL(prev_full.monthly_users, 0) - IFNULL(new_full.monthly_users, 0) AS monthly_users,
    IFNULL(prev_full.dau, 0) - IFNULL(new_full.dau, 0) AS dau,
    IFNULL(prev_full.wau, 0) - IFNULL(new_full.wau, 0) AS wau,
    IFNULL(prev_full.mau, 0) - IFNULL(new_full.mau, 0) AS mau,
  FROM
    prev_full
  FULL OUTER JOIN
    new_full
    USING (full_cell)
),
violations AS (
  SELECT
    COUNT(*) AS n,
  FROM
    (
      SELECT
        reduced_cell,
        SUM(daily_users) AS daily_users,
        SUM(weekly_users) AS weekly_users,
        SUM(monthly_users) AS monthly_users,
        SUM(dau) AS dau,
        SUM(wau) AS wau,
        SUM(mau) AS mau,
      FROM
        full_compared
      GROUP BY
        reduced_cell
    )
  WHERE
    daily_users < 0
    OR weekly_users < 0
    OR monthly_users < 0
    OR dau < 0
    OR wau < 0
    OR mau < 0
),
pooled AS (
  -- One narrow row per full cell and count, only where the count differs from v2.
  SELECT
    reduced_cell,
    full_cell,
    only_in_rebuild,
    m.metric,
    m.diff,
  FROM
    full_compared,
    UNNEST(
      [
        STRUCT('daily_users' AS metric, daily_users AS diff),
        STRUCT('weekly_users' AS metric, weekly_users AS diff),
        STRUCT('monthly_users' AS metric, monthly_users AS diff),
        STRUCT('dau' AS metric, dau AS diff),
        STRUCT('wau' AS metric, wau AS diff),
        STRUCT('mau' AS metric, mau AS diff)
      ]
    ) AS m
  WHERE
    m.diff != 0
),
cell_excess AS (
  SELECT
    reduced_cell,
    metric,
    SUM(IF(diff > 0 AND NOT only_in_rebuild, diff, 0)) AS pool,
    SUM(IF(diff < 0, -diff, 0)) AS excess,
  FROM
    pooled
  GROUP BY
    reduced_cell,
    metric
  HAVING
    excess > 0
),
shares AS (
  SELECT
    reduced_cell,
    full_cell,
    metric,
    diff,
    excess,
    DIV(excess * diff, pool) AS base,
    MOD(excess * diff, pool) AS rem,
  FROM
    pooled
  INNER JOIN
    cell_excess
    USING (reduced_cell, metric)
  WHERE
    diff > 0
    AND NOT only_in_rebuild
),
taken AS (
  -- Largest remainder: whole numbers that sum to the excess of each coarse cell.
  SELECT
    full_cell,
    metric,
    base + IF(
      ROW_NUMBER() OVER (
        PARTITION BY
          reduced_cell,
          metric
        ORDER BY
          rem DESC,
          diff DESC,
          full_cell
      ) <= excess - SUM(base) OVER (PARTITION BY reduced_cell, metric),
      1,
      0
    ) AS take,
  FROM
    shares
),
taken_wide AS (
  SELECT
    full_cell,
    SUM(IF(metric = 'daily_users', take, 0)) AS daily_users_take,
    SUM(IF(metric = 'weekly_users', take, 0)) AS weekly_users_take,
    SUM(IF(metric = 'monthly_users', take, 0)) AS monthly_users_take,
    SUM(IF(metric = 'dau', take, 0)) AS dau_take,
    SUM(IF(metric = 'wau', take, 0)) AS wau_take,
    SUM(IF(metric = 'mau', take, 0)) AS mau_take,
  FROM
    taken
  GROUP BY
    full_cell
),
residuals AS (
  SELECT
    full_compared.* EXCEPT (daily_users, weekly_users, monthly_users, dau, wau, mau),
    IF(
      full_compared.daily_users > 0,
      full_compared.daily_users - IFNULL(taken_wide.daily_users_take, 0),
      0
    ) AS daily_users,
    IF(
      full_compared.weekly_users > 0,
      full_compared.weekly_users - IFNULL(taken_wide.weekly_users_take, 0),
      0
    ) AS weekly_users,
    IF(
      full_compared.monthly_users > 0,
      full_compared.monthly_users - IFNULL(taken_wide.monthly_users_take, 0),
      0
    ) AS monthly_users,
    IF(full_compared.dau > 0, full_compared.dau - IFNULL(taken_wide.dau_take, 0), 0) AS dau,
    IF(full_compared.wau > 0, full_compared.wau - IFNULL(taken_wide.wau_take, 0), 0) AS wau,
    IF(full_compared.mau > 0, full_compared.mau - IFNULL(taken_wide.mau_take, 0), 0) AS mau,
  FROM
    full_compared
  LEFT JOIN
    taken_wide
    USING (full_cell)
  WHERE
    NOT only_in_rebuild
)
SELECT
  *
FROM
  new_rows
WHERE
  (
    SELECT
      IF(
        n > 0,
        ERROR(
          CONCAT(
            CAST(n AS STRING),
            " coarse cells are higher in the rebuild than in v2. Investigate before backfilling this date."
          )
        ),
        TRUE
      )
    FROM
      violations
  )
UNION ALL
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
  residuals
WHERE
  daily_users > 0
  OR weekly_users > 0
  OR monthly_users > 0
  OR dau > 0
  OR wau > 0
  OR mau > 0
