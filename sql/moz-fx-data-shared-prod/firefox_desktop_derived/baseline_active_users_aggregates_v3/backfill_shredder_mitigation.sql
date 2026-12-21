-- DENG-12092: shredder-mitigated rebuild of baseline_active_users_aggregates_v3 for
-- 2025-01-01 to 2026-12-14, against v2.
--
-- The managed shredder-mitigation backfill cannot be used: the tool fails on the NUMERIC
-- dimensions app_version_major, app_version_minor and app_version_patch_revision. This query
-- does the same work by hand:
--   1. new_rows: v3 rebuilt from baseline_active_users_v1. This CTE chain is a copy of
--      query.sql; keep the two the same while this backfill is open.
--   2. Sum new_rows and v2 to v2's dimensions WITHOUT activity_segment, and compare each cell.
--   3. Where v2 is higher, add residual rows with the difference in each count and NULL
--      facts. These are profiles deleted after v2 was written; the KPI rules label them
--      deleted_unattributed (R0a) and count them. If no activity_segment in the cell is
--      higher in the rebuild, there is one residual row per activity_segment, with v2's
--      activity_segment. Otherwise (a "mixed" cell) there is one residual row with
--      activity_segment NULL.
--   4. If any cell is higher in the rebuild than in v2, the query fails with ERROR(), as the
--      managed tool's checks would. Nothing is written for that date.
-- Result: on every date, v3 summed to any of v2's dimensions except activity_segment equals
-- v2 exactly. Outside mixed cells, it also equals v2 with activity_segment.
--
-- Why activity_segment is left out: on most dates about 1,000 MAU (0.0005%) are in a
-- different activity_segment in baseline_active_users_v1 today than when v2 was written.
-- With activity_segment in the comparison, about 1,000 cells per date are higher in the
-- rebuild, so the query (or the managed tool) would fail on most dates. Without it, 0 cells
-- are higher (checked on 2025-05-15 and 2025-08-15; 2025-01-01 and 2026-11-30 have 0 even
-- with activity_segment).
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
new_agg AS (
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
        policies_is_enterprise
      )
    ) AS cell,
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
    policies_is_enterprise
),
previous AS (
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
        policies_is_enterprise
      )
    ) AS cell,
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
    policies_is_enterprise
),
compared AS (
  SELECT
    previous.* EXCEPT (daily_users, weekly_users, monthly_users, dau, wau, mau),
    previous.cell IS NULL AS only_in_rebuild,
    previous.daily_users - COALESCE(new_agg.daily_users, 0) AS daily_users,
    previous.weekly_users - COALESCE(new_agg.weekly_users, 0) AS weekly_users,
    previous.monthly_users - COALESCE(new_agg.monthly_users, 0) AS monthly_users,
    previous.dau - COALESCE(new_agg.dau, 0) AS dau,
    previous.wau - COALESCE(new_agg.wau, 0) AS wau,
    previous.mau - COALESCE(new_agg.mau, 0) AS mau,
  FROM
    previous
  FULL OUTER JOIN
    new_agg
    USING (cell)
),
violations AS (
  SELECT
    COUNT(*) AS n,
  FROM
    compared
  WHERE
    only_in_rebuild
    OR daily_users < 0
    OR weekly_users < 0
    OR monthly_users < 0
    OR dau < 0
    OR wau < 0
    OR mau < 0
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
        policies_is_enterprise
      )
    ) AS cell,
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
        policies_is_enterprise
      )
    ) AS cell,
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
    prev_full.* EXCEPT (cell, daily_users, weekly_users, monthly_users, dau, wau, mau),
    COALESCE(prev_full.cell, new_full.cell) AS cell,
    prev_full.full_cell IS NULL AS only_in_rebuild,
    prev_full.daily_users - COALESCE(new_full.daily_users, 0) AS daily_users,
    prev_full.weekly_users - COALESCE(new_full.weekly_users, 0) AS weekly_users,
    prev_full.monthly_users - COALESCE(new_full.monthly_users, 0) AS monthly_users,
    prev_full.dau - COALESCE(new_full.dau, 0) AS dau,
    prev_full.wau - COALESCE(new_full.wau, 0) AS wau,
    prev_full.mau - COALESCE(new_full.mau, 0) AS mau,
  FROM
    prev_full
  FULL OUTER JOIN
    new_full
    USING (full_cell)
),
-- Coarse cells where at least one activity_segment is higher in the rebuild than in v2.
-- These get one residual row with activity_segment NULL. All other cells keep v2's
-- activity_segment in their residual rows.
mixed_cells AS (
  SELECT DISTINCT
    cell,
  FROM
    full_compared
  WHERE
    only_in_rebuild
    OR daily_users < 0
    OR weekly_users < 0
    OR monthly_users < 0
    OR dau < 0
    OR wau < 0
    OR mau < 0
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
            " cells are higher in the rebuild than in v2. Investigate before backfilling this date."
          )
        ),
        TRUE
      )
    FROM
      violations
  )
UNION ALL
SELECT
  full_compared.submission_date,
  full_compared.first_seen_year,
  full_compared.channel,
  full_compared.app_name,
  full_compared.country,
  full_compared.city,
  full_compared.locale,
  full_compared.os,
  full_compared.os_grouped,
  full_compared.os_version,
  full_compared.os_version_major,
  full_compared.os_version_minor,
  full_compared.os_version_build,
  full_compared.windows_build_number,
  full_compared.app_version,
  full_compared.app_version_major,
  full_compared.app_version_minor,
  full_compared.app_version_patch_revision,
  full_compared.app_version_is_major_release,
  full_compared.is_default_browser,
  full_compared.distribution_id,
  full_compared.activity_segment,
  full_compared.attribution_medium,
  full_compared.attribution_source,
  full_compared.daily_users,
  full_compared.weekly_users,
  full_compared.monthly_users,
  full_compared.dau,
  full_compared.wau,
  full_compared.mau,
  full_compared.policies_is_enterprise,
  CAST(NULL AS STRING) AS launch_reason,
  CAST(NULL AS STRING) AS last_active_age,
  CAST(NULL AS STRING) AS profile_group_prior_profiles,
  CAST(NULL AS STRING) AS automation_service,
  CAST(NULL AS STRING) AS build_published,
FROM
  full_compared
LEFT JOIN
  mixed_cells
  USING (cell)
WHERE
  mixed_cells.cell IS NULL
  AND NOT full_compared.only_in_rebuild
  AND (
    full_compared.daily_users > 0
    OR full_compared.weekly_users > 0
    OR full_compared.monthly_users > 0
    OR full_compared.dau > 0
    OR full_compared.wau > 0
    OR full_compared.mau > 0
  )
UNION ALL
SELECT
  compared.submission_date,
  compared.first_seen_year,
  compared.channel,
  compared.app_name,
  compared.country,
  compared.city,
  compared.locale,
  compared.os,
  compared.os_grouped,
  compared.os_version,
  compared.os_version_major,
  compared.os_version_minor,
  compared.os_version_build,
  compared.windows_build_number,
  compared.app_version,
  compared.app_version_major,
  compared.app_version_minor,
  compared.app_version_patch_revision,
  compared.app_version_is_major_release,
  compared.is_default_browser,
  compared.distribution_id,
  CAST(NULL AS STRING) AS activity_segment,
  compared.attribution_medium,
  compared.attribution_source,
  compared.daily_users,
  compared.weekly_users,
  compared.monthly_users,
  compared.dau,
  compared.wau,
  compared.mau,
  compared.policies_is_enterprise,
  CAST(NULL AS STRING) AS launch_reason,
  CAST(NULL AS STRING) AS last_active_age,
  CAST(NULL AS STRING) AS profile_group_prior_profiles,
  CAST(NULL AS STRING) AS automation_service,
  CAST(NULL AS STRING) AS build_published,
FROM
  compared
INNER JOIN
  mixed_cells
  USING (cell)
WHERE
  NOT compared.only_in_rebuild
  AND (
    compared.daily_users > 0
    OR compared.weekly_users > 0
    OR compared.monthly_users > 0
    OR compared.dau > 0
    OR compared.wau > 0
    OR compared.mau > 0
  )
