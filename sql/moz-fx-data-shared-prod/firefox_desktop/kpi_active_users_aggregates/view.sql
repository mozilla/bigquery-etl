-- Firefox Desktop active users with the KPI decision for each row.
-- Official KPI: SUM(dau / wau / mau) WHERE treatment = 'count'.
-- Excluded series: WHERE treatment = 'exclude', grouped by population_class.
-- The decision comes from `moz-fx-data-shared-prod.udf.desktop_kpi_population`. Changing that function restates
-- every date, with no backfill.
CREATE OR REPLACE VIEW
  `moz-fx-data-shared-prod.firefox_desktop.kpi_active_users_aggregates`
AS
WITH classified AS (
  SELECT
    *,
    `moz-fx-data-shared-prod.udf.desktop_kpi_population`(
      submission_date,
      os,
      launch_reason,
      last_active_age,
      profile_group_prior_profiles,
      automation_service,
      build_published,
      country,
      os_version,
      distribution_id,
      is_default_browser
    ) AS population,
  FROM
    `moz-fx-data-shared-prod.firefox_desktop_derived.baseline_active_users_aggregates_v3`
)
SELECT
  * EXCEPT (population),
  `mozfun.norm.glean_windows_version_info`(
    os_grouped,
    os_version,
    windows_build_number
  ) AS windows_version,
  population.population_class,
  population.treatment,
  population.rule_id,
  population.definition_version,
FROM
  classified
