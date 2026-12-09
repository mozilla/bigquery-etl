-- Query for plausible_derived.sessions_metrics_v1
-- Daily rollup of Plausible sessions by their entry page, country, traffic source, browser, OS and redirect source.
-- Single scan of sessions_v1, no joins.
SELECT
  @submission_date AS `date`,
  entry_page,
  country_code,
  acquisition_channel,
  utm_campaign,
  COUNT(*) AS entrances,
  COUNTIF(is_bounce) AS bounces,
  browser,
  operating_system AS os,
  REGEXP_EXTRACT(
    LOWER(RTRIM(JSON_VALUE(SAFE.PARSE_JSON(entry_props), '$.redirect_source'), '.')),
    r'^([a-z0-9._-]{1,64})$'
  ) AS redirect_source
FROM
  `moz-fx-data-shared-prod.plausible_external.sessions_v1`
WHERE
  DATE(start) = @submission_date
GROUP BY
  `date`,
  entry_page,
  country_code,
  acquisition_channel,
  utm_campaign,
  browser,
  os,
  redirect_source
