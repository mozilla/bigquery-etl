-- One row per content position per newtab visit, built from the already-aggregated
-- content_position_components array in newtab_visits_daily.
-- Only Firefox version 157 and later is included.
SELECT
  submission_date,
  sample_id,
  country,
  app_version,
  client_id,
  newtab_visit_id,
  experiments,
  component.section_position,
  component.is_section_followed,
  component.layout_name,
  component.card_column,
  component.position,
  component.is_sponsored,
  component.format,
  component.is_ad_eligible_position,
  component.impression_count,
  -- an impression in an ad eligible position reflects inventory
  IF(component.is_ad_eligible_position, component.impression_count, 0) AS inventory_count,
  component.click_count AS clicks_count,
  component.dismissal_count AS dismiss_count,
  component.thumbs_up_count,
  component.thumbs_down_count,
FROM
  `moz-fx-data-shared-prod.firefox_desktop_derived.newtab_visits_daily_v2`,
  UNNEST(content_position_components) AS component
WHERE
  submission_date = @submission_date
  AND app_version >= 157
