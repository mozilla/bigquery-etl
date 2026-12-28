CREATE OR REPLACE VIEW
  `moz-fx-data-shared-prod.firefox_desktop.newtab_component_content`
AS
-- One row for each day, country, layout, row_number and combination of the visit-level
-- settings organic_content_enabled, sponsored_content_enabled and is_default_ui.
-- Rows come from v1 or v2: v1 is used for dates before 2026-12-01, for cards that are not in a
-- section and for Firefox versions below 157. v2 is used for all other rows.
-- The v1 CTEs follow ads_derived.forecast_content_daily_inputs_v3. Where a CTE has a
-- corresponding CTE in that table, the comment above it names it.
-- v1_raw_content_info corresponds to raw_content_telemetry (without the visit filters)
WITH v1_raw_content_info AS (
  SELECT
    *
  FROM
    `moz-fx-data-shared-prod.firefox_desktop_derived.newtab_component_content_v1`
  WHERE
    submission_date >= '2024-01-01'  -- earliest date in the table
    -- v1 is used unless the row is a section card on Firefox 157+ from the v2 cutover date
    AND (submission_date < '2026-12-01' OR section_position IS NULL OR app_version < 157)
),
-- visit-level settings from newtab_visits_daily. They are LEFT JOINed so rows are kept
-- when the visit is not found: newtab_visits_daily partitions expire after 775 days, while
-- the component tables do not, so the settings are NULL for older dates
visit_flags AS (
  SELECT
    submission_date,
    client_id,
    newtab_visit_id,
    organic_content_enabled,
    sponsored_content_enabled,
    is_default_ui,
  FROM
    `moz-fx-data-shared-prod.firefox_desktop_derived.newtab_visits_daily_v2`
  WHERE
    submission_date >= '2024-01-01'
),
-- the purpose of the following CTEs is to apply the necessary UDFs to get rownumber
-- forecast_content_daily_inputs_v3 takes layout_type and tiles_per_row from newtab_visits_daily
-- (its visit_info CTE). Here they are calculated from the v1 data
v1_content_and_visit_info AS (
  SELECT
    v1_raw_content_info.*,
    visit_flags.organic_content_enabled,
    visit_flags.sponsored_content_enabled,
    visit_flags.is_default_ui,
    mozfun.newtab.determine_grid_layout_v1(
      section_position IS NOT NULL,
      app_version,
      experiments
    ) AS layout_type,
  FROM
    v1_raw_content_info
  LEFT JOIN
    visit_flags
    USING (submission_date, client_id, newtab_visit_id)
),
-- tile_size corresponds to tile_size in raw_content_telemetry in forecast_content_daily_inputs_v3
v1_add_tiles_per_row AS (
  SELECT
    v1_content_and_visit_info.*,
    mozfun.newtab.determine_tiles_per_row_v2(
      layout_type,
      newtab_window_inner_width
    ) AS num_tiles_per_row,
    -- get the size of the tiles used in rownumber calc
    CASE
    -- for non-sections, all have a size of 1
      WHEN layout_type != 'SECTION_GRID'
        THEN 1
      WHEN format IN ("spoc", "rectangle", "medium-card")
        THEN 1
    -- it takes two small-card to fill a medium-card spot
      WHEN format = 'small-card'
        THEN 0.5
    -- large cards fill two spots
      WHEN format = 'large-card'
        THEN 2
    -- billboard fills the entire row
      WHEN format = 'billboard'
        THEN mozfun.newtab.determine_tiles_per_row_v2(layout_type, newtab_window_inner_width)
      ELSE NULL
    END AS tile_size
  FROM
    v1_content_and_visit_info
),
-- v1 data: row_number is computed from position, tile size and window width
-- corresponds to component_telemetry_with_rownum in forecast_content_daily_inputs_v3
v1_with_row_number AS (
  SELECT
    v1_add_tiles_per_row.*,
    -- COALESCE with 0 because first element will return NULL due to range filter in partition
    -- Will always be position 0
    COALESCE(
      SAFE_CAST(
        FLOOR(
          SUM(tile_size) OVER (
            -- include layout_type in the partition because some visits
            -- have both grid and section layouts, presumably because they occured
            -- during the transition between the two
            -- country and submission_date make the partition more robust, and let
            -- date filters on the view reach the underlying table
            PARTITION BY
              newtab_visit_id,
              layout_type,
              country,
              submission_date
            ORDER BY
              position
            -- do not include row in sum, because the last element in the row will
            -- sum to a multiple of the row number, and dividing will give the next row
            RANGE BETWEEN
              UNBOUNDED PRECEDING
              AND 1 PRECEDING
          ) / num_tiles_per_row
        ) AS INT
      ),
      0
    ) AS row_number
  FROM
    v1_add_tiles_per_row
),
-- aggregate v1 to the visit + layout + row level, which is needed for the visit-level inventory
-- corresponds to telemetry_by_row_and_layout_visit in forecast_content_daily_inputs_v3
v1_rows AS (
  SELECT
    submission_date,
    country,
    newtab_visit_id,
    organic_content_enabled,
    sponsored_content_enabled,
    is_default_ui,
    layout_type,
    num_tiles_per_row,
    row_number,
    SUM(impression_count) AS impression_count,
    SUM(IF(is_sponsored, impression_count, 0)) AS sponsored_content_impressions,
    -- small cards can be above the fold while ads are still partially below
    -- so filter out small card impressions to avoid double-counting inventory
    -- this will also filter out cards with a NULL format
    SUM(IF(format != "small-card", impression_count, 0)) AS content_impressions,
    SUM(clicks_count) AS clicks_count,
    SUM(dismiss_count) AS dismiss_count,
    SUM(thumbs_up_count) AS thumbs_up_count,
    SUM(thumbs_down_count) AS thumbs_down_count,
  FROM
    v1_with_row_number
  GROUP BY
    submission_date,
    country,
    newtab_visit_id,
    organic_content_enabled,
    sponsored_content_enabled,
    is_default_ui,
    layout_type,
    num_tiles_per_row,
    row_number
),
-- a visit row with any content impression is one space of inventory because in general there
-- is one ad per row. When there is more than one sponsored impression, add them all as inventory
-- raw_inventory corresponds to raw_inventory in telemetry_by_row_and_layout and any_sponsored
-- to visit_has_sponsored in forecast_content_daily_inputs_v3
v1_visit_inventory AS (
  SELECT
    *,
    IF(
      content_impressions > 0
      OR sponsored_content_impressions > 0,
      IF(sponsored_content_impressions > 1, sponsored_content_impressions, 1),
      0
    ) AS raw_inventory,
    SUM(sponsored_content_impressions) OVER (
      PARTITION BY
        newtab_visit_id,
        country,
        submission_date
    ) > 0 AS any_sponsored,
  FROM
    v1_rows
),
-- aggregate across visits to the day + country + settings + layout + row level
-- corresponds to telemetry_by_row_and_layout in forecast_content_daily_inputs_v3
v1_by_row_and_layout AS (
  SELECT
    submission_date,
    country,
    organic_content_enabled,
    sponsored_content_enabled,
    is_default_ui,
    layout_type,
    num_tiles_per_row,
    row_number,
    SUM(impression_count) AS impression_count,
    SUM(sponsored_content_impressions) AS sponsored_content_impressions,
    SUM(clicks_count) AS clicks_count,
    SUM(dismiss_count) AS dismiss_count,
    SUM(thumbs_up_count) AS thumbs_up_count,
    SUM(thumbs_down_count) AS thumbs_down_count,
    SUM(raw_inventory) AS raw_inventory,
    -- inventory in visits with any sponsored impressions, the denominator of the
    -- inventory_placement_factor
    SUM(IF(any_sponsored, raw_inventory, 0)) AS inventory_when_sponsored,
  FROM
    v1_visit_inventory
  GROUP BY
    submission_date,
    country,
    organic_content_enabled,
    sponsored_content_enabled,
    is_default_ui,
    layout_type,
    num_tiles_per_row,
    row_number
),
-- inventory_placement_factor = sponsored impressions / inventory in visits with any sponsored
-- impressions. inventory = raw_inventory * factor
-- corresponds to telemetry_by_row_and_layout_w_inventory in forecast_content_daily_inputs_v3
v1_content AS (
  SELECT
    * EXCEPT (raw_inventory, inventory_when_sponsored),
    -- the factor is undefined, and inventory is 0, when there is no inventory in visits with
    -- sponsored impressions. CAST rounds to the nearest whole number
    -- the rounding is done once for each day, country, settings, layout and row. The forecast
    -- table rounds once for each day, country, layout and row
    COALESCE(
      CAST(
        SAFE_DIVIDE(
          sponsored_content_impressions,
          inventory_when_sponsored
        ) * raw_inventory AS INT64
      ),
      0
    ) AS inventory_count,
  FROM
    v1_by_row_and_layout
),
-- v2 data: built from newtab_visits_daily, which has card_column and no row_number
v2_with_layout AS (
  SELECT
    v2.*,
    visit_flags.organic_content_enabled,
    visit_flags.sponsored_content_enabled,
    visit_flags.is_default_ui,
    mozfun.newtab.determine_grid_layout_v1(
      section_position IS NOT NULL,
      app_version,
      experiments
    ) AS layout_type,
  FROM
    `moz-fx-data-shared-prod.firefox_desktop_derived.newtab_component_content_v2` AS v2
  LEFT JOIN
    visit_flags
    USING (submission_date, client_id, newtab_visit_id)
  WHERE
    -- the inverse of the conditions that select v1 data
    submission_date >= '2026-12-01'
    AND section_position IS NOT NULL
    AND app_version >= 157
),
v2_with_tiles_per_row AS (
  SELECT
    *,
    -- the widest column used in the visit is the number of tiles in a row
    MAX(card_column) OVER (
      PARTITION BY
        newtab_visit_id,
        layout_type,
        country,
        submission_date
    ) AS num_tiles_per_row,
  FROM
    v2_with_layout
),
-- v2 uses the section number in place of row number
-- aggregate across visits to the day + country + settings + layout + row level
v2_content AS (
  SELECT
    submission_date,
    country,
    organic_content_enabled,
    sponsored_content_enabled,
    is_default_ui,
    layout_type,
    num_tiles_per_row,
    section_position AS row_number,
    SUM(impression_count) AS impression_count,
    SUM(IF(is_sponsored, impression_count, 0)) AS sponsored_content_impressions,
    SUM(clicks_count) AS clicks_count,
    SUM(dismiss_count) AS dismiss_count,
    SUM(thumbs_up_count) AS thumbs_up_count,
    SUM(thumbs_down_count) AS thumbs_down_count,
    SUM(inventory_count) AS inventory_count,
  FROM
    v2_with_tiles_per_row
  GROUP BY
    submission_date,
    country,
    organic_content_enabled,
    sponsored_content_enabled,
    is_default_ui,
    layout_type,
    num_tiles_per_row,
    section_position
),
-- v1 and v2 can both have rows for the same day, country, settings, layout and row, so sum them to
-- make sure there is one row for each combination of dimensions
combined AS (
  SELECT
    submission_date,
    country,
    organic_content_enabled,
    sponsored_content_enabled,
    is_default_ui,
    layout_type,
    num_tiles_per_row,
    row_number,
    impression_count,
    sponsored_content_impressions,
    clicks_count,
    dismiss_count,
    thumbs_up_count,
    thumbs_down_count,
    inventory_count,
  FROM
    v1_content
  UNION ALL
  SELECT
    submission_date,
    country,
    organic_content_enabled,
    sponsored_content_enabled,
    is_default_ui,
    layout_type,
    num_tiles_per_row,
    row_number,
    impression_count,
    sponsored_content_impressions,
    clicks_count,
    dismiss_count,
    thumbs_up_count,
    thumbs_down_count,
    inventory_count,
  FROM
    v2_content
)
SELECT
  submission_date,
  country,
  organic_content_enabled,
  sponsored_content_enabled,
  is_default_ui,
  layout_type,
  num_tiles_per_row,
  row_number,
  SUM(impression_count) AS impression_count,
  SUM(sponsored_content_impressions) AS sponsored_content_impressions,
  SUM(clicks_count) AS clicks_count,
  SUM(dismiss_count) AS dismiss_count,
  SUM(thumbs_up_count) AS thumbs_up_count,
  SUM(thumbs_down_count) AS thumbs_down_count,
  SUM(inventory_count) AS inventory_count,
FROM
  combined
GROUP BY
  submission_date,
  country,
  organic_content_enabled,
  sponsored_content_enabled,
  is_default_ui,
  layout_type,
  num_tiles_per_row,
  row_number
