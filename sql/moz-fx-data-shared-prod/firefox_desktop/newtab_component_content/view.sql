CREATE OR REPLACE VIEW
  `moz-fx-data-shared-prod.firefox_desktop.newtab_component_content`
AS
WITH raw_content_info AS (
  SELECT
    *
  FROM
    `moz-fx-data-shared-prod.firefox_desktop_derived.newtab_component_content_v1`
  WHERE
    submission_date >= '2024-01-01'  -- earliest date in the table
    -- v1 is used unless the row is a section card on Firefox 157+ from the v2 cutover date
    AND (submission_date < '2026-12-01' OR section_position IS NULL OR app_version < 157)
),
-- the purpose of the following CTEs is to apply the necessary UDFs to get rownumber
content_and_visit_info AS (
  SELECT
    raw_content_info.*,
    mozfun.newtab.determine_grid_layout_v1(
      section_position IS NOT NULL,
      app_version,
      experiments
    ) AS layout_type,
  FROM
    raw_content_info
),
add_tiles_per_row AS (
  SELECT
    content_and_visit_info.*,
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
    content_and_visit_info
),
-- v1 data: row_number is computed from position, tile size and window width
v1_with_row_number AS (
  SELECT
    add_tiles_per_row.*,
    -- COALESCE with 0 because first element will return NULL due to range filter in partition
    -- Will always be position 0
    COALESCE(
      SAFE_CAST(
        FLOOR(
          SUM(tile_size) OVER (
            -- include layout_type in the partition because some visits
            -- have both grid and section layouts, presumably because they occured
            -- during the transition between the two
            PARTITION BY
              newtab_visit_id,
              layout_type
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
    add_tiles_per_row
),
-- aggregate v1 to the visit + layout + row level
v1_rows AS (
  SELECT
    submission_date,
    sample_id,
    country,
    -- a visit can have more than one version if it was updated during the visit
    MIN(app_version) AS app_version,
    client_id,
    newtab_visit_id,
    ANY_VALUE(newtab_window_inner_width) AS newtab_window_inner_width,
    ANY_VALUE(experiments) AS experiments,
    layout_type,
    num_tiles_per_row,
    row_number,
    SUM(impression_count) AS impression_count,
    SUM(IF(is_sponsored, impression_count, 0)) AS sponsored_content_impressions,
    -- small cards can be above the fold while ads are still partially below
    -- so filter out small card impressions to avoid double-counting inventory
    SUM(IF(format != "small-card", impression_count, 0)) AS content_impressions,
    SUM(clicks_count) AS clicks_count,
    SUM(dismiss_count) AS dismiss_count,
    SUM(thumbs_up_count) AS thumbs_up_count,
    SUM(thumbs_down_count) AS thumbs_down_count,
  FROM
    v1_with_row_number
  GROUP BY
    submission_date,
    sample_id,
    country,
    client_id,
    newtab_visit_id,
    layout_type,
    num_tiles_per_row,
    row_number
),
-- v1 inventory, using the logic from ads_derived.forecast_content_daily_inputs_v3
-- a visit row with any content impression is one space of inventory because in general there is
-- one ad per row. When there is more than one sponsored impression, add them all as inventory
v1_raw_inventory AS (
  SELECT
    *,
    IF(
      content_impressions > 0
      OR sponsored_content_impressions > 0,
      IF(sponsored_content_impressions > 1, sponsored_content_impressions, 1),
      0
    ) AS raw_inventory,
    SUM(sponsored_content_impressions) OVER (PARTITION BY newtab_visit_id) > 0 AS any_sponsored,
  FROM
    v1_rows
),
-- the inventory_placement_factor is the share of the inventory in visits with any sponsored
-- impressions that was sponsored, for the day, country, row and layout
v1_content AS (
  SELECT
    submission_date,
    sample_id,
    country,
    app_version,
    client_id,
    newtab_visit_id,
    newtab_window_inner_width,
    experiments,
    layout_type,
    num_tiles_per_row,
    row_number,
    impression_count,
    sponsored_content_impressions,
    clicks_count,
    dismiss_count,
    thumbs_up_count,
    thumbs_down_count,
    -- inventory is null when there are no sponsored impressions for the row and layout
    COALESCE(
      CAST(
        ROUND(
          raw_inventory * SAFE_DIVIDE(
            SUM(sponsored_content_impressions) OVER row_and_layout,
            SUM(IF(any_sponsored, raw_inventory, 0)) OVER row_and_layout
          )
        ) AS INT64
      ),
      0
    ) AS inventory_count,
  FROM
    v1_raw_inventory
  WINDOW
    row_and_layout AS (
      PARTITION BY
        submission_date,
        country,
        row_number,
        num_tiles_per_row,
        layout_type
    )
),
-- v2 data: built from newtab_visits_daily, which has card_column and no row_number
v2_with_layout AS (
  SELECT
    *,
    mozfun.newtab.determine_grid_layout_v1(
      section_position IS NOT NULL,
      app_version,
      experiments
    ) AS layout_type,
  FROM
    `moz-fx-data-shared-prod.firefox_desktop_derived.newtab_component_content_v2`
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
    MAX(card_column) OVER (PARTITION BY newtab_visit_id, layout_type) AS num_tiles_per_row,
  FROM
    v2_with_layout
),
-- v2 uses the section number in place of row number
v2_content AS (
  SELECT
    submission_date,
    sample_id,
    country,
    app_version,
    client_id,
    newtab_visit_id,
    ANY_VALUE(experiments) AS experiments,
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
    sample_id,
    country,
    app_version,
    client_id,
    newtab_visit_id,
    layout_type,
    num_tiles_per_row,
    section_position
)
SELECT
  submission_date,
  sample_id,
  country,
  app_version,
  client_id,
  newtab_visit_id,
  newtab_window_inner_width,
  experiments,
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
  sample_id,
  country,
  app_version,
  client_id,
  newtab_visit_id,
  CAST(NULL AS INT64) AS newtab_window_inner_width,
  experiments,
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
