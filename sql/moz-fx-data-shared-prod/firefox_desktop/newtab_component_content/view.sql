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
    AND submission_date < '2026-12-01'  -- v2 is used starting on this date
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
v1_content AS (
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
-- v2 data: built from newtab_visits_daily, which has layout_name and card_column
v2_with_layout AS (
  SELECT
    *,
    mozfun.newtab.determine_grid_layout_v1(
      layout_name IS NOT NULL,
      app_version,
      experiments
    ) AS layout_type,
  FROM
    `moz-fx-data-shared-prod.firefox_desktop_derived.newtab_component_content_v2`
  WHERE
    submission_date >= '2026-12-01'
),
v2_with_tiles_per_row AS (
  SELECT
    *,
    -- the widest column used in the visit is the number of tiles in a row
    MAX(card_column) OVER (PARTITION BY newtab_visit_id, layout_type) AS num_tiles_per_row,
  FROM
    v2_with_layout
),
v2_content AS (
  SELECT
    *,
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
        THEN num_tiles_per_row
      ELSE NULL
    END AS tile_size,
  FROM
    v2_with_tiles_per_row
)
SELECT
  submission_date,
  sample_id,
  country,
  app_version,
  client_id,
  newtab_visit_id,
  newtab_window_inner_width,
  section_position,
  is_section_followed,
  experiments,
  position,
  is_sponsored,
  format,
  impression_count,
  clicks_count,
  dismiss_count,
  thumbs_up_count,
  thumbs_down_count,
  layout_type,
  num_tiles_per_row,
  tile_size,
  row_number,
  -- not available in v1 data
  CAST(NULL AS INT64) AS inventory_count,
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
  -- not available in v2 data
  CAST(NULL AS INT64) AS newtab_window_inner_width,
  section_position,
  is_section_followed,
  experiments,
  position,
  is_sponsored,
  format,
  impression_count,
  clicks_count,
  dismiss_count,
  thumbs_up_count,
  thumbs_down_count,
  layout_type,
  num_tiles_per_row,
  tile_size,
  -- v2 uses the section number in place of row number
  section_position AS row_number,
  inventory_count,
FROM
  v2_content
