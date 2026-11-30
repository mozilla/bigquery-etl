-- One row per classified column, pairing the latest review of the column (if
-- any) with the classification that review was made against.
--
-- For a reviewed column, the classification row is the one from the reviewed
-- run_id. For an unreviewed column, or if the reviewed run's row no longer
-- exists, it is the most recent classification (review_is_current tells the
-- two apart for reviewed columns).
CREATE OR REPLACE VIEW
  `moz-fx-data-shared-prod.data_governance_metadata.reviewed_column_classifications`
AS
WITH latest_reviews AS (
  SELECT
    *
  FROM
    `moz-fx-data-shared-prod.data_governance_metadata_derived.column_classification_reviews_v1`
  QUALIFY
    ROW_NUMBER() OVER (
      PARTITION BY
        source_project,
        source_dataset,
        source_table,
        column_name
      ORDER BY
        reviewed_at DESC
    ) = 1
),
classifications AS (
  SELECT
    c.*,
    r.run_id AS reviewed_run_id,
    r.reviewer,
    r.reviewed_at,
    r.review_status,
    r.corrected_primary_label,
    r.comment AS review_comment,
  FROM
    `moz-fx-data-shared-prod.data_governance_metadata_derived.column_classifications_v1` AS c
  LEFT JOIN
    latest_reviews AS r
    USING (source_project, source_dataset, source_table, column_name)
  -- Prefer the row from the reviewed run, then the most recent row.
  QUALIFY
    ROW_NUMBER() OVER (
      PARTITION BY
        source_project,
        source_dataset,
        source_table,
        column_name
      ORDER BY
        IFNULL(c.run_id = r.run_id, FALSE) DESC,
        c.classified_at DESC
    ) = 1
)
SELECT
  classified_at,
  run_id,
  source_project,
  source_dataset,
  source_table,
  column_name,
  data_type,
  IF(review_status = 'corrected', corrected_primary_label, primary_label) AS primary_label,
  primary_label AS model_primary_label,
  secondary_labels,
  confidence,
  reasoning,
  needs_review,
  matched_probe,
  data_sensitivity,
  model,
  taxonomy_version,
  input_hash,
  IF(
    evidence IS NULL,
    NULL,
    STRUCT(
      evidence.null_rate,
      evidence.distinct_count,
      evidence.is_high_cardinality,
      evidence.column_tier,
      evidence.existing_description
    )
  ) AS evidence,
  reviewed_run_id,
  reviewer,
  reviewed_at,
  review_status,
  corrected_primary_label,
  review_comment,
  reviewed_run_id = run_id AS review_is_current,
FROM
  classifications
