-- Latest classification of each column joined to the latest review of that
-- column. Columns are listed rather than wildcarded so that a new column in
-- the restricted tables is not exposed to mozilla-confidential until someone
-- adds it here on purpose; evidence.sanitized_samples is left out.
CREATE OR REPLACE VIEW
  `moz-fx-data-shared-prod.data_governance_metadata.reviewed_column_classifications`
AS
WITH latest_classifications AS (
  SELECT
    *
  FROM
    `moz-fx-data-shared-prod.data_governance_metadata_derived.column_classifications_v1`
  QUALIFY
    ROW_NUMBER() OVER (
      PARTITION BY
        source_project,
        source_dataset,
        source_table,
        column_name
      ORDER BY
        classified_at DESC
    ) = 1
),
latest_reviews AS (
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
)
SELECT
  c.classified_at,
  c.run_id,
  c.source_project,
  c.source_dataset,
  c.source_table,
  c.column_name,
  c.data_type,
  IF(r.review_status = 'corrected', r.corrected_primary_label, c.primary_label) AS primary_label,
  c.primary_label AS model_primary_label,
  c.secondary_labels,
  c.confidence,
  c.reasoning,
  c.needs_review,
  c.matched_probe,
  c.data_sensitivity,
  c.model,
  c.taxonomy_version,
  c.input_hash,
  IF(
    c.evidence IS NULL,
    NULL,
    STRUCT(
      c.evidence.null_rate,
      c.evidence.distinct_count,
      c.evidence.is_high_cardinality,
      c.evidence.column_tier,
      c.evidence.existing_description
    )
  ) AS evidence,
  r.run_id AS reviewed_run_id,
  r.reviewer,
  r.reviewed_at,
  r.review_status,
  r.corrected_primary_label,
  r.comment AS review_comment,
  r.run_id = c.run_id AS review_is_current,
FROM
  latest_classifications AS c
LEFT JOIN
  latest_reviews AS r
  USING (source_project, source_dataset, source_table, column_name)
