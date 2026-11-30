-- Columns are listed rather than wildcarded so that a new column in the
-- restricted table is not exposed to mozilla-confidential until someone adds
-- it here on purpose.
CREATE OR REPLACE VIEW
  `moz-fx-data-shared-prod.data_governance_metadata.column_classification_reviews`
AS
SELECT
  run_id,
  source_project,
  source_dataset,
  source_table,
  column_name,
  reviewer,
  reviewed_at,
  review_status,
  corrected_primary_label,
  comment,
FROM
  `moz-fx-data-shared-prod.data_governance_metadata_derived.column_classification_reviews_v1`
