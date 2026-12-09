CREATE OR REPLACE VIEW
  `moz-fx-data-shared-prod.customer_experience.google_play_store_reviews_retrieval_index`
AS
SELECT
  reviews_with_versions.review_id,
  reviews_with_versions.Package_Name,
  reviews_with_versions.App_Version_Code,
  reviews_with_versions.App_Version_Name,
  reviews_with_versions.Reviewer_Language,
  reviews_with_versions.Device,
  reviews_with_versions.Review_Submit_Date_and_Time,
  reviews_with_versions.Review_Last_Update_Date_and_Time,
  reviews_with_versions.Star_Rating,
  reviews_with_versions.Review_Title,
  reviews_with_versions.Review_Text,
  reviews_with_versions.Developer_Reply_Date_and_Time,
  reviews_with_versions.Developer_Reply_Text,
  retrieval_index.review_summary_llm,
  retrieval_index.review_category_llm,
  retrieval_index.review_language_llm,
  retrieval_index.review_entities_llm,
  retrieval_index.review_topics_llm,
  retrieval_index.review_sentiment_score,
  retrieval_index.embedding
FROM
  (
    -- Latest version of each review.
    SELECT
      *
    FROM
      `moz-fx-data-shared-prod.google_play_store.reviews_with_versions`
    QUALIFY
      ROW_NUMBER() OVER (
        PARTITION BY
          COALESCE(review_id, review_id_generated)
        ORDER BY
          Review_Last_Update_Date_and_Time DESC,
          Developer_Reply_Date_and_Time DESC,
          _DATA_DATE DESC
      ) = 1
  ) AS reviews_with_versions
LEFT JOIN
  `moz-fx-data-shared-prod.customer_experience_derived.google_play_store_reviews_retrieval_index_v1` AS retrieval_index
  ON IF(
    reviews_with_versions.review_id IS NOT NULL,
    -- Reviews with review_id.
    retrieval_index.review_id = reviews_with_versions.review_id,
    -- Reviews without review_id: use generated_id.
    retrieval_index.review_id IS NULL
    AND retrieval_index.review_id_generated = reviews_with_versions.review_id_generated
  )
