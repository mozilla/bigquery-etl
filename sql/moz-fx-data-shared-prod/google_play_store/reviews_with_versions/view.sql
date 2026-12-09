CREATE OR REPLACE VIEW
  `moz-fx-data-shared-prod.google_play_store.reviews_with_versions`
AS
WITH reviews_with_link_id AS (
  SELECT
    *,
    REGEXP_EXTRACT(Review_Link, r'(?i)reviewid=([^&#]+)') AS link_review_id,
    -- Generated hash ID per review version, with or without a link.
    TO_HEX(
      SHA256(
        TO_JSON_STRING(
          STRUCT(Package_Name, Review_Submit_Millis_Since_Epoch, Device, Reviewer_Language)
        )
      )
    ) AS review_id_generated
  FROM
    `moz-fx-data-shared-prod.google_play_store.reviews`
),
-- Review ID from the link of the latest version, for reviews with link available.
latest_link_ids AS (
  SELECT
    review_id_generated,
    ARRAY_AGG(
      link_review_id
      ORDER BY
        Review_Last_Update_Date_and_Time DESC,
        Developer_Reply_Date_and_Time DESC,
        _DATA_DATE DESC
      LIMIT
        1
    )[OFFSET(0)] AS latest_link_review_id
  FROM
    reviews_with_link_id
  WHERE
    link_review_id IS NOT NULL
  GROUP BY
    review_id_generated
)
SELECT
  COALESCE(reviews_with_link_id.link_review_id, latest_link_ids.latest_link_review_id) AS review_id,
  review_id_generated,
  reviews_with_link_id.* EXCEPT (link_review_id, review_id_generated)
FROM
  reviews_with_link_id
LEFT JOIN
  latest_link_ids
  USING (review_id_generated)
-- Deduplicate review versions that are reported more than once by the Play Store
-- e.g. reported in multiple days without changes.
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY
      review_id_generated,
      Review_Last_Update_Date_and_Time,
      Developer_Reply_Date_and_Time
    ORDER BY
      _DATA_DATE DESC
  ) = 1
