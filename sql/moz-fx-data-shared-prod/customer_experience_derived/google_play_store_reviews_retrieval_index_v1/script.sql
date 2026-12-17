{% set llm_model = 'gemini-3.8-flash' %}
{% set embedding_model = 'gemini-embedding-001' %}
{% set sentiment_bound = 1 %}
{% set review_categories = ['complaint', 'bug', 'request', 'praise', 'question'] %}
{% set prompt_version = 'v1' %}
{#- Look back 7 days for review versions. -#}
{% set lookback_days = 6 %}
{% set discarded_tag = 'An incoming row without review_id and with the same hash_id was discarded due to missing review_id' %}
{#- Block assignment: one instruction per line. Rendered into a triple-quoted SQL string,
    which allows embedded newlines. Instructions go after the review text, following
    https://aistudio.google.com/docs/prompting-strategies: "supply all the context first.
    Place your specific instructions or questions at the very end of the prompt."
    format:off avoids reformatting this text as SQL.
    Avoid using backslashes and triple quotes in this prompt so it renders correctly. -#}
-- format:off
{% set review_prompt -%}
You are analyzing a single user review of a Mozilla app, published on the Google Play Store.
The input contains the review title and body only.
Reviews are short, informal, may be written in any language, and often mix praise, complaints, bug reports and feature requests.
Base every field on the review text only. Do not infer anything from a star rating, the app listing, or developer replies, which are not provided.
Interpret the review using context and cues to distinguish literal meaning from sarcasm, irony, or exaggeration.
Always prefer the interpretation that is best supported by the evidence.
Extract the following fields and return them as structured data:
review_summary_llm: maximum 8 words, clear, factual, in English, describing the main point of the review.
review_category_llm: exactly one of [{{ review_categories | join(', ') }}], written exactly as shown, lowercase. Return only one of these values and no other value. Use "bug" for something that does not work, including problems that started after an update.
review_language_llm: BCP 47 tag with language and region, e.g. en-US, zh-CN. When the region cannot be determined, use the most common region for that language. For an unknown language use und.
review_entities_llm: array of up to 3 important normalized entities (e.g. product names, features, error codes, companies, websites) that the review is about, short, deduplicated.
review_topics_llm: array of up to 3 broad product areas, preferably 1 word, maximum 2 words each, reusable across similar texts, suitable as classification labels (e.g. ui, updates, privacy, tabs, performance).
review_sentiment_score: float from -{{ sentiment_bound }} to {{ sentiment_bound }} where -{{ sentiment_bound }} is very negative, 0 is neutral, {{ sentiment_bound }} is very positive. A question or request for help that only asks how to use a feature, where a feature is, or about its release timing is neutral (around 0) unless the text expresses frustration or criticism.
If a field cannot be determined, return null; for arrays, return an empty array. Never return the text 'null' or an empty string.
{%- endset %}
-- format:on
-- hash_id: identifies a review that has no review_id.
-- WARNING: do not change this formula. Stored rows are matched on the value it returns.
CREATE TEMP FUNCTION hash_id(
  Package_Name STRING,
  Review_Submit_Millis_Since_Epoch INT64,
  Device STRING,
  Reviewer_Language STRING
)
RETURNS STRING AS (
  TO_HEX(
    SHA256(
      TO_JSON_STRING(
        STRUCT(Package_Name, Review_Submit_Millis_Since_Epoch, Device, Reviewer_Language)
      )
    )
  )
);

-- Incoming reviews: all rows ingested in the 7 days up to @submission_date, most recent version
-- per review_id, or per hash_id when there is no review_id.
-- The review_id is extracted from Review_Link.
CREATE TEMP TABLE
  incoming
AS
SELECT
  REGEXP_EXTRACT(Review_Link, r'(?i)reviewid=([^&#]+)') AS review_id,
  hash_id(Package_Name, Review_Submit_Millis_Since_Epoch, Device, Reviewer_Language) AS hash_id,
  Package_Name,
  App_Version_Code,
  App_Version_Name,
  Reviewer_Language,
  Device,
  Review_Submit_Millis_Since_Epoch,
  Review_Submit_Date_and_Time,
  Review_Last_Update_Date_and_Time,
  Developer_Reply_Date_and_Time,
  Star_Rating,
  Review_Title,
  Review_Text,
  Developer_Reply_Text,
  Review_Link,
  _DATA_DATE,
  IFNULL(Review_Title, '') AS title_text,
  IFNULL(Review_Text, '') AS body_text
FROM
  `moz-fx-data-shared-prod.google_play_store.reviews`
WHERE
  _DATA_DATE
  BETWEEN DATE_SUB(@submission_date, INTERVAL {{ lookback_days }} DAY)
  AND @submission_date
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY
      COALESCE(
        REGEXP_EXTRACT(Review_Link, r'(?i)reviewid=([^&#]+)'),
        hash_id(Package_Name, Review_Submit_Millis_Since_Epoch, Device, Reviewer_Language)
      )
    ORDER BY
      Review_Last_Update_Date_and_Time DESC,
      Developer_Reply_Date_and_Time DESC,
      _DATA_DATE DESC
  ) = 1;

-- Stored rows: the whole history, only the fields needed to classify the incoming rows.
CREATE TEMP TABLE
  stored
AS
SELECT
  review_id,
  hash_id
FROM
  `moz-fx-data-shared-prod.customer_experience_derived.google_play_store_reviews_retrieval_index_v1`;

-- Action for each incoming row, in the order of the rules in README.md "How we solve the absence of review ID and minimize duplication".
-- With review_id: update_by_review_id, replace_by_hash_id, insert_with_review_id. Without: discard_by_hash_id, update_by_hash_id, insert_without_review_id.
CREATE TEMP TABLE
  classified
AS
SELECT
  incoming.*,
  CASE
    WHEN incoming.review_id IS NOT NULL
      THEN
        CASE
          WHEN EXISTS (SELECT 1 FROM stored WHERE stored.review_id = incoming.review_id)
            THEN 'update_by_review_id'
          WHEN EXISTS (
              SELECT
                1
              FROM
                stored
              WHERE
                stored.review_id IS NULL
                AND stored.hash_id = incoming.hash_id
            )
            THEN 'replace_by_hash_id'
          ELSE 'insert_with_review_id'
        END
    ELSE
      CASE
        WHEN EXISTS (
            SELECT
              1
            FROM
              stored
            WHERE
              stored.review_id IS NOT NULL
              AND stored.hash_id = incoming.hash_id
          )
          THEN 'discard_by_hash_id'
        WHEN EXISTS (
            SELECT
              1
            FROM
              stored
            WHERE
              stored.review_id IS NULL
              AND stored.hash_id = incoming.hash_id
          )
          THEN 'update_by_hash_id'
        ELSE 'insert_without_review_id'
      END
  END AS action
FROM
  incoming;

-- Stored rows with review_id whose hash_id matched a discarded incoming row.
CREATE TEMP TABLE
  stored_review_ids_to_tag
AS
SELECT DISTINCT
  stored.review_id
FROM
  stored
JOIN
  classified
  ON stored.hash_id = classified.hash_id
WHERE
  classified.action = 'discard_by_hash_id'
  AND stored.review_id IS NOT NULL;

-- Delete, merge, tag and the duplicate check run in one transaction: when a review_id would be
-- stored twice, the check fails and nothing from this run is saved.
BEGIN TRANSACTION;

-- Replace: the stored rows without review_id with the same hash_id as an incoming row to replace
-- are deleted; the incoming rows are inserted by the MERGE below.
DELETE FROM
  `moz-fx-data-shared-prod.customer_experience_derived.google_play_store_reviews_retrieval_index_v1`
WHERE
  review_id IS NULL
  AND hash_id IN (SELECT hash_id FROM classified WHERE action = 'replace_by_hash_id');

MERGE INTO
  `moz-fx-data-shared-prod.customer_experience_derived.google_play_store_reviews_retrieval_index_v1` AS target
  USING (
    WITH reviews_to_merge AS (
      SELECT
        *,
        LENGTH(TRIM(CONCAT(title_text, body_text))) > 0
        AND action IN ('replace_by_hash_id', 'insert_with_review_id') AS run_llm
      FROM
        classified
      WHERE
        action != 'discard_by_hash_id'
    ),
    reviews_llm AS (
      SELECT
        review_id,
        AI.GENERATE(
          prompt => CONCAT(
            'Title: ',
            title_text,
            '\n',
            'Content: ',
            body_text,
            '\n\n',
            '''{{ review_prompt }}'''
          ),
          endpoint => '{{ llm_model }}',
          output_schema => 'review_summary_llm STRING, review_category_llm STRING, review_language_llm STRING, review_entities_llm ARRAY<STRING>, review_topics_llm ARRAY<STRING>, review_sentiment_score FLOAT64'
        ) AS llm_result
      FROM
        reviews_to_merge
      WHERE
        run_llm
    ),
    reviews_embedding AS (
      SELECT
        review_id,
        AI.EMBED(
          CONCAT(title_text, ' ', body_text),
          endpoint => '{{ embedding_model }}'
        ).result AS embedding
      FROM
        reviews_to_merge
      WHERE
        run_llm
    )
    SELECT
      reviews_to_merge.action,
      reviews_to_merge.review_id,
      reviews_to_merge.hash_id,
      reviews_to_merge.Package_Name,
      reviews_to_merge.App_Version_Code,
      reviews_to_merge.App_Version_Name,
      reviews_to_merge.Reviewer_Language,
      reviews_to_merge.Device,
      reviews_to_merge.Review_Submit_Millis_Since_Epoch,
      reviews_to_merge.Review_Submit_Date_and_Time,
      reviews_to_merge.Review_Last_Update_Date_and_Time,
      reviews_to_merge.Developer_Reply_Date_and_Time,
      reviews_to_merge.Star_Rating,
      reviews_to_merge.Review_Title,
      reviews_to_merge.Review_Text,
      reviews_to_merge.Developer_Reply_Text,
      reviews_to_merge.Review_Link,
      reviews_to_merge._DATA_DATE,
      IF(
        IFNULL(LOWER(TRIM(reviews_llm.llm_result.review_summary_llm)), '') IN ('', 'null'),
        NULL,
        TRIM(reviews_llm.llm_result.review_summary_llm)
      ) AS review_summary_llm,
      IF(
        IFNULL(LOWER(TRIM(reviews_llm.llm_result.review_category_llm)), '') IN ('', 'null'),
        NULL,
        LOWER(TRIM(reviews_llm.llm_result.review_category_llm))
      ) AS review_category_llm,
      IF(
        IFNULL(LOWER(TRIM(reviews_llm.llm_result.review_language_llm)), '') IN ('', 'null'),
        NULL,
        TRIM(reviews_llm.llm_result.review_language_llm)
      ) AS review_language_llm,
      ARRAY(
        SELECT
          LOWER(TRIM(e))
        FROM
          UNNEST(reviews_llm.llm_result.review_entities_llm) AS e
          WITH OFFSET AS pos
        WHERE
          IFNULL(LOWER(TRIM(e)), '') NOT IN ('', 'null')
        ORDER BY
          pos
        LIMIT
          3
      ) AS review_entities_llm,
      ARRAY(
        SELECT
          LOWER(TRIM(t))
        FROM
          UNNEST(reviews_llm.llm_result.review_topics_llm) AS t
          WITH OFFSET AS pos
        WHERE
          IFNULL(LOWER(TRIM(t)), '') NOT IN ('', 'null')
        ORDER BY
          pos
        LIMIT
          3
      ) AS review_topics_llm,
      IF(
        reviews_llm.llm_result.review_sentiment_score
        BETWEEN - {{ sentiment_bound }}
        AND {{ sentiment_bound }},
        reviews_llm.llm_result.review_sentiment_score,
        NULL
      ) AS review_sentiment_score,
      reviews_embedding.embedding,
      STRUCT(
        ['Review_Title', 'Review_Text'] AS input_fields,
        LENGTH(reviews_to_merge.title_text) + LENGTH(
          reviews_to_merge.body_text
        ) AS input_char_count,
        IF(reviews_to_merge.run_llm, '{{ llm_model }}', NULL) AS model_version,
        IF(reviews_to_merge.run_llm, '{{ embedding_model }}', NULL) AS embedding_version,
        IF(reviews_to_merge.run_llm, '{{ prompt_version }}', NULL) AS prompt_version,
        CURRENT_TIMESTAMP() AS analysis_timestamp,
        reviews_embedding.embedding IS NOT NULL AS embedding_succeeded,
        IF(
          NOT reviews_to_merge.run_llm,
          ['no_text'],
          ARRAY_CONCAT(
            IF(
              LENGTH(reviews_llm.llm_result.status) > 0,
              [
                CONCAT(
                  'Error ',
                  IFNULL(reviews_llm.llm_result.status, ''),
                  ':',
                  TO_JSON_STRING(reviews_llm.llm_result.full_response)
                )
              ],
              []
            ),
            IF(reviews_embedding.embedding IS NULL, ['embedding_missing'], []),
            IF(
              IFNULL(LOWER(TRIM(reviews_llm.llm_result.review_summary_llm)), '') IN ('', 'null'),
              ['review_summary_llm_missing'],
              []
            ),
            IF(
              IFNULL(LOWER(TRIM(reviews_llm.llm_result.review_category_llm)), '') IN ('', 'null'),
              ['review_category_llm_missing'],
              []
            ),
            IF(
              IFNULL(LOWER(TRIM(reviews_llm.llm_result.review_category_llm)), '') NOT IN (
                '',
                'null'
              )
              AND LOWER(TRIM(reviews_llm.llm_result.review_category_llm)) NOT IN UNNEST(
                [
                  {% for c in review_categories %}
                    '{{ c }}'
                    {% if not loop.last %},
                    {% endif %}
                  {% endfor %}
                ]
              ),
              ['review_category_llm_not_allowed'],
              []
            ),
            IF(
              IFNULL(LOWER(TRIM(reviews_llm.llm_result.review_language_llm)), '') IN ('', 'null'),
              ['review_language_llm_missing'],
              []
            ),
            IF(
              reviews_llm.llm_result.review_sentiment_score IS NULL,
              ['review_sentiment_score_missing'],
              []
            ),
            IF(
              reviews_llm.llm_result.review_sentiment_score NOT BETWEEN - {{ sentiment_bound }}
              AND {{ sentiment_bound }},
              ['review_sentiment_score_out_of_range'],
              []
            ),
            IF(
              reviews_llm.llm_result.review_entities_llm IS NULL
              OR ARRAY_LENGTH(reviews_llm.llm_result.review_entities_llm) = 0,
              ['review_entities_llm_missing'],
              []
            ),
            IF(
              ARRAY_LENGTH(reviews_llm.llm_result.review_entities_llm) > 3,
              ['review_entities_llm_over_limit'],
              []
            ),
            IF(
              EXISTS (
                SELECT
                  1
                FROM
                  UNNEST(reviews_llm.llm_result.review_entities_llm) t
                WHERE
                  IFNULL(LOWER(TRIM(t)), '') IN ('', 'null')
              ),
              ['review_entities_llm_has_empty_elements'],
              []
            ),
            IF(
              reviews_llm.llm_result.review_topics_llm IS NULL
              OR ARRAY_LENGTH(reviews_llm.llm_result.review_topics_llm) = 0,
              ['review_topics_llm_missing'],
              []
            ),
            IF(
              ARRAY_LENGTH(reviews_llm.llm_result.review_topics_llm) > 3,
              ['review_topics_llm_over_limit'],
              []
            ),
            IF(
              EXISTS (
                SELECT
                  1
                FROM
                  UNNEST(reviews_llm.llm_result.review_topics_llm) t
                WHERE
                  IFNULL(LOWER(TRIM(t)), '') IN ('', 'null')
              ),
              ['review_topics_llm_has_empty_elements'],
              []
            )
          )
        ) AS failure_reasons
      ) AS metadata
    FROM
      reviews_to_merge
    LEFT JOIN
      reviews_llm
      USING (review_id)
    LEFT JOIN
      reviews_embedding
      USING (review_id)
  ) AS source
  ON (
    (source.action = 'update_by_review_id' AND target.review_id = source.review_id)
    OR (
      source.action = 'update_by_hash_id'
      AND target.review_id IS NULL
      AND target.hash_id = source.hash_id
    )
  )
-- Incoming row with review_id, stored row with the same review_id, incoming version is newer:
-- update all fields except title, text, creation dates and LLM fields.
WHEN MATCHED
  AND source.action = 'update_by_review_id'
  AND IFNULL(source.Review_Last_Update_Date_and_Time, TIMESTAMP '0001-01-01') >= IFNULL(
    target.Review_Last_Update_Date_and_Time,
    TIMESTAMP '0001-01-01'
  )
  AND (
    target.Review_Last_Update_Date_and_Time IS DISTINCT FROM source.Review_Last_Update_Date_and_Time
    OR target.Developer_Reply_Date_and_Time IS DISTINCT FROM source.Developer_Reply_Date_and_Time
  )
THEN
  UPDATE
  SET
    hash_id = source.hash_id,
    Package_Name = source.Package_Name,
    App_Version_Code = source.App_Version_Code,
    App_Version_Name = source.App_Version_Name,
    Reviewer_Language = source.Reviewer_Language,
    Device = source.Device,
    Review_Last_Update_Date_and_Time = source.Review_Last_Update_Date_and_Time,
    Developer_Reply_Date_and_Time = source.Developer_Reply_Date_and_Time,
    Star_Rating = source.Star_Rating,
    Developer_Reply_Text = source.Developer_Reply_Text,
    Review_Link = source.Review_Link,
    _DATA_DATE = source._DATA_DATE,
    metadata.analysis_timestamp = CURRENT_TIMESTAMP()
-- Incoming row without review_id, stored row without review_id with the same hash_id, incoming
-- version is newer: update all fields except creation dates.
  WHEN MATCHED
    AND source.action = 'update_by_hash_id'
    AND IFNULL(source.Review_Last_Update_Date_and_Time, TIMESTAMP '0001-01-01') >= IFNULL(
      target.Review_Last_Update_Date_and_Time,
      TIMESTAMP '0001-01-01'
    )
    AND (
      target.Review_Last_Update_Date_and_Time IS DISTINCT FROM source.Review_Last_Update_Date_and_Time
      OR target.Developer_Reply_Date_and_Time IS DISTINCT FROM source.Developer_Reply_Date_and_Time
    )
THEN
  UPDATE
  SET
    App_Version_Code = source.App_Version_Code,
    App_Version_Name = source.App_Version_Name,
    Review_Last_Update_Date_and_Time = source.Review_Last_Update_Date_and_Time,
    Developer_Reply_Date_and_Time = source.Developer_Reply_Date_and_Time,
    Star_Rating = source.Star_Rating,
    Review_Title = source.Review_Title,
    Review_Text = source.Review_Text,
    Developer_Reply_Text = source.Developer_Reply_Text,
    Review_Link = source.Review_Link,
    _DATA_DATE = source._DATA_DATE,
    metadata.analysis_timestamp = CURRENT_TIMESTAMP()
-- Replace and inserts: insert the incoming row.
  WHEN NOT MATCHED
    AND source.action IN ('replace_by_hash_id', 'insert_with_review_id', 'insert_without_review_id')
THEN
  INSERT
    (
      review_id,
      hash_id,
      Package_Name,
      App_Version_Code,
      App_Version_Name,
      Reviewer_Language,
      Device,
      Review_Submit_Millis_Since_Epoch,
      Review_Submit_Date_and_Time,
      Review_Last_Update_Date_and_Time,
      Developer_Reply_Date_and_Time,
      Star_Rating,
      Review_Title,
      Review_Text,
      Developer_Reply_Text,
      Review_Link,
      _DATA_DATE,
      review_summary_llm,
      review_category_llm,
      review_language_llm,
      review_entities_llm,
      review_topics_llm,
      review_sentiment_score,
      embedding,
      metadata
    )
  VALUES
    (
      source.review_id,
      source.hash_id,
      source.Package_Name,
      source.App_Version_Code,
      source.App_Version_Name,
      source.Reviewer_Language,
      source.Device,
      source.Review_Submit_Millis_Since_Epoch,
      source.Review_Submit_Date_and_Time,
      source.Review_Last_Update_Date_and_Time,
      source.Developer_Reply_Date_and_Time,
      source.Star_Rating,
      source.Review_Title,
      source.Review_Text,
      source.Developer_Reply_Text,
      source.Review_Link,
      source._DATA_DATE,
      source.review_summary_llm,
      source.review_category_llm,
      source.review_language_llm,
      source.review_entities_llm,
      source.review_topics_llm,
      source.review_sentiment_score,
      source.embedding,
      source.metadata
    );

-- Discard: the stored row with review_id whose hash_id matched gets the tag, once.
  UPDATE
    `moz-fx-data-shared-prod.customer_experience_derived.google_play_store_reviews_retrieval_index_v1`
  SET
    metadata.failure_reasons = ARRAY_CONCAT(
      IFNULL(metadata.failure_reasons, []),
      ['{{ discarded_tag }}']
    )
  WHERE
    review_id IN (SELECT review_id FROM stored_review_ids_to_tag)
    AND '{{ discarded_tag }}' NOT IN UNNEST(IFNULL(metadata.failure_reasons, []));

-- Duplicate check: a review_id is stored only once. When it fails, the transaction is rolled back.
  ASSERT (
    SELECT
      COUNT(*)
    FROM
      (
        SELECT
          review_id
        FROM
          `moz-fx-data-shared-prod.customer_experience_derived.google_play_store_reviews_retrieval_index_v1`
        WHERE
          review_id IS NOT NULL
        GROUP BY
          review_id
        HAVING
          COUNT(*) > 1
      )
  ) = 0
  AS
    'Error: possible duplicate. A review_id would be ingested more than once in google_play_store_reviews_retrieval_index_v1.';

  COMMIT TRANSACTION;
