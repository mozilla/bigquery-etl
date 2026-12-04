{% set llm_model = 'gemini-3.8-flash' %}
{% set embedding_model = 'gemini-embedding-001' %}
{% set sentiment_bound = 1 %}
{% set review_categories = ['complaint', 'bug', 'request', 'praise', 'question'] %}
{% set prompt_version = 'v1' %}
{#- Look back 7 days for review versions. -#}
{% set lookback_days = 6 %}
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
-- Index partitions (submit dates) that hold, or will hold, the reviews processed in this run.
DECLARE partitions_to_merge ARRAY<DATE>;

-- Latest version of each review with a version ingested within the 7 days.
-- Rows without review_id are identified with a generated hash id: review_id_generated
-- review_id is extracted from the review link.
CREATE TEMP TABLE
  latest_reviews
AS
WITH review_versions AS (
  SELECT
    TO_HEX(
      SHA256(
        TO_JSON_STRING(
          STRUCT(Package_Name, Review_Submit_Millis_Since_Epoch, Device, Reviewer_Language)
        )
      )
    ) AS review_id_generated,
    REGEXP_EXTRACT(Review_Link, r'(?i)reviewid=([^&#]+)') AS review_id,
    Review_Submit_Date_and_Time,
    Review_Last_Update_Date_and_Time,
    Developer_Reply_Date_and_Time,
    Review_Title,
    Review_Text,
    _DATA_DATE
  FROM
    `moz-fx-data-shared-prod.google_play_store.reviews`
  WHERE
    _DATA_DATE
    BETWEEN DATE_SUB(@submission_date, INTERVAL {{ lookback_days }} DAY)
    AND @submission_date
)
SELECT
  review_id_generated,
  FIRST_VALUE(review_id IGNORE NULLS) OVER (
    PARTITION BY
      review_id_generated
    ORDER BY
      Review_Last_Update_Date_and_Time DESC,
      Developer_Reply_Date_and_Time DESC,
      _DATA_DATE DESC
    ROWS BETWEEN
      UNBOUNDED PRECEDING
      AND UNBOUNDED FOLLOWING
  ) AS review_id,
  Review_Submit_Date_and_Time,
  Review_Last_Update_Date_and_Time,
  Developer_Reply_Date_and_Time,
  Review_Title,
  Review_Text,
  IFNULL(Review_Title, '') AS title_text,
  IFNULL(Review_Text, '') AS body_text
FROM
  review_versions
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY
      COALESCE(review_id, review_id_generated)
    ORDER BY
      Review_Last_Update_Date_and_Time DESC,
      Developer_Reply_Date_and_Time DESC,
      _DATA_DATE DESC
  ) = 1;

-- Submit dates of the incoming reviews and of the stored rows of the same reviews, so the
-- merge reads only these partitions.
SET
  partitions_to_merge = (
    SELECT
      ARRAY_AGG(DISTINCT submit_date IGNORE NULLS)
    FROM
      (
        SELECT
          DATE(Review_Submit_Date_and_Time) AS submit_date
        FROM
          latest_reviews
        UNION ALL
        SELECT
          DATE(stored.Review_Submit_Date_and_Time) AS submit_date
        FROM
          `moz-fx-data-shared-prod.customer_experience_derived.google_play_store_reviews_retrieval_index_v1` AS stored
        WHERE
          stored.review_id IN (SELECT review_id FROM latest_reviews)
          OR stored.review_id_generated IN (SELECT review_id_generated FROM latest_reviews)
      )
  );

-- Keep the latest version, one row per review.
-- Rows are only inserted or updated, never deleted.
-- Rows with review_id match on review_id; rows without review_id match stored rows
-- without review_id on the hash.
-- The LLM and embedding run for new reviews with text, or sotred reviews with added text.
-- and only once on the original text.
MERGE INTO
  `moz-fx-data-shared-prod.customer_experience_derived.google_play_store_reviews_retrieval_index_v1` AS target
  USING (
    WITH reviews_to_merge AS (
      SELECT
        latest_reviews.*,
        COALESCE(latest_reviews.review_id, stored.review_id) AS review_id_to_store,
        LENGTH(
          TRIM(CONCAT(latest_reviews.title_text, latest_reviews.body_text))
        ) > 0 AS has_input_text,
        -- New review, or stored review with no title and no text.
        stored.review_id_generated IS NULL
        OR LENGTH(
          TRIM(CONCAT(IFNULL(stored.Review_Title, ''), IFNULL(stored.Review_Text, '')))
        ) = 0 AS stored_without_text
      FROM
        latest_reviews
      LEFT JOIN
        `moz-fx-data-shared-prod.customer_experience_derived.google_play_store_reviews_retrieval_index_v1` AS stored
        ON IF(
          latest_reviews.review_id IS NOT NULL,
          -- Rows with review_id: stored row with the same review_id.
          stored.review_id = latest_reviews.review_id,
          -- Rows without review_id: stored row without review_id with the same hash.
          stored.review_id IS NULL
          AND stored.review_id_generated = latest_reviews.review_id_generated
        )
        AND (
          DATE(stored.Review_Submit_Date_and_Time) IN UNNEST(partitions_to_merge)
          OR stored.Review_Submit_Date_and_Time IS NULL
        )
      WHERE
        -- New review.
        stored.review_id_generated IS NULL
        -- Newer version.
        OR (
          IFNULL(latest_reviews.Review_Last_Update_Date_and_Time, TIMESTAMP '0001-01-01') >= IFNULL(
            stored.Review_Last_Update_Date_and_Time,
            TIMESTAMP '0001-01-01'
          )
          AND (
            stored.Review_Last_Update_Date_and_Time IS DISTINCT FROM latest_reviews.Review_Last_Update_Date_and_Time
            OR stored.Developer_Reply_Date_and_Time IS DISTINCT FROM latest_reviews.Developer_Reply_Date_and_Time
          )
        )
    ),
    reviews_for_llm AS (
      SELECT
        *,
        has_input_text
        AND stored_without_text AS run_llm
      FROM
        reviews_to_merge
    ),
    reviews_llm AS (
      SELECT
        review_id_generated,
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
        reviews_for_llm
      WHERE
        run_llm
    ),
    reviews_embedding AS (
      SELECT
        review_id_generated,
        AI.EMBED(
          CONCAT(title_text, ' ', body_text),
          endpoint => '{{ embedding_model }}'
        ).result AS embedding
      FROM
        reviews_for_llm
      WHERE
        run_llm
    )
    SELECT
      reviews_for_llm.review_id,
      reviews_for_llm.review_id_to_store,
      reviews_for_llm.review_id_generated,
      reviews_for_llm.Review_Submit_Date_and_Time,
      reviews_for_llm.Review_Last_Update_Date_and_Time,
      reviews_for_llm.Developer_Reply_Date_and_Time,
      reviews_for_llm.Review_Title,
      reviews_for_llm.Review_Text,
      reviews_for_llm.run_llm,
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
        LENGTH(reviews_for_llm.title_text) + LENGTH(reviews_for_llm.body_text) AS input_char_count,
        IF(reviews_for_llm.has_input_text, '{{ llm_model }}', NULL) AS model_version,
        IF(reviews_for_llm.has_input_text, '{{ embedding_model }}', NULL) AS embedding_version,
        IF(reviews_for_llm.has_input_text, '{{ prompt_version }}', NULL) AS prompt_version,
        CURRENT_TIMESTAMP() AS analysis_timestamp,
        reviews_embedding.embedding IS NOT NULL AS embedding_succeeded,
        IF(
          NOT reviews_for_llm.has_input_text,
          ['no_text'],
          ARRAY_CONCAT(
            IF(LENGTH(reviews_llm.llm_result.status) > 0, ['llm_error'], []),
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
      reviews_for_llm
    LEFT JOIN
      reviews_llm
      USING (review_id_generated)
    LEFT JOIN
      reviews_embedding
      USING (review_id_generated)
  ) AS source
  ON IF(
    source.review_id IS NOT NULL,
    -- Rows with review_id: stored row with the same review_id.
    target.review_id = source.review_id,
    -- Rows without review_id: stored row without review_id with the same hash.
    target.review_id IS NULL
    AND target.review_id_generated = source.review_id_generated
  )
  AND (
    DATE(target.Review_Submit_Date_and_Time) IN UNNEST(partitions_to_merge)
    OR target.Review_Submit_Date_and_Time IS NULL
  )
-- Stored review had no text and now has text: store the latest version and its LLM fields.
WHEN MATCHED
  AND source.run_llm
THEN
  UPDATE
  SET
    review_id = source.review_id_to_store,
    review_id_generated = source.review_id_generated,
    Review_Submit_Date_and_Time = source.Review_Submit_Date_and_Time,
    Review_Last_Update_Date_and_Time = source.Review_Last_Update_Date_and_Time,
    Developer_Reply_Date_and_Time = source.Developer_Reply_Date_and_Time,
    Review_Title = source.Review_Title,
    Review_Text = source.Review_Text,
    review_summary_llm = source.review_summary_llm,
    review_category_llm = source.review_category_llm,
    review_language_llm = source.review_language_llm,
    review_entities_llm = source.review_entities_llm,
    review_topics_llm = source.review_topics_llm,
    review_sentiment_score = source.review_sentiment_score,
    embedding = source.embedding,
    metadata = source.metadata
-- Any other newer version: store its review_id, hash and dates, keep the stored title, text
-- (the LLM input) and LLM fields.
  WHEN MATCHED
THEN
  UPDATE
  SET
    review_id = source.review_id_to_store,
    review_id_generated = source.review_id_generated,
    Review_Submit_Date_and_Time = source.Review_Submit_Date_and_Time,
    Review_Last_Update_Date_and_Time = source.Review_Last_Update_Date_and_Time,
    Developer_Reply_Date_and_Time = source.Developer_Reply_Date_and_Time
  WHEN NOT MATCHED
THEN
  INSERT
    (
      review_id,
      review_id_generated,
      Review_Submit_Date_and_Time,
      Review_Last_Update_Date_and_Time,
      Developer_Reply_Date_and_Time,
      Review_Title,
      Review_Text,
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
      source.review_id_to_store,
      source.review_id_generated,
      source.Review_Submit_Date_and_Time,
      source.Review_Last_Update_Date_and_Time,
      source.Developer_Reply_Date_and_Time,
      source.Review_Title,
      source.Review_Text,
      source.review_summary_llm,
      source.review_category_llm,
      source.review_language_llm,
      source.review_entities_llm,
      source.review_topics_llm,
      source.review_sentiment_score,
      source.embedding,
      source.metadata
    );
