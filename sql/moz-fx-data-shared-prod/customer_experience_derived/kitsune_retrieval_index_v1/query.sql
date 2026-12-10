{% set llm_model = 'gemini-3.8-flash' %}
{% set embedding_model = 'gemini-embedding-001' %}
{% set sentiment_bound = 1 %}
{#- Block assignment: one instruction per line. Rendered into a triple-quoted SQL string,
    which allows embedded newlines. Instructions go after the question text, following
    https://aistudio.google.com/docs/prompting-strategies: "supply all the context first.
    Place your specific instructions or questions at the very end of the prompt."
    format:off avoids reformatting this text as SQL.
    Avoid using backslashes and triple quotes in this prompt so it renders correctly. -#}
-- format:off
{% set question_prompt -%}
You are analyzing a Mozilla Support forum question.
Extract the following fields and return them as structured data.
question_summary_llm: maximum 8 words, clear, factual, in English.
question_category_llm: exactly 1 reusable classification label, preferably 1 word, maximum 2 words.
question_language_llm: BCP 47 language tag of the question text, including region, e.g. en-US.
question_entities_llm: array of up to 3 important normalized entities (e.g. product names, features, error codes), short, deduplicated.
question_topics_llm: array of up to 3 normalized topics, preferably 1 word, maximum 2 words each, reusable across similar texts, suitable as classification labels.
question_sentiment_score: float from -{{ sentiment_bound }} to {{ sentiment_bound }} where -{{ sentiment_bound }} is very negative, 0 is neutral, {{ sentiment_bound }} is very positive.
{%- endset %}
-- format:on
WITH kitsune_questions AS (
  SELECT
    q.question_id,
    q.created_date AS question_created_at,
    q.creator_username AS question_creator,
    q.product,
    q.ff_version AS product_version,
    q.locale,
    q.topic,
    q.tier1_topic,
    q.tier2_topic,
    q.tier3_topic,
    q.title,
    q.question_content AS content,
    q.page_views,
    q.is_solved,
    q.is_locked,
    q.num_votes
  FROM
    `moz-fx-data-shared-prod.sumo_syndicate.kitsune_questions_plus` q
  WHERE
    q.is_spam = FALSE
    AND q.is_locked = FALSE
    AND DATE(q.created_date) = @submission_date
),
kitsune_answers AS (
  SELECT
    answer_id,
    creator_username AS answer_creator,
    question_id,
    answer_content,
    created_date AS answer_creation_datetime,
    num_helpful_votes,
    num_unhelpful_votes
  FROM
    `moz-fx-data-shared-prod.sumo_syndicate.kitsune_answers_raw`
  WHERE
    is_spam = FALSE
    AND DATE(created_date) >= @submission_date
    AND question_id IN (SELECT question_id FROM kitsune_questions)
),
kitsune_joined AS (
  SELECT
    kitsune_questions.*,
    kitsune_answers.* EXCEPT (question_id)
  FROM
    kitsune_questions
  LEFT JOIN
    kitsune_answers
    USING (question_id)
),
kitsune_questions_distinct AS (
  SELECT DISTINCT
    question_id,
    title,
    content
  FROM
    kitsune_joined
),
kitsune_llm AS (
  SELECT
    question_id,
    AI.GENERATE(
      prompt => CONCAT(
        'Title: ',
        title,
        '\n',
        'Content: ',
        content,
        '\n\n',
        '''{{ question_prompt }}'''
      ),
      endpoint => '{{ llm_model }}',
      output_schema => 'question_summary_llm STRING, question_category_llm STRING, question_language_llm STRING, question_entities_llm ARRAY<STRING>, question_topics_llm ARRAY<STRING>, question_sentiment_score FLOAT64'
    ) AS llm_result
  FROM
    kitsune_questions_distinct
),
kitsune_embedding AS (
  SELECT
    question_id,
    AI.EMBED(CONCAT(title, ' ', content), endpoint => '{{ embedding_model }}').result AS embedding
  FROM
    kitsune_questions_distinct
)
SELECT
  DATE(kitsune_joined.question_created_at) AS creation_date,
  question_id,
  question_creator,
  answer_creator,
  answer_id,
  kitsune_joined.title,
  kitsune_joined.content,
  product,
  product_version,
  locale,
  topic,
  tier1_topic,
  tier2_topic,
  tier3_topic,
  answer_content,
  TIMESTAMP_DIFF(answer_creation_datetime, question_created_at, SECOND) AS answer_latency_seconds,
  'question' AS type,
  CASE
    WHEN answer_id IS NULL
      THEN NULL
    ELSE kitsune_joined.question_creator = answer_creator
  END AS is_self_answer,
  mozfun.customer_experience.normalize_product(product, 'Kitsune') IN (
    'Firefox',
    'Firefox Android',
    'Firefox iOS',
    'Firefox Focus',
    'Firefox Enterprise'
  ) AS is_firefox_product,
  num_helpful_votes,
  num_unhelpful_votes,
  page_views,
  is_solved,
  is_locked,
  num_votes,
  kitsune_llm.llm_result.question_summary_llm,
  kitsune_llm.llm_result.question_category_llm,
  kitsune_llm.llm_result.question_language_llm,
  ARRAY(
    SELECT
      LOWER(TRIM(e))
    FROM
      UNNEST(kitsune_llm.llm_result.question_entities_llm) AS e
      WITH OFFSET AS pos
    WHERE
      NULLIF(TRIM(e), '') IS NOT NULL
    ORDER BY
      pos
    LIMIT
      3
  ) AS question_entities_llm,
  ARRAY(
    SELECT
      LOWER(TRIM(t))
    FROM
      UNNEST(kitsune_llm.llm_result.question_topics_llm) AS t
      WITH OFFSET AS pos
    WHERE
      NULLIF(TRIM(t), '') IS NOT NULL
    ORDER BY
      pos
    LIMIT
      3
  ) AS question_topics_llm,
  IF(
    kitsune_llm.llm_result.question_sentiment_score
    BETWEEN - {{ sentiment_bound }}
    AND {{ sentiment_bound }},
    kitsune_llm.llm_result.question_sentiment_score,
    NULL
  ) AS question_sentiment_score,
  embedding,
  STRUCT(
    ['title', 'content'] AS input_fields,
    LENGTH(CONCAT(kitsune_joined.title, ' ', kitsune_joined.content)) AS input_char_count,
    '{{ llm_model }}' AS model_version,
    '{{ embedding_model }}' AS embedding_version,
    'v1' AS prompt_version,
    CURRENT_TIMESTAMP() AS analysis_timestamp,
    embedding IS NOT NULL AS embedding_succeeded,
    ARRAY_CONCAT(
      IF(embedding IS NULL, ['embedding_missing'], []),
      IF(
        kitsune_llm.llm_result.question_summary_llm IS NULL
        OR LENGTH(TRIM(kitsune_llm.llm_result.question_summary_llm)) = 0,
        ['question_summary_llm_missing'],
        []
      ),
      IF(
        kitsune_llm.llm_result.question_category_llm IS NULL
        OR LENGTH(TRIM(kitsune_llm.llm_result.question_category_llm)) = 0,
        ['question_category_llm_missing'],
        []
      ),
      IF(
        kitsune_llm.llm_result.question_language_llm IS NULL
        OR LENGTH(TRIM(kitsune_llm.llm_result.question_language_llm)) = 0,
        ['question_language_llm_missing'],
        []
      ),
      IF(
        kitsune_llm.llm_result.question_sentiment_score IS NULL,
        ['question_sentiment_score_missing'],
        []
      ),
      IF(
        kitsune_llm.llm_result.question_sentiment_score NOT BETWEEN - {{ sentiment_bound }}
        AND {{ sentiment_bound }},
        ['question_sentiment_score_out_of_range'],
        []
      ),
      IF(
        kitsune_llm.llm_result.question_entities_llm IS NULL
        OR ARRAY_LENGTH(kitsune_llm.llm_result.question_entities_llm) = 0,
        ['question_entities_llm_missing'],
        []
      ),
      IF(
        ARRAY_LENGTH(kitsune_llm.llm_result.question_entities_llm) > 3,
        ['question_entities_llm_over_limit'],
        []
      ),
      IF(
        EXISTS (
          SELECT
            1
          FROM
            UNNEST(kitsune_llm.llm_result.question_entities_llm) t
          WHERE
            t IS NULL
            OR LENGTH(TRIM(t)) = 0
        ),
        ['question_entities_llm_has_empty_elements'],
        []
      ),
      IF(
        kitsune_llm.llm_result.question_topics_llm IS NULL
        OR ARRAY_LENGTH(kitsune_llm.llm_result.question_topics_llm) = 0,
        ['question_topics_llm_missing'],
        []
      ),
      IF(
        ARRAY_LENGTH(kitsune_llm.llm_result.question_topics_llm) > 3,
        ['question_topics_llm_over_limit'],
        []
      ),
      IF(
        EXISTS (
          SELECT
            1
          FROM
            UNNEST(kitsune_llm.llm_result.question_topics_llm) t
          WHERE
            t IS NULL
            OR LENGTH(TRIM(t)) = 0
        ),
        ['question_topics_llm_has_empty_elements'],
        []
      )
    ) AS failure_reasons
  ) AS metadata
FROM
  kitsune_joined
LEFT JOIN
  kitsune_llm
  USING (question_id)
LEFT JOIN
  kitsune_embedding
  USING (question_id)
