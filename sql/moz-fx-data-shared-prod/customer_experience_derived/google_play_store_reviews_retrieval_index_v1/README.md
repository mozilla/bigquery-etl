# Google Play Store Reviews Retrieval Index

AI-enriched retrieval table derived from Google Play Store reviews of Mozilla apps, one row per review, holding its latest version. Stores LLM-generated summaries, classifications, sentiment scores and vector embeddings to support semantic search and grounded question answering over app store reviews.

Every day the script looks at the last week of Google Play reviews and takes the newest version of each one. A review is recognised by its Play Store ID, or by a generated hash id of its app, device, language and submit time when it has no ID.

A new review is added; a stored review is updated to its newest version. The LLM reads a review only once: when it is first stored with text, or when a stored review without text gets text. A review with an ID is matched on its ID; a review without one is matched on its hash.

Star-only reviews have neither a unique ID nor a combination of fields that never changes and ensures uniqueness. The hash is therefore the closest available identifier, with the limitation that an estimated 1.18% of star-only reviews may be duplicated. This is estimated on 9 years of data (2018–2026), based on how often reviews with an ID change hash, assuming star-only reviews change hash just as often.

---

## 📌 Overview

| | |
|---|---|
| **Grain** | One row per review (`review_id`, or `review_id_generated` when there is no `review_id`), latest version |
| **Source** | `moz-fx-data-shared-prod.google_play_store.reviews` (7 partitions per run) |
| **DAG** | `bqetl_customer_experience` · daily · incremental (`script.sql`, MERGE over a 7-day lookback) |
| **Partitioning** | `Review_Submit_Date_and_Time` by day *(partition filter not required)* |
| **Clustering** | `review_id_generated` |
| **Retention** | No automatic expiration |
| **Owner** | lvargas@mozilla.com |
| **Version** | v1 (initial version) |

**Use cases:** app review analysis · semantic search via embeddings · sentiment trend monitoring

---

## ⚠️ Analysis Caveats

- **One row per review, latest version.** A review is identified by `review_id`, the id from the review's link. Reviews without a link (e.g. star-only reviews) are identified by `review_id_generated`, a hash of `Package_Name`, `Review_Submit_Millis_Since_Epoch`, `Device` and `Reviewer_Language`. Incoming rows with `review_id` match on `review_id`; rows without one match stored rows without `review_id` on the hash.
- **Only minimal fields are stored.** `review_id`, `review_id_generated`, the version dates, title, text, LLM fields, `embedding` and `metadata`. The view joins all other review fields from `reviews_with_versions` on `review_id_generated`, `Review_Last_Update_Date_and_Time` and `Developer_Reply_Date_and_Time`, and exposes `review_id` but not `review_id_generated` or `metadata`.
- **LLM calls only once per review.** Each run merges the latest version of each review ingested in the 7 days up to `@submission_date`. The LLM and embedding run for new reviews with text, and for stored reviews that had no text and now have text. When a stored review's text changes, the LLM does not run again: the LLM fields, `Review_Title` and `Review_Text` in the table stay as first analysed, while the view shows the latest title and text from `reviews_with_versions`.
- **Reviews with no text are stored without LLM fields.** They have `no_text` in `metadata.failure_reasons` and no embedding, so they are not found by vector search but can be queried through their review fields.
- **LLM fields mostly make sense for reviews whose text is long enough to extract them**, e.g. more than 80 characters (`metadata.input_char_count`). Short reviews (e.g. "sehr gut") often have no entity or topic, and are tagged `review_entities_llm_missing` or `review_topics_llm_missing` in `metadata.failure_reasons`.
- **Rows are never deleted.** A stored row is updated to the latest version of its review: `review_id`, `review_id_generated` and the version dates.
- **Filter on individual LLM columns when you need clean values.** Each LLM column can be NULL or empty independently; filter `WHERE <col> IS NOT NULL` (and `ARRAY_LENGTH(<col>) > 0` for arrays).
- **`review_category_llm` is constrained to five values** (`complaint`, `bug`, `request`, `praise`, `question`). Any other value the model returns is kept and tagged `review_category_llm_not_allowed` in `metadata.failure_reasons`.
- **`review_sentiment_score` is NULLed at write time when out of range.** `metadata.failure_reasons` distinguishes `review_sentiment_score_missing` from `review_sentiment_score_out_of_range`.
- **For vector search, filter `embedding IS NOT NULL`.** The view does not filter rows without an embedding.
- **Always embed query text with `gemini-embedding-001`.** Mixing embedding models produces meaningless distances.

---

## 📥 How Google delivers the source data

Google documents no way to get a review id from this data, and no QA guidance for it. Here is what the pages say:
- Review Link: the Play Console Reviews report lists it as optional (https://play.google.com/apps/publish/?dev_acc=<...>#ReviewPlace:id=<..>), and doesn't say when it's present or absent. That format also differs from the …/review-details?reviewId=… links seen in the data.
- Review id: the CSV report has no review id column. A reviewId ("Uniquely identifies this review") exists only in the Play Developer API, and that API returns "only the reviews that users have created or modified within the last week". For full history, the API page points back to the CSV report.
- Edited reviews appearing again: not stated anywhere. The report only has the optional "Review Last Update Date and Time" columns.
- Loading: reports are "captured daily and posted within 3 to 7 days in monthly CSV files". The transfer "retrieves Google Play data from up to 7 days at the time the data transfer is run", and same-date reruns overwrite the partition, so reruns "don't result in duplicate data". There's nothing about the same review recurring across days.

Sources:
- [Download and export monthly reports – Play Console Help](https://support.google.com/googleplay/android-developer/answer/6135870?hl=en)
- [Google Play report transformation – BigQuery](https://docs.cloud.google.com/bigquery/docs/play-transformation)
- [Load Google Play data into BigQuery](https://docs.cloud.google.com/bigquery/docs/play-transfer)
- [Reply to Reviews – Google Play Developer API](https://developers.google.com/android-publisher/reply-to-reviews)

---

## 🗺️ Data Flow

```mermaid
flowchart TD
  S[Google Play Store reviews<br/>`moz-fx-data-shared-prod.google_play_store.reviews`] -->|"_DATA_DATE in the 7 days up to @submission_date<br/>latest version per review_id or review_id_generated<br/>+ LLM enrichment"| B[**This script** · MERGE]
  B --> C[Partitioned table<br/>time: `Review_Submit_Date_and_Time`<br/>clustered: `review_id_generated`]
  C --> D[View<br/>`customer_experience.google_play_store_reviews_retrieval_index`]
  A[Google Play Store reviews with versions<br/>`moz-fx-data-shared-prod.google_play_store.reviews_with_versions`] -->|"one copy per version<br/>join on review_id_generated + version dates"| D
```

---

## 🧠 How It Works

1. **Input** — the latest version of each review ingested in the 7 days up to `@submission_date`, read from the last 7 partitions of `google_play_store.reviews`; `IFNULL(Review_Title, '')` and `IFNULL(Review_Text, '')` are used as LLM input.
2. **Partitions read** — the script reads only the index partitions for the submit dates of the incoming reviews and of their stored rows.
3. **Review id** — `review_id` is the id from the link of the latest version in the window that has one; NULL when none has. One version is kept per `review_id`, or per `review_id_generated` when there is no `review_id`.
4. **Match** — an incoming version with a `review_id` matches the stored row with the same `review_id`; one without a `review_id` matches the stored row without `review_id` with the same `review_id_generated`.
5. **Merge** — new reviews are inserted. A matched review with a newer version is updated to it: `review_id` (the stored one is kept when the incoming one is NULL), `review_id_generated` and the version dates. No rows are deleted.
6. **AI generation** — `AI.GENERATE` with `gemini-3.8-flash` produces summary, category, language, entities, topics and sentiment score, only for new reviews with input text and for stored reviews that had no text and now have it. The prompt puts the review text first and the instructions last.
7. **Embedding** — `AI.EMBED` with `gemini-embedding-001` generates a dense vector from the concatenated `Review_Title` and `Review_Text`.
8. **Metadata** — a struct captures input fields, model versions, prompt version, analysis timestamp, embedding status and `failure_reasons`.

---

## 🧩 Example Queries

```sql
-- 1. Review volume and average sentiment by category for reviews submitted in the last 30 days
SELECT
  review_category_llm,
  COUNT(*) AS review_count,
  AVG(review_sentiment_score) AS avg_sentiment
FROM `moz-fx-data-shared-prod.customer_experience.google_play_store_reviews_retrieval_index`
WHERE Review_Submit_Date_and_Time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
  AND review_category_llm IS NOT NULL
GROUP BY 1
ORDER BY review_count DESC;
```

```sql
-- 2. Semantic search: 10 reviews most similar to a free-text query
SELECT
  base.Package_Name,
  base.Review_Title,
  base.review_summary_llm,
  distance
FROM
  VECTOR_SEARCH(
    (
      SELECT *
      FROM `moz-fx-data-shared-prod.customer_experience.google_play_store_reviews_retrieval_index`
      WHERE embedding IS NOT NULL
    ),
    'embedding',
    (
      SELECT
        AI.EMBED('ad blocker not working', endpoint => 'gemini-embedding-001').result AS embedding
    ),
    query_column_to_search => 'embedding',
    top_k => 10,
    distance_type => 'COSINE'
  )
ORDER BY distance ASC;
```

```sql
-- 3. Triage: which checks are firing most often?
SELECT
  reason,
  COUNT(*) AS row_count
FROM `moz-fx-data-shared-prod.customer_experience_derived.google_play_store_reviews_retrieval_index_v1`,
  UNNEST(metadata.failure_reasons) AS reason
WHERE metadata.analysis_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
GROUP BY 1
ORDER BY row_count DESC;
```

---

## 📋 Change Control

### Prompt version log

| `prompt_version` | Date | Summary |
|---|---|---|
| `v1` | 2026-11-17 | Initial — summary (8 words), category (one of 5), language (BCP 47), entities (×3), topics (×3), sentiment score |

### When to update

| What changed | Field to update in `script.sql` |
|---|---|
| Prompt text or `output_schema` in `AI.GENERATE` | `prompt_version` — increment to `v2`, `v3`, … |
| Generative model (currently `gemini-3.8-flash`) | `llm_model` |
| Embedding model (currently `gemini-embedding-001`) | `embedding_model` + re-embed full history |

---

## 🗃️ Schema & Related Tables

- Full field definitions: [`schema.yaml`](schema.yaml)
- **Upstream**: `moz-fx-data-shared-prod.google_play_store.reviews` (loaded by a BigQuery Data Transfer Service job from a Cloud Storage bucket), read by the script
- **Joined in the view**: `moz-fx-data-shared-prod.google_play_store.reviews_with_versions` — Google Play Store reviews with `review_id` and `review_id_generated`, built on `google_play_store.reviews`
- **Downstream**: `moz-fx-data-shared-prod.customer_experience.google_play_store_reviews_retrieval_index` (view)

---

## Caveats

- Potentially missing: two different star-only reviews with the same hash are merged into one row (at most 0.43%).
- Possible duplication: a star-only review whose hash changes between versions shows up as two rows (0.125% measured).
- Possible duplication: a stored star-only row and a later version of the same review with a review_id show up as two rows. 232 of 3,798,167 star-only hashes were measured with a different hash; not measured with the current 4-field hash.
- Possible duplication: a review whose review_id changes format (to gp: or lg:) shows up as two rows (3,722 hashes have two IDs, 0.43%).
- LLM fields are calculated only once-  on the original reviewer input.
