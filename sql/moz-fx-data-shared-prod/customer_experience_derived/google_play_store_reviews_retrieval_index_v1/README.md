# Google Play Store Reviews Retrieval Index

AI-enriched retrieval table derived from Google Play Store reviews of Mozilla apps, one row per review, holding its latest version. Stores LLM-generated summaries, classifications, sentiment scores and vector embeddings to support semantic search and grounded question answering over app store reviews.

One row per review.

Every day the script looks at the last week of Google Play reviews and takes the newest version of each one. A review is recognised by its Play Store ID, or by a generated hash id of its app, device, language and submit time when it has no ID.

A new review is added; a stored review is updated to its newest version. The LLM reads a review only once: when it is first stored with text, or when a stored review without text gets text. A review with an ID is matched on its ID; a review without one is matched on its hash.

Star-only reviews have neither a unique ID nor a combination of fields that never changes and ensures uniqueness. The hash is therefore the closest available identifier, with the limitation that an estimated 1.18% of star-only reviews may be duplicated. This is estimated on 9 years of data (2018–2026), based on how often reviews with an ID change hash, assuming star-only reviews change hash just as often.

---

## 📌 Overview

| | |
|---|---|
| **Grain** | One row per review (`review_id`, or `hash_id` when there is no `review_id`), latest version |
| **Source** | `moz-fx-data-shared-prod.google_play_store.reviews` (7 partitions per run) |
| **DAG** | `bqetl_customer_experience` · daily · incremental (`script.sql`, MERGE over a 7-day lookback) |
| **Partitioning** | `Review_Submit_Date_and_Time` by day *(partition filter not required)* |
| **Clustering** | `hash_id` |
| **Retention** | No automatic expiration |
| **Owner** | lvargas@mozilla.com |
| **Version** | v1 (initial version) |

**Use cases:** app review analysis · semantic search via embeddings · sentiment trend monitoring

---

## ⚠️ Analysis Caveats

- **One row per review, latest version.** A review is identified by `review_id`, the id from the review's link. Reviews without a link (normally star-only reviews) are identified by `hash_id`, a data pipeline generated hash of `Package_Name`, `Review_Submit_Millis_Since_Epoch`, `Device` and `Reviewer_Language`. Incoming rows with `review_id` match the stored row with the same `review_id`; otherwise a stored row without `review_id` with the same hash is deleted and the incoming row is inserted. Incoming rows without `review_id` are discarded when a stored row with `review_id` has the same hash; otherwise they match stored rows without `review_id` on the hash.
- **A `review_id` is stored only once.** The merge and a duplicate check run in one transaction: when a `review_id` would be stored twice, the run fails and nothing from it is saved.
- **A star-only review can show up twice.** When the same review arrives in one run's 7 days both without a link and with a link, and neither is stored yet, both are inserted: one row with `review_id` and one row without `review_id` with the same `hash_id`.
- **All review fields are stored.** The view reads only this table, and exposes `review_id` but not `hash_id` or `metadata`. Review fields are those of the latest stored version, except `Review_Submit_Date_and_Time` and `Review_Submit_Millis_Since_Epoch`, which are never updated after the row is inserted.
- **LLM calls only once per review.** Each run merges the latest version of each review ingested in the 7 days up to `@submission_date`. The LLM and embedding run only for incoming rows with `review_id` and text that are inserted, either as a new review or replacing a stored row without `review_id` with the same hash. When a stored review with `review_id` changes, the LLM does not run again: the LLM fields, `Review_Title` and `Review_Text` stay as first analysed, in the table and in the view.
- **Reviews with no text, and all rows without `review_id`, are stored without LLM fields.** They have `no_text` in `metadata.failure_reasons` and no embedding, so they are not found by vector search but can be queried through their review fields.
- **Discarded star-only versions are tagged.** When an incoming row without `review_id` is discarded, the stored row with `review_id` and the same hash gets `A row with matching hash_id was discarded due to missing review_id` in `metadata.failure_reasons`, once.
- **LLM fields mostly make sense for reviews whose text is long enough to extract them**, e.g. more than 80 characters (`metadata.input_char_count`). Short reviews (e.g. "sehr gut") often have no entity or topic, and are tagged `review_entities_llm_missing` or `review_topics_llm_missing` in `metadata.failure_reasons`.
- **Rows with `review_id` are never deleted.** A stored row without `review_id` is deleted when an incoming row with `review_id` has the same hash. A stored row is updated only when the incoming version is newer: a row with `review_id` gets `hash_id`, `Package_Name`, `App_Version_Code`, `App_Version_Name`, `Reviewer_Language`, `Device`, `Review_Last_Update_Date_and_Time`, `Developer_Reply_Date_and_Time`, `Star_Rating`, `Developer_Reply_Text`, `Review_Link` and `_DATA_DATE`; a row without `review_id` gets `App_Version_Code`, `App_Version_Name`, `Review_Last_Update_Date_and_Time`, `Developer_Reply_Date_and_Time`, `Star_Rating`, `Review_Title`, `Review_Text`, `Developer_Reply_Text`, `Review_Link` and `_DATA_DATE`. Both also get a new `metadata.analysis_timestamp`.
- **Filter on individual LLM columns when you need clean values.** Each LLM column can be NULL or empty independently; filter `WHERE <col> IS NOT NULL` (and `ARRAY_LENGTH(<col>) > 0` for arrays).
- **`review_category_llm` is constrained to five values** (`complaint`, `bug`, `request`, `praise`, `question`). Any other value the model returns is kept and tagged `review_category_llm_not_allowed` in `metadata.failure_reasons`.
- **`review_sentiment_score` is NULLed at write time when out of range.** `metadata.failure_reasons` distinguishes `review_sentiment_score_missing` from `review_sentiment_score_out_of_range`.
- **For vector search, filter `embedding IS NOT NULL`.** The view does not filter rows without an embedding.
- **Always embed query text with `gemini-embedding-001`.** Mixing embedding models produces meaningless distances.

---

## 📥 How Google delivers the source data

This data is subject to a small degree of duplication because Google only reports a review id only for reviews with text and none for star-only reviews. Neither there is any documented guidance to generate or QA and ID.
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
  S[Google Play Store reviews<br/>`moz-fx-data-shared-prod.google_play_store.reviews`] -->|"_DATA_DATE in the 7 days up to @submission_date<br/>latest version per review_id or hash_id<br/>+ LLM enrichment"| B[**This script** · MERGE]
  B --> C[Partitioned table<br/>time: `Review_Submit_Date_and_Time`<br/>clustered: `hash_id`]
  C --> D[View<br/>`customer_experience.google_play_store_reviews_retrieval_index`]
```

## 📥 How we solve the absence of review ID and minimize duplication

```text
- Incoming reviews with review_id:
    IF  there is an existing row with the same review_id THEN update all fields EXCEPT text, title, creation date and llm-fields.
    ELSE IF there is an existing with the same hash THEN replace the whole row and calculate llm-fields with the incoming text (the previous row is removed because it matches an incoming review with text). In real life, this means that a star-only review was updated by adding text.
    ELSE insert the incoming review as a new row and calculate llm-fields.

- Incoming review that is star-only, thus without review_id:
    IF there is an existing row with the same hash and this row has a review_id THEN discard the incoming row and keep the existing one as-is, to retain the llm-fields.
    ELSE IF there is an existing row with the same hash and without review_id THEN update all analysis fields except creation date.
    ELSE insert the incoming review as a new row.
```

## 🧠 How the ingestion script works
0. **Grain** One row with the latest version per review, meaning the latest version per review_id or per hash for star-only reviews.
1. **Input** — the latest version of each review ingested in the 7 days up to `@submission_date`, read from the last 7 partitions of `google_play_store.reviews`; `IFNULL(Review_Title, '')` and `IFNULL(Review_Text, '')` are used as LLM input.
2. **Partitions read** — the script reads only the index partitions for the submit dates of the incoming reviews and of their stored rows.
3. **Review id** — `review_id` is the id from the version's own link. A version without a link is replaced by newer versions using the `hash_id` as the field to identify that it's the same review. This field is NULL for reviews without text as they donlt have a link.
6. **Duplicate check** — the merge runs in a transaction followed by an `ASSERT` that no `review_id` is stored more than once; when it fails, nothing from the run is saved.
7. **AI generation** — `AI.GENERATE` produces summary, category, language, entities, topics and sentiment score, only for new reviews with input text and for stored reviews that had no text and now have it. The prompt puts the review text first and the instructions last.
8. **Embedding** — `AI.EMBED` generates a vector from the concatenated `Review_Title` and `Review_Text` when available of a failure reason "no text" in the metadata.
9. **Metadata** — a struct captures input fields, model versions, prompt version, analysis timestamp, embedding status and `failure_reasons`.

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
- **Downstream**: `moz-fx-data-shared-prod.customer_experience.google_play_store_reviews_retrieval_index` (view)

---

## 🔗 How to join with the source

To join `google_play_store.reviews` to this table, compute both with the same formulas as `script.sql`:

```sql
SELECT
  reviews.*,
  REGEXP_EXTRACT(reviews.Review_Link, r'(?i)reviewid=([^&#]+)') AS link_review_id,
  TO_HEX(
    SHA256(
      TO_JSON_STRING(
        STRUCT(reviews.Package_Name, reviews.Review_Submit_Millis_Since_Epoch, reviews.Device, reviews.Reviewer_Language)
      )
    )
  ) AS hash_id
FROM `moz-fx-data-shared-prod.google_play_store.reviews` AS reviews
```

- Join on `review_id` when `link_review_id` is not NULL; otherwise on `hash_id` with the stored rows without `review_id`.
- A source version without a link can belong to a stored row that has a `review_id` (taken from another version with the same hash): join it on `hash_id` as well.
- The formula in `script.sql` (`hash_id` temp function) must not change: stored rows are matched on its value. Copy it exactly.
- About 1% of reviews change one of the four hash fields between versions; those versions don't join.

---

## Caveats

- Potentially missing: two different star-only reviews with the same hash are merged into one row (at most 0.43%).
- Possible duplication: a star-only review whose hash changes between versions shows up as two rows (0.125% measured).
- Possible duplication: a stored star-only row and a later version of the same review with a review_id and a different hash show up as two rows. With the same hash, the stored row gets the review_id. 232 of 3,798,167 star-only hashes were measured with a different hash; not measured with the current 4-field hash.
- Kept apart: when versions with the same hash carry more than one review_id in a run, versions without a link take none and are tagged `hash_id_has_multiple_review_ids` in `metadata.failure_reasons`.
- Possible duplication: a review whose review_id changes format (to gp: or lg:) shows up as two rows (3,722 hashes have two IDs, 0.43%).
- LLM fields are calculated only once-  on the original reviewer input.

### Unresolved duplication

Approximately 1% duplication measured on data from 2018-01-01 to 2026-12-08 corresponding to 4,650,723 reviews, due to the following reasons:

a. Star-only reviews without unique ID, for which the fields used to calculate the hash changed between versions, resulting in different hashes ≈ 0.96%. 
b. A review with the same hash and different review_ids, e.g. a change in the review format reported by Google `gp:` or `lg:`, which results in different review_ids for (likely) the same review : 0.08%
c. Source rows with the same hash arriving on the same day, where one has a review id and the other one does not: 0%.

Query used to calculate it:

```sql
WITH versions AS (SELECT REGEXP_EXTRACT(Review_Link, r'(?i)reviewid=([^&#]+)') AS review_id, TO_HEX(SHA256(TO_JSON_STRING(STRUCT(Package_Name, Review_Submit_Millis_Since_Epoch, Device, Reviewer_Language)))) AS hash_id, _DATA_DATE FROM `moz-fx-data-shared-prod.google_play_store.reviews`), per_hash AS (SELECT hash_id, MIN(IF(review_id IS NOT NULL, _DATA_DATE, NULL)) AS first_linked_date, MIN(IF(review_id IS NULL, _DATA_DATE, NULL)) AS first_unlinked_date, COUNT(DISTINCT review_id) AS review_ids_per_hash FROM versions GROUP BY hash_id), per_review AS (SELECT review_id, COUNT(DISTINCT hash_id) AS hashes_per_review_id FROM versions WHERE review_id IS NOT NULL GROUP BY review_id) SELECT (SELECT COUNT(*) FROM per_review) AS reviews_with_review_id, (SELECT COUNTIF(first_linked_date IS NULL) FROM per_hash) AS star_only_hashes, (SELECT COUNTIF(first_linked_date = first_unlinked_date) FROM per_hash) AS hashes_link_and_no_link_first_seen_same_day, (SELECT COUNTIF(hashes_per_review_id > 1) FROM per_review) AS review_ids_with_hash_change, (SELECT SUM(review_ids_per_hash - 1) FROM per_hash WHERE review_ids_per_hash > 1) AS extra_review_ids_on_shared_hash
```

---

## Debugging a duplicate failure

The ingestion fails when a review would be ingested more than once, resulting in a duplicate. This can happen in rare situations, such as a parallel run, and is not expected in regular runs. 

In the rare event that it happens, Use this query to rebuild the run's incoming rows from the source for  given @submission_date, using the same newest-version logic as the script, and to compare them with the table. The output is every review_id that would end up stored more than once.

```sql
WITH incoming AS (SELECT REGEXP_EXTRACT(Review_Link, r'(?i)reviewid=([^&#]+)') AS review_id, TO_HEX(SHA256(TO_JSON_STRING(STRUCT(Package_Name, Review_Submit_Millis_Since_Epoch, Device, Reviewer_Language)))) AS hash_id FROM `moz-fx-data-shared-prod.google_play_store.reviews` WHERE _DATA_DATE BETWEEN DATE_SUB(@submission_date, INTERVAL 6 DAY) AND @submission_date QUALIFY ROW_NUMBER() OVER (PARTITION BY COALESCE(REGEXP_EXTRACT(Review_Link, r'(?i)reviewid=([^&#]+)'), TO_HEX(SHA256(TO_JSON_STRING(STRUCT(Package_Name, Review_Submit_Millis_Since_Epoch, Device, Reviewer_Language))))) ORDER BY Review_Last_Update_Date_and_Time DESC, Developer_Reply_Date_and_Time DESC, _DATA_DATE DESC) = 1), matches AS (SELECT incoming.review_id AS incoming_review_id, incoming.hash_id AS incoming_hash_id, existing.review_id AS existing_review_id, existing.hash_id AS existing_hash_id, IF(existing.review_id = incoming.review_id, 'same_review_id', 'same_hash_id') AS match_type FROM incoming JOIN `moz-fx-data-shared-prod.customer_experience_derived.google_play_store_reviews_retrieval_index_v1` AS existing ON existing.review_id = incoming.review_id OR existing.hash_id = incoming.hash_id WHERE incoming.review_id IS NOT NULL) SELECT * FROM matches WHERE incoming_review_id IN (SELECT incoming_review_id FROM matches GROUP BY incoming_review_id HAVING COUNTIF(match_type = 'same_review_id') > 1) ORDER BY incoming_review_id, match_type
```
