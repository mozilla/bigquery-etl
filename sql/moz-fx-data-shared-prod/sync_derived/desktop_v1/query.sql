WITH engines AS (
  SELECT
    DATE(submission_timestamp) AS submission_date,
    JSON_VALUE(engine.name) AS engine_name,
    CASE
      WHEN normalized_channel IN ("aurora", "beta")
        THEN "beta"
      ELSE normalized_channel
    END AS channel,
    syncs,
    engine,
    JSON_VALUE(engine.failureReason.name) AS failure_name,
    INT64(engine.failureReason.code) AS failure_code_int,
    JSON_VALUE(engine.failureReason.error) AS failure_error,
    JSON_VALUE(engine.failureReason.from) AS failure_from,
  FROM
    mozdata.firefox_desktop.sync
  CROSS JOIN
    UNNEST(JSON_QUERY_ARRAY(metrics.object.syncs_syncs)) AS syncs
  CROSS JOIN
    UNNEST(JSON_QUERY_ARRAY(syncs, '$.engines')) AS engine
  WHERE
    DATE(submission_timestamp) = @submission_date
    AND metrics IS NOT NULL
    AND JSON_VALUE(engine.name) NOT IN ("bookmarks", "extension-storage")
),
counts AS (
  SELECT
    submission_date,
    channel,
    engine_name,
    COUNTIF(syncs.failureReason IS NOT NULL) AS count_sync_errors,
    COUNTIF(engine.failureReason IS NOT NULL) AS count_engine_errors,
    COUNTIF(
      syncs.failureReason IS NOT NULL
      OR engine.failureReason IS NOT NULL
    ) AS count_total_errors,
    COUNTIF(
      syncs.failureReason IS NULL
      AND engine.failureReason IS NULL
      AND (engine.incoming IS NOT NULL OR engine.outgoing IS NOT NULL OR engine.took IS NOT NULL)
    ) AS count_success,
    AVG(INT64(engine.took)) / 1000.0 AS avg_sync_time,
    IFNULL(SUM(INT64(engine.incoming.applied)), 0) AS incoming_applied,
    IFNULL(SUM(INT64(engine.incoming.failed)), 0) AS incoming_failed,
    IFNULL(
      SUM(
        (
          SELECT
            SUM(INT64(outgoing.sent))
          FROM
            UNNEST(JSON_QUERY_ARRAY(engine.outgoing)) AS outgoing
        )
      ),
      0
    ) AS outgoing_sent,
    IFNULL(
      SUM(
        (
          SELECT
            SUM(INT64(outgoing.failed))
          FROM
            UNNEST(JSON_QUERY_ARRAY(engine.outgoing)) AS outgoing
        )
      ),
      0
    ) AS outgoing_failed,
    COUNT(*) AS count_total,
  FROM
    engines
  GROUP BY
    submission_date,
    engine_name,
    channel
),
failures AS (
  SELECT
    submission_date,
    channel,
    engine_name,
    CASE
      WHEN failure_code_int < 100
        THEN "HTTP 0XX"
      WHEN failure_code_int < 200
        THEN "HTTP 1XX"
      WHEN failure_code_int < 300
        THEN "HTTP 2XX"
      WHEN failure_code_int < 400
        THEN "HTTP 3XX"
      WHEN failure_code_int < 500
        THEN CONCAT("HTTP ", failure_code_int) -- "4XX" errors should be granular
      WHEN failure_code_int < 600
        THEN "HTTP 5XX"
      WHEN failure_code_int = 2147500036
        THEN "ABORT"
      WHEN failure_code_int = 2152398861
        THEN "CONNECTION_REFUSED"
      WHEN failure_code_int = 2152398862
        THEN "NET_TIMEOUT"
      WHEN failure_code_int = 2152398864
        THEN "OFFLINE"
      WHEN failure_code_int = 2152398868
        THEN "NET_RESET"
      WHEN failure_code_int = 2152398877
        THEN "CORRUPTED_CONTENT"
      WHEN failure_code_int = 2152398878
        THEN "UNKNOWN_HOST"
      WHEN failure_code_int = 2152398879
        THEN "REDIRECT_LOOP"
      WHEN failure_code_int = 2152398890
        THEN "PROXY_*" -- UNKNOWN_PROXY_HOST"
      WHEN failure_code_int = 2152398900
        THEN "SOCKET_CREATE_FAILED"
      WHEN failure_code_int = 2152398901
        THEN "SOCKET_ADDRESS_NOT_SUPPORTED"
      WHEN failure_code_int = 2152398902
        THEN "SOCKET_ADDRESS_IN_USE"
      WHEN failure_code_int = 2152398919
        THEN "NET_INTERRUPT"
      WHEN failure_code_int = 2152398920
        THEN "PROXY_*" -- CONNECTION_REFUSED"
      WHEN failure_code_int = 2152398924
        THEN "NET_PARTIAL_TRANSFER"
      WHEN failure_code_int = 2152398930
        THEN "NET_INADEQUATE_SECURITY"
      WHEN failure_code_int = 2152398931
        THEN "NET_HTTP2_SENT_GOAWAY"
      WHEN failure_code_int = 2152400251
        THEN "PROXY_*" -- _FORBIDDEN"
      WHEN failure_code_int = 2152400255
        THEN "PROXY_*" -- AUTHENTICATION_FAILED"
      WHEN failure_code_int = 2152400349
        THEN "PROXY_*" -- NOT_IMPLEMENTED"
      WHEN failure_code_int = 2152400350
        THEN "PROXY_*" -- BAD_GATEWAY"
      WHEN failure_code_int = 2152400352
        THEN "PROXY_*" -- GATEWAY_TIMEOUT"
      WHEN failure_code_int = 2152400249
        THEN "PROXY_*" -- UNAUTHORIZED"
      WHEN failure_code_int = 2152400250
        THEN "PROXY_*" -- PAYMENT_REQUIRED"
      WHEN failure_code_int = 2152400253
        THEN "PROXY_*" -- METHOD_NOT_ALLOWED"
      WHEN failure_code_int = 2152400257
        THEN "PROXY_*" -- CONFLICT"
      WHEN failure_code_int = 2152400260
        THEN "PROXY_*" -- PRECONDITION_FAILED"
      WHEN failure_code_int = 2152400269
        THEN "PROXY_*" -- MISDIRECTED_REQUEST"
      WHEN failure_code_int = 2152400277
        THEN "PROXY_*" -- TOO_MANY_REQUESTS"
      WHEN failure_code_int = 2147942487
        THEN "NS_ERROR_ILLEGAL_VALUE"
      WHEN failure_code_int = 2147500037
        THEN "NS_ERROR_FAILURE"
      WHEN failure_code_int = 2147746065
        THEN "NS_ERROR_NOT_AVAILABLE"
      WHEN failure_code_int IS NOT NULL
        THEN CAST(failure_code_int AS STRING)
      WHEN failure_from IS NOT NULL
        THEN CONCAT("autherror from ", failure_from)
      WHEN failure_error IS NOT NULL
        AND STRPOS((SUBSTR(failure_error, 2)), "Error:") != 0
        THEN SUBSTR(failure_error, 1, STRPOS(failure_error, "Error:") + 4)
      WHEN failure_name IS NOT NULL
        THEN failure_name
      ELSE "<NULL>"
    END AS failure_code
  FROM
    engines
  WHERE
    engine.failureReason IS NOT NULL
),
counted_failure_codes AS (
  SELECT
    submission_date,
    channel,
    engine_name,
    STRUCT(COUNT(*) AS count, failure_code AS failure_code) AS failure_counts
  FROM
    failures
  GROUP BY
    submission_date,
    channel,
    engine_name,
    failure_code
),
aggregated_failures AS (
  SELECT
    submission_date,
    channel,
    engine_name,
    ARRAY_AGG(failure_counts) AS failure_counts,
  FROM
    counted_failure_codes
  GROUP BY
    submission_date,
    channel,
    engine_name
)
SELECT
  "desktop" AS application,
  counts.channel,
  counts.engine_name,
  counts.submission_date,
  count_sync_errors,
  count_engine_errors,
  count_total_errors,
  count_success,
  avg_sync_time,
  incoming_applied,
  incoming_failed,
  outgoing_sent,
  outgoing_failed,
  count_total,
  count_total_errors / (count_success + count_total_errors) * 100 AS error_rate,
  count_success / (count_success + count_total_errors) * 100 AS success_rate,
  incoming_applied + incoming_failed + outgoing_sent + outgoing_failed AS total_record_count,
  aggregated_failures.failure_counts
FROM
  counts
LEFT JOIN
  aggregated_failures
  ON aggregated_failures.submission_date = counts.submission_date
  AND aggregated_failures.channel = counts.channel
  AND aggregated_failures.engine_name = counts.engine_name
