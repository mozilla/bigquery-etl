WITH counts AS (
  SELECT
    DATE(submission_timestamp) AS submission_date,
    JSON_VALUE(engine.name) AS engine_name,
    CASE
      WHEN normalized_channel IN ("aurora", "beta")
        THEN "beta"
      ELSE normalized_channel
    END AS channel,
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
    JSON_VALUE(engine.failureReason, "$.code") AS failureCode,
    SAFE_CAST(JSON_VALUE(engine.failureReason, "$.code") AS INT64) AS failureCodeInt,
    COUNT(*) AS count_total,
  FROM
    mozdata.firefox_desktop.sync
  CROSS JOIN
    UNNEST(JSON_QUERY_ARRAY(metrics.object.syncs_syncs)) AS syncs
  CROSS JOIN
    UNNEST(JSON_QUERY_ARRAY(syncs, '$.engines')) AS engine
  WHERE
    metrics IS NOT NULL
    AND JSON_VALUE(engine.name) NOT IN ("bookmarks", "extension-storage")
  GROUP BY
    submission_date,
    engine_name,
    channel,
    failureCode,
    failureCodeInt
)
SELECT
  "desktop" AS application,
  channel,
  engine_name,
  submission_date,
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
  CASE
    WHEN failureCodeInt < 100 THEN "HTTP 0XX"
    WHEN failureCodeInt < 200 THEN "HTTP 1XX"
    WHEN failureCodeInt < 300 THEN "HTTP 2XX"
    WHEN failureCodeInt < 400 THEN "HTTP 3XX"
    WHEN failureCodeInt < 500 THEN CONCAT("HTTP ", failureCode) -- "4XX" errors should be granular
    WHEN failureCodeInt < 600 THEN "HTTP 5XX"

    WHEN failureCodeInt = 2147500036 THEN "ABORT"
    WHEN failureCodeInt = 2152398861 THEN "CONNECTION_REFUSED"
    WHEN failureCodeInt = 2152398862 THEN "NET_TIMEOUT"
    WHEN failureCodeInt = 2152398864 THEN "OFFLINE"
    WHEN failureCodeInt = 2152398868 THEN "NET_RESET"
    WHEN failureCodeInt = 2152398877 THEN "CORRUPTED_CONTENT"
    WHEN failureCodeInt = 2152398878 THEN "UNKNOWN_HOST"
    WHEN failureCodeInt = 2152398879 THEN "REDIRECT_LOOP"
    WHEN failureCodeInt = 2152398890 THEN "PROXY_*" -- UNKNOWN_PROXY_HOST"
    WHEN failureCodeInt = 2152398900 THEN "SOCKET_CREATE_FAILED"
    WHEN failureCodeInt = 2152398901 THEN "SOCKET_ADDRESS_NOT_SUPPORTED"
    WHEN failureCodeInt = 2152398902 THEN "SOCKET_ADDRESS_IN_USE"
    WHEN failureCodeInt = 2152398919 THEN "NET_INTERRUPT"
    WHEN failureCodeInt = 2152398920 THEN "PROXY_*" -- CONNECTION_REFUSED"
    WHEN failureCodeInt = 2152398924 THEN "NET_PARTIAL_TRANSFER"
    WHEN failureCodeInt = 2152398930 THEN "NET_INADEQUATE_SECURITY"
    WHEN failureCodeInt = 2152398931 THEN "NET_HTTP2_SENT_GOAWAY"
    WHEN failureCodeInt = 2152400251 THEN "PROXY_*" -- _FORBIDDEN"
    WHEN failureCodeInt = 2152400255 THEN "PROXY_*" -- AUTHENTICATION_FAILED"
    WHEN failureCodeInt = 2152400349 THEN "PROXY_*" -- NOT_IMPLEMENTED"
    WHEN failureCodeInt = 2152400350 THEN "PROXY_*" -- BAD_GATEWAY"
    WHEN failureCodeInt = 2152400352 THEN "PROXY_*" -- GATEWAY_TIMEOUT"
    WHEN failureCodeInt = 2152400249 THEN "PROXY_*" -- UNAUTHORIZED"
    WHEN failureCodeInt = 2152400250 THEN "PROXY_*" -- PAYMENT_REQUIRED"
    WHEN failureCodeInt = 2152400253 THEN "PROXY_*" -- METHOD_NOT_ALLOWED"
    WHEN failureCodeInt = 2152400257 THEN "PROXY_*" -- CONFLICT"
    WHEN failureCodeInt = 2152400260 THEN "PROXY_*" -- PRECONDITION_FAILED"
    WHEN failureCodeInt = 2152400269 THEN "PROXY_*" -- MISDIRECTED_REQUEST"
    WHEN failureCodeInt = 2152400277 THEN "PROXY_*" -- TOO_MANY_REQUESTS"

    ELSE failureCode
  END AS failureCode
FROM
  counts
WHERE
  submission_date = @submission_date
