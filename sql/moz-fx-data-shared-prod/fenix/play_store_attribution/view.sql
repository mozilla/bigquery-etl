-- Generated via ./bqetl generate glean_usage
CREATE OR REPLACE VIEW
  `moz-fx-data-shared-prod.fenix.play_store_attribution`
AS
SELECT
  "org_mozilla_firefox" AS normalized_app_id,
  mozfun.norm.fenix_app_info(
    "org_mozilla_firefox",
    client_info.app_build
  ).channel AS normalized_channel,
  additional_properties,
  client_info,
  document_id,
  events,
  metadata,
  STRUCT(
    STRUCT(
      metrics.labeled_counter.glean_error_invalid_label,
      metrics.labeled_counter.glean_error_invalid_overflow,
      metrics.labeled_counter.glean_error_invalid_state,
      metrics.labeled_counter.glean_error_invalid_value
    ) AS `labeled_counter`,
    STRUCT(
      metrics.string.glean_client_annotation_experimentation_id,
      metrics.string.play_store_attribution_campaign,
      metrics.string.play_store_attribution_content,
      metrics.string.play_store_attribution_medium,
      metrics.string.play_store_attribution_response_code,
      metrics.string.play_store_attribution_source,
      metrics.string.play_store_attribution_term,
      metrics.string.meta_attribution_app,
      metrics.string.meta_attribution_nonce,
      metrics.string.meta_attribution_t
    ) AS `string`,
    STRUCT(
      metrics.text2.play_store_attribution_install_referrer_response,
      metrics.text2.meta_attribution_data
    ) AS `text2`,
    STRUCT(metrics.string_list.glean_ping_uploader_capabilities) AS `string_list`,
    STRUCT(
      metrics.timing_distribution.play_store_attribution_attribution_time
    ) AS `timing_distribution`,
    STRUCT(metrics.boolean.play_store_attribution_pairing_campaign) AS `boolean`,
    STRUCT(
      metrics.text.play_store_attribution_install_referrer_response,
      metrics.text.meta_attribution_data
    ) AS `text`
  ) AS `metrics`,
  normalized_app_name,
  normalized_country_code,
  normalized_os,
  normalized_os_version,
  ping_info,
  sample_id,
  submission_timestamp,
  app_version_major,
  app_version_minor,
  app_version_patch,
  is_bot_generated
FROM
  `moz-fx-data-shared-prod.org_mozilla_firefox.play_store_attribution`
UNION ALL
SELECT
  "org_mozilla_firefox_beta" AS normalized_app_id,
  mozfun.norm.fenix_app_info(
    "org_mozilla_firefox_beta",
    client_info.app_build
  ).channel AS normalized_channel,
  additional_properties,
  client_info,
  document_id,
  events,
  metadata,
  STRUCT(
    STRUCT(
      metrics.labeled_counter.glean_error_invalid_label,
      metrics.labeled_counter.glean_error_invalid_overflow,
      metrics.labeled_counter.glean_error_invalid_state,
      metrics.labeled_counter.glean_error_invalid_value
    ) AS `labeled_counter`,
    STRUCT(
      metrics.string.glean_client_annotation_experimentation_id,
      metrics.string.play_store_attribution_campaign,
      metrics.string.play_store_attribution_content,
      metrics.string.play_store_attribution_medium,
      metrics.string.play_store_attribution_response_code,
      metrics.string.play_store_attribution_source,
      metrics.string.play_store_attribution_term,
      metrics.string.meta_attribution_app,
      metrics.string.meta_attribution_nonce,
      metrics.string.meta_attribution_t
    ) AS `string`,
    STRUCT(
      metrics.text2.play_store_attribution_install_referrer_response,
      metrics.text2.meta_attribution_data
    ) AS `text2`,
    STRUCT(metrics.string_list.glean_ping_uploader_capabilities) AS `string_list`,
    STRUCT(
      metrics.timing_distribution.play_store_attribution_attribution_time
    ) AS `timing_distribution`,
    STRUCT(metrics.boolean.play_store_attribution_pairing_campaign) AS `boolean`,
    STRUCT(
      metrics.text.play_store_attribution_install_referrer_response,
      metrics.text.meta_attribution_data
    ) AS `text`
  ) AS `metrics`,
  normalized_app_name,
  normalized_country_code,
  normalized_os,
  normalized_os_version,
  ping_info,
  sample_id,
  submission_timestamp,
  app_version_major,
  app_version_minor,
  app_version_patch,
  is_bot_generated
FROM
  `moz-fx-data-shared-prod.org_mozilla_firefox_beta.play_store_attribution`
UNION ALL
SELECT
  "org_mozilla_fenix" AS normalized_app_id,
  mozfun.norm.fenix_app_info(
    "org_mozilla_fenix",
    client_info.app_build
  ).channel AS normalized_channel,
  additional_properties,
  client_info,
  document_id,
  events,
  metadata,
  STRUCT(
    STRUCT(
      metrics.labeled_counter.glean_error_invalid_label,
      metrics.labeled_counter.glean_error_invalid_overflow,
      metrics.labeled_counter.glean_error_invalid_state,
      metrics.labeled_counter.glean_error_invalid_value
    ) AS `labeled_counter`,
    STRUCT(
      metrics.string.glean_client_annotation_experimentation_id,
      metrics.string.play_store_attribution_campaign,
      metrics.string.play_store_attribution_content,
      metrics.string.play_store_attribution_medium,
      metrics.string.play_store_attribution_response_code,
      metrics.string.play_store_attribution_source,
      metrics.string.play_store_attribution_term,
      metrics.string.meta_attribution_app,
      metrics.string.meta_attribution_nonce,
      metrics.string.meta_attribution_t
    ) AS `string`,
    STRUCT(
      metrics.text2.play_store_attribution_install_referrer_response,
      metrics.text2.meta_attribution_data
    ) AS `text2`,
    STRUCT(metrics.string_list.glean_ping_uploader_capabilities) AS `string_list`,
    STRUCT(
      metrics.timing_distribution.play_store_attribution_attribution_time
    ) AS `timing_distribution`,
    STRUCT(metrics.boolean.play_store_attribution_pairing_campaign) AS `boolean`,
    STRUCT(
      metrics.text.play_store_attribution_install_referrer_response,
      metrics.text.meta_attribution_data
    ) AS `text`
  ) AS `metrics`,
  normalized_app_name,
  normalized_country_code,
  normalized_os,
  normalized_os_version,
  ping_info,
  sample_id,
  submission_timestamp,
  app_version_major,
  app_version_minor,
  app_version_patch,
  is_bot_generated
FROM
  `moz-fx-data-shared-prod.org_mozilla_fenix.play_store_attribution`
UNION ALL
SELECT
  "org_mozilla_fenix_nightly" AS normalized_app_id,
  mozfun.norm.fenix_app_info(
    "org_mozilla_fenix_nightly",
    client_info.app_build
  ).channel AS normalized_channel,
  additional_properties,
  STRUCT(
    client_info.android_sdk_version,
    client_info.app_build,
    client_info.app_channel,
    client_info.app_display_version,
    client_info.architecture,
    client_info.build_date,
    client_info.client_id,
    client_info.device_manufacturer,
    client_info.device_model,
    client_info.first_run_date,
    client_info.locale,
    client_info.os,
    client_info.os_version,
    client_info.session_count,
    client_info.session_id,
    client_info.telemetry_sdk_build,
    client_info.windows_build_number,
    client_info.attribution,
    client_info.distribution
  ) AS `client_info`,
  document_id,
  ARRAY(
    SELECT
      STRUCT(
        events.category,
        events.extra,
        events.name,
        events.timestamp,
        events.session,
        events.flows
      )
    FROM
      UNNEST(events) AS `events`
  ) AS `events`,
  metadata,
  STRUCT(
    STRUCT(
      metrics.labeled_counter.glean_error_invalid_label,
      metrics.labeled_counter.glean_error_invalid_overflow,
      metrics.labeled_counter.glean_error_invalid_state,
      metrics.labeled_counter.glean_error_invalid_value
    ) AS `labeled_counter`,
    STRUCT(
      metrics.string.glean_client_annotation_experimentation_id,
      metrics.string.play_store_attribution_campaign,
      metrics.string.play_store_attribution_content,
      metrics.string.play_store_attribution_medium,
      metrics.string.play_store_attribution_response_code,
      metrics.string.play_store_attribution_source,
      metrics.string.play_store_attribution_term,
      metrics.string.meta_attribution_app,
      metrics.string.meta_attribution_nonce,
      metrics.string.meta_attribution_t
    ) AS `string`,
    STRUCT(
      metrics.text2.play_store_attribution_install_referrer_response,
      metrics.text2.meta_attribution_data
    ) AS `text2`,
    STRUCT(metrics.string_list.glean_ping_uploader_capabilities) AS `string_list`,
    STRUCT(
      STRUCT(
        CAST(NULL AS INTEGER) AS `bucket_count`,
        CAST(NULL AS INTEGER) AS `count`,
        CAST(NULL AS STRING) AS `histogram_type`,
        CAST(NULL AS INTEGER) AS `overflow`,
        CAST(NULL AS ARRAY<FLOAT64>) AS `range`,
        metrics.timing_distribution.play_store_attribution_attribution_time.sum,
        CAST(NULL AS STRING) AS `time_unit`,
        CAST(NULL AS INTEGER) AS `underflow`,
        metrics.timing_distribution.play_store_attribution_attribution_time.values
      ) AS `play_store_attribution_attribution_time`
    ) AS `timing_distribution`,
    STRUCT(metrics.boolean.play_store_attribution_pairing_campaign) AS `boolean`,
    STRUCT(
      metrics.text.play_store_attribution_install_referrer_response,
      metrics.text.meta_attribution_data
    ) AS `text`
  ) AS `metrics`,
  normalized_app_name,
  normalized_country_code,
  normalized_os,
  normalized_os_version,
  STRUCT(
    ping_info.end_time,
    ping_info.experiments,
    ping_info.ping_type,
    ping_info.reason,
    ping_info.seq,
    ping_info.start_time,
    ping_info.server_knobs_config,
    ping_info.parsed_start_time,
    ping_info.parsed_end_time
  ) AS `ping_info`,
  sample_id,
  submission_timestamp,
  app_version_major,
  app_version_minor,
  app_version_patch,
  is_bot_generated
FROM
  `moz-fx-data-shared-prod.org_mozilla_fenix_nightly.play_store_attribution`
UNION ALL
SELECT
  "org_mozilla_fennec_aurora" AS normalized_app_id,
  mozfun.norm.fenix_app_info(
    "org_mozilla_fennec_aurora",
    client_info.app_build
  ).channel AS normalized_channel,
  additional_properties,
  STRUCT(
    client_info.android_sdk_version,
    client_info.app_build,
    client_info.app_channel,
    client_info.app_display_version,
    client_info.architecture,
    client_info.build_date,
    client_info.client_id,
    client_info.device_manufacturer,
    client_info.device_model,
    client_info.first_run_date,
    client_info.locale,
    client_info.os,
    client_info.os_version,
    client_info.session_count,
    client_info.session_id,
    client_info.telemetry_sdk_build,
    client_info.windows_build_number,
    client_info.attribution,
    client_info.distribution
  ) AS `client_info`,
  document_id,
  ARRAY(
    SELECT
      STRUCT(
        events.category,
        events.extra,
        events.name,
        events.timestamp,
        events.session,
        events.flows
      )
    FROM
      UNNEST(events) AS `events`
  ) AS `events`,
  metadata,
  STRUCT(
    STRUCT(
      metrics.labeled_counter.glean_error_invalid_label,
      metrics.labeled_counter.glean_error_invalid_overflow,
      metrics.labeled_counter.glean_error_invalid_state,
      metrics.labeled_counter.glean_error_invalid_value
    ) AS `labeled_counter`,
    STRUCT(
      metrics.string.glean_client_annotation_experimentation_id,
      metrics.string.play_store_attribution_campaign,
      metrics.string.play_store_attribution_content,
      metrics.string.play_store_attribution_medium,
      metrics.string.play_store_attribution_response_code,
      metrics.string.play_store_attribution_source,
      metrics.string.play_store_attribution_term,
      metrics.string.meta_attribution_app,
      metrics.string.meta_attribution_nonce,
      metrics.string.meta_attribution_t
    ) AS `string`,
    STRUCT(
      metrics.text2.play_store_attribution_install_referrer_response,
      metrics.text2.meta_attribution_data
    ) AS `text2`,
    STRUCT(metrics.string_list.glean_ping_uploader_capabilities) AS `string_list`,
    STRUCT(
      STRUCT(
        CAST(NULL AS INTEGER) AS `bucket_count`,
        CAST(NULL AS INTEGER) AS `count`,
        CAST(NULL AS STRING) AS `histogram_type`,
        CAST(NULL AS INTEGER) AS `overflow`,
        CAST(NULL AS ARRAY<FLOAT64>) AS `range`,
        metrics.timing_distribution.play_store_attribution_attribution_time.sum,
        CAST(NULL AS STRING) AS `time_unit`,
        CAST(NULL AS INTEGER) AS `underflow`,
        metrics.timing_distribution.play_store_attribution_attribution_time.values
      ) AS `play_store_attribution_attribution_time`
    ) AS `timing_distribution`,
    STRUCT(metrics.boolean.play_store_attribution_pairing_campaign) AS `boolean`,
    STRUCT(
      metrics.text.play_store_attribution_install_referrer_response,
      metrics.text.meta_attribution_data
    ) AS `text`
  ) AS `metrics`,
  normalized_app_name,
  normalized_country_code,
  normalized_os,
  normalized_os_version,
  STRUCT(
    ping_info.end_time,
    ping_info.experiments,
    ping_info.ping_type,
    ping_info.reason,
    ping_info.seq,
    ping_info.start_time,
    ping_info.server_knobs_config,
    ping_info.parsed_start_time,
    ping_info.parsed_end_time
  ) AS `ping_info`,
  sample_id,
  submission_timestamp,
  app_version_major,
  app_version_minor,
  app_version_patch,
  is_bot_generated
FROM
  `moz-fx-data-shared-prod.org_mozilla_fennec_aurora.play_store_attribution`
