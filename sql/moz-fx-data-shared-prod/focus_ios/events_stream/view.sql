-- Generated via ./bqetl generate glean_usage
CREATE OR REPLACE VIEW
  `moz-fx-data-shared-prod.focus_ios.events_stream`
AS
WITH events_stream_union AS (
  SELECT
    "org_mozilla_ios_focus" AS normalized_app_id,
    e.*
  FROM
    `moz-fx-data-shared-prod.org_mozilla_ios_focus_derived.events_stream_v1` AS e
)
SELECT
  event_id,
  * EXCEPT (event_id),
  STRUCT(
    STRUCT(
      LAX_BOOL(event_extra.corrupt) AS `corrupt`,
      LAX_BOOL(event_extra.is_enabled) AS `is_enabled`,
      LAX_BOOL(event_extra.sampled_in) AS `sampled_in`
    ) AS `boolean`,
    STRUCT(
      LAX_INT64(event_extra.current_item) AS `current_item`,
      LAX_INT64(event_extra.flow_seq) AS `flow_seq`,
      LAX_INT64(event_extra.from_version) AS `from_version`,
      LAX_INT64(event_extra.initial_version) AS `initial_version`,
      LAX_INT64(event_extra.migrated_version) AS `migrated_version`,
      LAX_INT64(event_extra.session_seq) AS `session_seq`,
      LAX_INT64(event_extra.to_version) AS `to_version`
    ) AS `quantity`,
    STRUCT(
      JSON_VALUE(event_extra.branch) AS `branch`,
      JSON_VALUE(event_extra.card_type) AS `card_type`,
      JSON_VALUE(event_extra.conflict_slug) AS `conflict_slug`,
      JSON_VALUE(event_extra.engine_name) AS `engine_name`,
      JSON_VALUE(event_extra.error) AS `error`,
      JSON_VALUE(event_extra.error_string) AS `error_string`,
      JSON_VALUE(event_extra.experiment) AS `experiment`,
      JSON_VALUE(event_extra.experiment_type) AS `experiment_type`,
      JSON_VALUE(event_extra.feature_id) AS `feature_id`,
      JSON_VALUE(event_extra.flow_name) AS `flow_name`,
      JSON_VALUE(event_extra.item) AS `item`,
      JSON_VALUE(event_extra.language) AS `language`,
      JSON_VALUE(event_extra.migration_error) AS `migration_error`,
      JSON_VALUE(event_extra.part_id) AS `part_id`,
      JSON_VALUE(event_extra.reason) AS `reason`,
      JSON_VALUE(event_extra.session_id) AS `session_id`,
      JSON_VALUE(event_extra.session_start_time) AS `session_start_time`,
      JSON_VALUE(event_extra.slug) AS `slug`,
      JSON_VALUE(event_extra.source_of_change) AS `source_of_change`,
      JSON_VALUE(event_extra.status) AS `status`,
      JSON_VALUE(event_extra.terminating_event) AS `terminating_event`,
      JSON_VALUE(event_extra.tracker_changed) AS `tracker_changed`
    ) AS `string`
  ) AS extras
FROM
  events_stream_union
