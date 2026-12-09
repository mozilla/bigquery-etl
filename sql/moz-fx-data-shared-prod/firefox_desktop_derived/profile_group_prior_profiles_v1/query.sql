-- One row for each Firefox Desktop profile, partitioned on the date the profile was first seen.
-- prior_profiles is the number of other profiles in the same profile group that were first seen
-- on an earlier date. It is computed once, on the profile's first day, and never changes.
--
-- baseline_active_users_aggregates_v3 joins only the recent partitions of this table. This keeps
-- the full scan of profile groups out of the aggregate's daily run and its backfill.
{% if is_init() %}
  SELECT
    first_seen_date,
    client_id,
    legacy_telemetry_profile_group_id AS profile_group_id,
    IF(
      legacy_telemetry_profile_group_id IS NULL,
      NULL,
      COUNT(*) OVER (
        PARTITION BY
          legacy_telemetry_profile_group_id
        ORDER BY
          UNIX_DATE(first_seen_date)
        RANGE BETWEEN
          UNBOUNDED PRECEDING
          AND 1 PRECEDING
      )
    ) AS prior_profiles,
  FROM
    `moz-fx-data-shared-prod.firefox_desktop_derived.baseline_clients_first_seen_v1`
  WHERE
    first_seen_date IS NOT NULL
{% else %}
  WITH new_profiles AS (
    SELECT
      first_seen_date,
      client_id,
      legacy_telemetry_profile_group_id AS profile_group_id,
    FROM
      `moz-fx-data-shared-prod.firefox_desktop_derived.baseline_clients_first_seen_v1`
    WHERE
      first_seen_date = @submission_date
  ),
  earlier_profiles AS (
    SELECT
      legacy_telemetry_profile_group_id AS profile_group_id,
      COUNT(*) AS prior_profiles,
    FROM
      `moz-fx-data-shared-prod.firefox_desktop_derived.baseline_clients_first_seen_v1`
    WHERE
      first_seen_date < @submission_date
      AND legacy_telemetry_profile_group_id IN (
        SELECT
          profile_group_id
        FROM
          new_profiles
        WHERE
          profile_group_id IS NOT NULL
      )
    GROUP BY
      profile_group_id
  )
  SELECT
    new_profiles.first_seen_date,
    new_profiles.client_id,
    new_profiles.profile_group_id,
    IF(
      new_profiles.profile_group_id IS NULL,
      NULL,
      COALESCE(earlier_profiles.prior_profiles, 0)
    ) AS prior_profiles,
  FROM
    new_profiles
  LEFT JOIN
    earlier_profiles
    USING (profile_group_id)
{% endif %}
