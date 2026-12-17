-- One row for each Firefox Desktop profile, partitioned on the date the profile was first seen.
-- prior_profiles is the number of other profiles in the same profile group that were first seen
-- on an earlier date. It is computed once, on the profile's first day, and never changes.
--
-- baseline_active_users_aggregates_v3 joins only the recent partitions of this table. This keeps
-- the full scan of profile groups out of the aggregate's daily run and its backfill.
{% if is_init() %}
  -- Count profiles for each (group, date) first, then run the window over those counts.
  -- A window over profiles would put all profiles without a group ID (most of the table)
  -- into one partition, and large groups of copied profiles into others, which can exceed
  -- the memory of one worker. Over (group, date) counts, a partition has at most one row
  -- for each date.
  WITH profiles AS (
    SELECT
      first_seen_date,
      client_id,
      legacy_telemetry_profile_group_id AS profile_group_id,
    FROM
      `moz-fx-data-shared-prod.firefox_desktop_derived.baseline_clients_first_seen_v1`
    WHERE
      first_seen_date IS NOT NULL
  ),
  group_days AS (
    SELECT
      profile_group_id,
      first_seen_date,
      COUNT(*) AS new_profiles,
    FROM
      profiles
    WHERE
      profile_group_id IS NOT NULL
    GROUP BY
      profile_group_id,
      first_seen_date
  ),
  group_days_prior AS (
    SELECT
      profile_group_id,
      first_seen_date,
      COALESCE(
        SUM(new_profiles) OVER (
          PARTITION BY
            profile_group_id
          ORDER BY
            first_seen_date
          ROWS BETWEEN
            UNBOUNDED PRECEDING
            AND 1 PRECEDING
        ),
        0
      ) AS prior_profiles,
    FROM
      group_days
  )
  SELECT
    profiles.first_seen_date,
    profiles.client_id,
    profiles.profile_group_id,
    group_days_prior.prior_profiles,
  FROM
    profiles
  LEFT JOIN
    group_days_prior
    USING (profile_group_id, first_seen_date)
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
