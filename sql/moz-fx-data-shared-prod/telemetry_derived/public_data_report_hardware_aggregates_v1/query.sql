-- each client's CPU speed from its latest Glean metrics ping of the week that has one
WITH glean_cpu AS (
  SELECT
    metrics.uuid.legacy_telemetry_client_id,
    metrics.quantity.system_cpu_speed AS glean_cpu_speed
  FROM
    `moz-fx-data-shared-prod.firefox_desktop_stable.metrics_v1`
  WHERE
    DATE(submission_timestamp) >= @submission_date
    AND DATE(submission_timestamp) < DATE_ADD(@submission_date, INTERVAL 7 DAY)
    AND metrics.uuid.legacy_telemetry_client_id IS NOT NULL
    AND metrics.quantity.system_cpu_speed IS NOT NULL
  QUALIFY
    ROW_NUMBER() OVER (
      PARTITION BY
        metrics.uuid.legacy_telemetry_client_id
      ORDER BY
        submission_timestamp DESC
    ) = 1
),
rank_per_client AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY client_id ORDER BY submission_timestamp DESC) AS rn,
  FROM
    `moz-fx-data-shared-prod.telemetry_stable.main_v5`
  WHERE
    DATE(submission_timestamp) >= @submission_date
    AND DATE(submission_timestamp) < DATE_ADD(@submission_date, INTERVAL 7 DAY)
),
latest_per_client_all AS (
  SELECT
    *
  FROM
    rank_per_client
  WHERE
    rn = 1
),
-- each Glean metrics ping of the week, from 2027-02-01 only, with its dimensions mapped to
-- legacy's values and empty strings as NULL; the OS version falls back to client_info's, with
-- 'Unknown' as NULL; CPU vendor and speed stay raw for the legacy fill
glean_pings_staging AS (
  SELECT
    client_info.client_id AS glean_client_id,
    NULLIF(metrics.uuid.legacy_telemetry_client_id, '') AS legacy_telemetry_client_id,
    submission_timestamp,
    document_id,
    SAFE_CAST(
      SPLIT(client_info.app_display_version, '.')[SAFE_OFFSET(0)] AS INT64
    ) AS major_version,
    NULLIF(metrics.string.system_os_name, '') AS system_os_name,
    IF(
      client_info.architecture = 'x86_64',
      'x86-64',
      NULLIF(client_info.architecture, '')
    ) AS browser_arch,
    COALESCE(
      IF(
        COALESCE(NULLIF(metrics.string.system_os_name, ''), NULLIF(client_info.os, '')) = 'Windows',
        'Windows_NT',
        COALESCE(NULLIF(metrics.string.system_os_name, ''), NULLIF(client_info.os, ''))
      ),
      'Other'
    ) AS os_name,
    COALESCE(
      CASE
        WHEN COALESCE(NULLIF(metrics.string.system_os_name, ''), NULLIF(client_info.os, '')) IN (
            'Linux',
            'Darwin'
          )
          THEN CONCAT(
              REGEXP_EXTRACT(
                COALESCE(
                  NULLIF(metrics.string.system_os_version, ''),
                  NULLIF(NULLIF(client_info.os_version, ''), 'Unknown')
                ),
                r"^[0-9]+"
              ),
              '.x'
            )
        WHEN COALESCE(NULLIF(metrics.string.system_os_name, ''), NULLIF(client_info.os, '')) IN (
            'Windows',
            'Windows_NT'
          )
          AND COALESCE(
            NULLIF(metrics.string.system_os_version, ''),
            NULLIF(NULLIF(client_info.os_version, ''), 'Unknown')
          ) = '10.0'
          AND metrics.quantity.system_os_windows_build_number >= 20000
          THEN CONCAT(
              '10.0.',
              CAST(
                CAST(
                  FLOOR(metrics.quantity.system_os_windows_build_number / 10000) AS INT64
                ) AS STRING
              ),
              'xxxx'
            )
        ELSE COALESCE(
            NULLIF(metrics.string.system_os_version, ''),
            NULLIF(NULLIF(client_info.os_version, ''), 'Unknown')
          )
      END,
      'Other'
    ) AS os_version,
    CAST(metrics.quantity.system_memory AS FLOAT64) AS memory_mb,
    COALESCE(metrics.boolean.system_is_wow_64, FALSE) AS is_wow64,
    JSON_VALUE(metrics.object.gfx_adapters, '$[0].vendorID') AS gfx0_vendor_id,
    JSON_VALUE(metrics.object.gfx_adapters, '$[0].deviceID') AS gfx0_device_id,
    IF(
      ARRAY_LENGTH(JSON_QUERY_ARRAY(metrics.object.gfx_monitors)) > 0,
      SAFE_CAST(JSON_VALUE(metrics.object.gfx_monitors, '$[0].screenWidth') AS INT64),
      0
    ) AS screen_width,
    IF(
      ARRAY_LENGTH(JSON_QUERY_ARRAY(metrics.object.gfx_monitors)) > 0,
      SAFE_CAST(JSON_VALUE(metrics.object.gfx_monitors, '$[0].screenHeight') AS INT64),
      0
    ) AS screen_height,
    metrics.quantity.system_cpu_physical_cores AS cpu_cores,
    NULLIF(metrics.string.system_cpu_vendor, '') AS system_cpu_vendor,
    NULLIF(metrics.string.system_cpu_name, '') AS system_cpu_name,
    metrics.quantity.system_cpu_speed
  FROM
    `moz-fx-data-shared-prod.firefox_desktop_stable.metrics_v1`
  WHERE
    DATE(submission_timestamp) >= @submission_date
    AND DATE(submission_timestamp) < DATE_ADD(@submission_date, INTERVAL 7 DAY)
    -- the switch: earlier weeks read no Glean pings, so they run as before
    AND @submission_date >= DATE '2027-02-01'
),
-- each Glean client id's legacy id, resolved across the whole week
glean_identities_intermediate AS (
  SELECT
    glean_client_id,
    MAX(legacy_telemetry_client_id) AS legacy_client_id
  FROM
    glean_pings_staging
  GROUP BY
    glean_client_id
),
-- each client's chosen ping: its latest with an OS name, or else its latest; profiles
-- sharing a legacy id are one client
glean_chosen_ping_intermediate AS (
  SELECT
    glean_pings_staging.* EXCEPT (legacy_telemetry_client_id),
    glean_identities_intermediate.legacy_client_id
  FROM
    glean_pings_staging
  INNER JOIN
    glean_identities_intermediate
    USING (glean_client_id)
  QUALIFY
    ROW_NUMBER() OVER (
      PARTITION BY
        COALESCE(
          glean_identities_intermediate.legacy_client_id,
          glean_pings_staging.glean_client_id
        )
      ORDER BY
        glean_pings_staging.system_os_name IS NOT NULL DESC,
        glean_pings_staging.submission_timestamp DESC,
        -- a tiebreaker, so the same ping is chosen on every run
        glean_pings_staging.document_id
    ) = 1
),
-- each client counted from Glean: a chosen ping of Firefox 140 or later, with CPU vendor and
-- speed filled from its legacy main ping where Glean has none
glean_latest_per_client_intermediate AS (
  SELECT
    chosen.legacy_client_id,
    chosen.browser_arch,
    chosen.os_name,
    chosen.os_version,
    chosen.memory_mb,
    chosen.is_wow64,
    chosen.gfx0_vendor_id,
    chosen.gfx0_device_id,
    chosen.screen_width,
    chosen.screen_height,
    chosen.cpu_cores,
    -- the Apple rule reads the legacy CPU name only when the vendor comes from legacy too, so a
    -- Glean vendor is never replaced because of a legacy name
    IF(
      STARTS_WITH(
        IF(
          chosen.system_cpu_vendor IS NULL,
          COALESCE(chosen.system_cpu_name, legacy.environment.system.cpu.name),
          chosen.system_cpu_name
        ),
        'Apple '
      ),
      'Apple',
      COALESCE(chosen.system_cpu_vendor, legacy.environment.system.cpu.vendor)
    ) AS cpu_vendor,
    CAST(
      COALESCE(chosen.system_cpu_speed, legacy.environment.system.cpu.speed_m_hz) AS FLOAT64
    ) AS cpu_speed,
    -- Glean has no Flash source
    FALSE AS has_flash
  FROM
    glean_chosen_ping_intermediate AS chosen
  LEFT JOIN
    latest_per_client_all AS legacy
    ON legacy.client_id = chosen.legacy_client_id
  WHERE
    chosen.major_version >= 140
),
-- every legacy id a client counted from Glean reported in any ping of the week, so the legacy
-- side drops each of them, not only the one kept as its identity
glean_counted_legacy_ids_intermediate AS (
  SELECT DISTINCT
    glean_pings_staging.legacy_telemetry_client_id
  FROM
    glean_pings_staging
  INNER JOIN
    glean_identities_intermediate
    USING (glean_client_id)
  INNER JOIN
    glean_chosen_ping_intermediate AS chosen
    ON COALESCE(
      glean_identities_intermediate.legacy_client_id,
      glean_identities_intermediate.glean_client_id
    ) = COALESCE(chosen.legacy_client_id, chosen.glean_client_id)
  WHERE
    chosen.major_version >= 140
    AND glean_pings_staging.legacy_telemetry_client_id IS NOT NULL
),
-- each client counted from legacy: its latest main ping, apart from clients counted from Glean
latest_per_client AS (
  SELECT
    environment.build.architecture AS browser_arch,
    COALESCE(environment.system.os.name, 'Other') AS os_name,
    COALESCE(
      CASE
        WHEN environment.system.os.name IN ('Linux', 'Darwin')
          THEN CONCAT(REGEXP_EXTRACT(environment.system.os.version, r"^[0-9]+"), '.x')
        WHEN environment.system.os.name = 'Windows_NT'
          AND environment.system.os.version = '10.0'
          AND environment.system.os.windows_build_number >= 20000
          THEN CONCAT(
              '10.0.',
              CAST(
                CAST(FLOOR(environment.system.os.windows_build_number / 10000) AS INT64) AS STRING
              ),
              'xxxx'
            )
        ELSE environment.system.os.version
      END,
      'Other'
    ) AS os_version,
    environment.system.memory_mb,
    COALESCE(environment.system.is_wow64, FALSE) AS is_wow64,
    IF(
      ARRAY_LENGTH(environment.system.gfx.adapters) > 0,
      environment.system.gfx.adapters[OFFSET(0)].vendor_id,
      NULL
    ) AS gfx0_vendor_id,
    IF(
      ARRAY_LENGTH(environment.system.gfx.adapters) > 0,
      environment.system.gfx.adapters[OFFSET(0)].device_id,
      NULL
    ) AS gfx0_device_id,
    IF(
      ARRAY_LENGTH(environment.system.gfx.monitors) > 0,
      environment.system.gfx.monitors[OFFSET(0)].screen_width,
      0
    ) AS screen_width,
    IF(
      ARRAY_LENGTH(environment.system.gfx.monitors) > 0,
      environment.system.gfx.monitors[OFFSET(0)].screen_height,
      0
    ) AS screen_height,
    environment.system.cpu.cores AS cpu_cores,
    IF(
      STARTS_WITH(environment.system.cpu.name, 'Apple '),
      'Apple',
      environment.system.cpu.vendor
    ) AS cpu_vendor,
    COALESCE(environment.system.cpu.speed_m_hz, glean_cpu.glean_cpu_speed) AS cpu_speed,
    'Shockwave Flash' IN (SELECT name FROM UNNEST(environment.addons.active_plugins)) AS has_flash
  FROM
    latest_per_client_all
  LEFT JOIN
    glean_cpu
    ON glean_cpu.legacy_telemetry_client_id = client_id
  LEFT JOIN
    glean_counted_legacy_ids_intermediate
    ON glean_counted_legacy_ids_intermediate.legacy_telemetry_client_id = latest_per_client_all.client_id
  WHERE
    glean_counted_legacy_ids_intermediate.legacy_telemetry_client_id IS NULL
),
-- every client, from legacy or Glean, each once
latest_per_client_all_sources AS (
  SELECT
    *
  FROM
    latest_per_client
  UNION ALL
  SELECT
    * EXCEPT (legacy_client_id)
  FROM
    glean_latest_per_client_intermediate
),
transformed AS (
  SELECT
    browser_arch,
    CONCAT(os_name, '-', os_version) AS os,
    COALESCE(SAFE_CAST(ROUND(memory_mb / 1024.0) AS INT64), 0) AS memory_gb,
    is_wow64,
    gfx0_vendor_id,
    gfx0_device_id,
    CONCAT(CAST(screen_width AS STRING), 'x', CAST(screen_height AS STRING)) AS resolution,
    cpu_cores,
    cpu_vendor,
    -- FORMAT with %t instead of cast to retain .0
    IF(cpu_speed IS NULL, 'Other', FORMAT('%t', ROUND(cpu_speed / 1000, 1))) AS cpu_speed,
    has_flash
  FROM
    latest_per_client_all_sources
),
by_dimensions AS (
  SELECT
    *,
    COUNT(*) AS client_count
  FROM
    transformed
  GROUP BY
    browser_arch,
    os,
    memory_gb,
    is_wow64,
    gfx0_vendor_id,
    gfx0_device_id,
    resolution,
    cpu_cores,
    cpu_vendor,
    cpu_speed,
    has_flash
)
SELECT
  @submission_date AS date_from,
  DATE_ADD(@submission_date, INTERVAL 7 DAY) AS date_to,
  *,
FROM
  by_dimensions
