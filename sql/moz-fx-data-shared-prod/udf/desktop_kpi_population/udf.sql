-- Decides whether a row of firefox_desktop_derived.baseline_active_users_aggregates_v3 counts
-- toward the Firefox Desktop active users KPI.
--
-- The aggregate stores facts about each profile. This function holds the decision. To change
-- what counts, edit a branch here and raise definition_version. No backfill is needed: the KPI
-- view calls this function when it is read, so a change applies to all dates at once.
--
-- Rules are checked in order. The first matching branch wins.
-- To limit a rule to a fixed period, add a condition on submission_date to its branch.
CREATE OR REPLACE FUNCTION udf.desktop_kpi_population(
  submission_date DATE,
  os STRING,
  launch_reason STRING,
  last_active_age STRING,
  profile_group_prior_profiles STRING,
  automation_service STRING,
  build_published STRING,
  country STRING,
  distribution_id STRING,
  is_default_browser BOOLEAN
)
RETURNS STRUCT<
  population_class STRING,
  treatment STRING,
  rule_id STRING,
  definition_version INT64
> AS (
  CASE
    -- R0b: rows copied from v2 for dates older than the client-level table's retention.
    -- They have no facts. 2025-01-01 is the first date rebuilt from baseline_active_users_v1
    -- (DENG-12092); earlier dates were copied from v2. It is 61 days after 2024-11-01, the
    -- oldest partition of profile_group_prior_profiles_v1 when the copy was planned
    -- (2026-12-16), so the group rows for the first rebuilt dates still exist when the
    -- rebuild runs.
    WHEN (
        launch_reason IS NULL
        OR last_active_age IS NULL
        OR profile_group_prior_profiles IS NULL
        OR automation_service IS NULL
        OR build_published IS NULL
      )
      AND submission_date < DATE '2025-01-01'
      THEN STRUCT(
          'pre_facts_history' AS population_class,
          'count' AS treatment,
          'R0b' AS rule_id,
          2 AS definition_version
        )
    -- R0a: shredder-mitigation residual rows. They hold profiles that were deleted after v2
    -- was written, so their facts are unknown. They count, as they did in v2.
    WHEN launch_reason IS NULL
      OR last_active_age IS NULL
      OR profile_group_prior_profiles IS NULL
      OR automation_service IS NULL
      OR build_published IS NULL
      THEN ('deleted_unattributed', 'count', 'R0a', 2)
    -- R1: named automation and testing services.
    WHEN automation_service = 'browserstack'
      THEN ('test_service', 'exclude', 'R1', 2)
    -- R4: profiles in a group with a few earlier profiles, as when a person makes a new
    -- profile from the Profiles menu. Must come before R2 and R3.
    WHEN launch_reason = 'argument-profile'
      AND last_active_age IN ('0', '1')
      AND profile_group_prior_profiles IN ('1', '2-5')
      THEN ('multi_profile_user', 'count', 'R4', 2)
    -- R2: Linux profiles launched with -profile and active only on their first two days.
    WHEN os = 'Linux'
      AND launch_reason = 'argument-profile'
      AND last_active_age IN ('0', '1')
      THEN ('disposable_automation', 'exclude', 'R2', 2)
    -- R3: the R2 pattern on Windows and Mac, only on builds that Mozilla did not publish.
    WHEN os IN ('Windows', 'Mac')
      AND launch_reason = 'argument-profile'
      AND last_active_age IN ('0', '1')
      AND build_published = 'no'
      THEN ('disposable_automation', 'exclude', 'R3', 2)
    -- R5: a short-lived Linux fleet that does not launch with -profile, so R2 misses it. First seen
    -- on 2026-03-24. The date keeps the rule from changing the KPI before the fleet existed.
    -- Profiles in a group with 1 to 5 earlier profiles still count, as in R4.
    WHEN submission_date >= DATE '2026-03-24'
      AND os = 'Linux'
      AND country = 'US'
      AND distribution_id = 'canonical-002'
      AND launch_reason = 'other'
      AND last_active_age = '0'
      AND profile_group_prior_profiles NOT IN ('1', '2-5')
      AND is_default_browser IS NOT TRUE
      THEN ('disposable_automation', 'exclude', 'R5', 2)
    -- R0: everything else. 'unclassified', not 'human': these rows matched no other rule, which
    -- leaves room for later classes, such as AI agents, that may count.
    ELSE ('unclassified', 'count', 'R0', 2)
  END
);

-- Tests
SELECT
  -- R0b and R0a: rows without facts.
  mozfun.assert.equals(
    'R0b',
    udf.desktop_kpi_population(
      '2024-12-31',
      'Linux',
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL
    ).rule_id
  ),
  mozfun.assert.equals(
    'R0a',
    udf.desktop_kpi_population(
      '2025-01-01',
      'Linux',
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL
    ).rule_id
  ),
  mozfun.assert.equals(
    'count',
    udf.desktop_kpi_population(
      '2025-01-01',
      'Linux',
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL
    ).treatment
  ),
  -- R1 wins over R2.
  mozfun.assert.equals(
    'R1',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'argument-profile',
      '0',
      '0',
      'browserstack',
      'yes',
      NULL,
      NULL,
      NULL
    ).rule_id
  ),
  -- R4 wins over R2.
  mozfun.assert.equals(
    'R4',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'argument-profile',
      '1',
      '2-5',
      'none',
      'no',
      NULL,
      NULL,
      NULL
    ).rule_id
  ),
  -- A group with 6 or more earlier profiles does not get R4.
  mozfun.assert.equals(
    'R2',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'argument-profile',
      '0',
      '6+',
      'none',
      'no',
      NULL,
      NULL,
      NULL
    ).rule_id
  ),
  mozfun.assert.equals(
    'exclude',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'argument-profile',
      '0',
      '0',
      'none',
      'no',
      NULL,
      NULL,
      NULL
    ).treatment
  ),
  -- R2 does not apply after the second day.
  mozfun.assert.equals(
    'R0',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'argument-profile',
      '2-6',
      '0',
      'none',
      'no',
      NULL,
      NULL,
      NULL
    ).rule_id
  ),
  -- R3 applies on Windows and Mac only to unpublished builds.
  mozfun.assert.equals(
    'R3',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Windows',
      'argument-profile',
      '0',
      '0',
      'none',
      'no',
      NULL,
      NULL,
      NULL
    ).rule_id
  ),
  mozfun.assert.equals(
    'R0',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Mac',
      'argument-profile',
      '0',
      '0',
      'none',
      'yes',
      NULL,
      NULL,
      NULL
    ).rule_id
  ),
  -- R5 matches the Linux fleet, from its first day.
  mozfun.assert.equals(
    'R5',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'other',
      '0',
      '0',
      'none',
      'no',
      'US',
      'canonical-002',
      FALSE
    ).rule_id
  ),
  mozfun.assert.equals(
    'exclude',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'other',
      '0',
      '0',
      'none',
      'no',
      'US',
      'canonical-002',
      FALSE
    ).treatment
  ),
  mozfun.assert.equals(
    'R5',
    udf.desktop_kpi_population(
      '2026-03-24',
      'Linux',
      'other',
      '0',
      '0',
      'none',
      'no',
      'US',
      'canonical-002',
      FALSE
    ).rule_id
  ),
  mozfun.assert.equals(
    'R5',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'other',
      '0',
      '0',
      'none',
      'no',
      'US',
      'canonical-002',
      NULL
    ).rule_id
  ),
  -- R5 matches when the profile group is large, unknown, or missing (late or incomplete data).
  mozfun.assert.equals(
    'R5',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'other',
      '0',
      '6+',
      'none',
      'no',
      'US',
      'canonical-002',
      FALSE
    ).rule_id
  ),
  mozfun.assert.equals(
    'R5',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'other',
      '0',
      'unknown',
      'none',
      'no',
      'US',
      'canonical-002',
      FALSE
    ).rule_id
  ),
  mozfun.assert.equals(
    'R5',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'other',
      '0',
      'missing',
      'none',
      'no',
      'US',
      'canonical-002',
      FALSE
    ).rule_id
  ),
  -- R5 does not match when any one condition differs.
  mozfun.assert.equals(
    'R0',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'other',
      '0',
      '2-5',
      'none',
      'no',
      'US',
      'canonical-002',
      FALSE
    ).rule_id
  ),
  mozfun.assert.equals(
    'R0',
    udf.desktop_kpi_population(
      '2026-03-23',
      'Linux',
      'other',
      '0',
      '0',
      'none',
      'no',
      'US',
      'canonical-002',
      FALSE
    ).rule_id
  ),
  mozfun.assert.equals(
    'R0',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Windows',
      'other',
      '0',
      '0',
      'none',
      'no',
      'US',
      'canonical-002',
      FALSE
    ).rule_id
  ),
  mozfun.assert.equals(
    'R0',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'unknown',
      '0',
      '0',
      'none',
      'no',
      'US',
      'canonical-002',
      FALSE
    ).rule_id
  ),
  mozfun.assert.equals(
    'R0',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'other',
      '1',
      '0',
      'none',
      'no',
      'US',
      'canonical-002',
      FALSE
    ).rule_id
  ),
  mozfun.assert.equals(
    'R0',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'other',
      '2-6',
      '0',
      'none',
      'no',
      'US',
      'canonical-002',
      FALSE
    ).rule_id
  ),
  mozfun.assert.equals(
    'R0',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'other',
      '0',
      '1',
      'none',
      'no',
      'US',
      'canonical-002',
      FALSE
    ).rule_id
  ),
  mozfun.assert.equals(
    'R0',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'other',
      '0',
      '0',
      'none',
      'no',
      'CA',
      'canonical-002',
      FALSE
    ).rule_id
  ),
  mozfun.assert.equals(
    'R0',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'other',
      '0',
      '0',
      'none',
      'no',
      'US',
      'canonical',
      FALSE
    ).rule_id
  ),
  mozfun.assert.equals(
    'R0',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'other',
      '0',
      '0',
      'none',
      'no',
      'US',
      NULL,
      FALSE
    ).rule_id
  ),
  mozfun.assert.equals(
    'R0',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'other',
      '0',
      '0',
      'none',
      'no',
      'US',
      'canonical-002',
      TRUE
    ).rule_id
  ),
  -- Established profiles are counted.
  mozfun.assert.equals(
    'unclassified',
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'established',
      '28+',
      'established',
      'none',
      'yes',
      NULL,
      NULL,
      NULL
    ).population_class
  ),
  mozfun.assert.equals(
    2,
    udf.desktop_kpi_population(
      '2026-11-30',
      'Linux',
      'other',
      '0',
      '0',
      'none',
      'yes',
      NULL,
      NULL,
      NULL
    ).definition_version
  );
