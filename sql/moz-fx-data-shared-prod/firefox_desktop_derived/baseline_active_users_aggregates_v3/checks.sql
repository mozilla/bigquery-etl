#fail
-- Recent profiles without a row in profile_group_prior_profiles_v1 mean that the group table
-- was late or incomplete for this date. In normal runs this share is 0 (0 of 134.6M recent
-- profiles on 2026-11-30). Without the group fact, R4 cannot match, so multi-profile users
-- would be excluded by R2 or R3 without any other error.
SELECT
  IF(
    SAFE_DIVIDE(
      SUM(IF(profile_group_prior_profiles = 'missing', monthly_users, 0)),
      SUM(IF(profile_group_prior_profiles NOT IN ('established'), monthly_users, 0))
    ) > 0.001,
    ERROR(
      "More than 0.1% of recent profiles have no row in profile_group_prior_profiles_v1. Check that table for this date, then rerun."
    ),
    NULL
  )
FROM
  `{{ project_id }}.{{ dataset_id }}.{{ table_name }}`
WHERE
  submission_date = @submission_date;
