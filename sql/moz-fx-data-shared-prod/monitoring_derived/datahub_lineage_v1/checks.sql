#fail
{{ min_row_count(1, "submission_date = @submission_date") }}

#fail
SELECT
  IF(
    COUNT(*) > 0,
    ERROR(
      FORMAT(
        'DataHub lineage changed for %d table(s). Missing upstreams or too few upstreams: %t',
        COUNT(*),
        ARRAY_AGG(STRUCT(table_name, missing_upstreams, upstream_count, min_upstreams))
      )
    ),
    NULL
  )
FROM
  `{{ project_id }}.{{ dataset_id }}.{{ table_name }}`
WHERE
  submission_date = @submission_date
  AND (ARRAY_LENGTH(missing_upstreams) > 0 OR upstream_count < IFNULL(min_upstreams, 0));
