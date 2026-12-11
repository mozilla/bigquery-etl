#fail
{{ min_row_count(1, "submission_date = @submission_date") }}

#fail
SELECT
  IF(
    COUNT(*) > 0,
    ERROR(
      FORMAT(
        'DataHub lineage changed for %d table(s):\n%s',
        COUNT(*),
        STRING_AGG(
          FORMAT(
            '- %s: missing [%s]; upstream_count=%d, min_upstreams=%s',
            table_name,
            ARRAY_TO_STRING(missing_upstreams, ', '),
            upstream_count,
            IFNULL(CAST(min_upstreams AS STRING), 'none')
          ),
          '\n'
          ORDER BY
            table_name
        )
      )
    ),
    NULL
  )
FROM
  `{{ project_id }}.{{ dataset_id }}.{{ table_name }}`
WHERE
  submission_date = @submission_date
  AND (ARRAY_LENGTH(missing_upstreams) > 0 OR upstream_count < IFNULL(min_upstreams, 0));
