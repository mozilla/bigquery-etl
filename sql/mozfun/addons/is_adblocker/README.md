Determine if a given Addon ID is for an adblocker.
Only a fixed list of five add-on IDs is recognized (uBlock Origin, AdBlock Plus,
Adblock, Ghostery and AdBlock Ultimate); other adblockers are not detected.

As an example, this query will give the number of users who
have an adblocker installed.
The table requires a filter on `submission_date`, and its partitions expire
after 775 days.
```
SELECT
    submission_date,
    COUNT(DISTINCT client_id) AS dau,
FROM
    mozdata.telemetry.addons
WHERE
    mozfun.addons.is_adblocker(addon_id)
    AND submission_date >= "2023-01-01"
GROUP BY
    submission_date
```
