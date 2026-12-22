# public_data_report_user_activity

The weekly user activity figures for data.firefox.com's user activity pages: legacy weeks from `telemetry_derived.public_data_report_user_activity_v1` before the boundary, and Glean weeks from `telemetry_derived.public_data_report_user_activity_glean_v1` from it.

## Grain

One row per week and country name, plus a `Worldwide` row per week. `submission_date` is the week's Monday. Each week comes from one table, never both.

## Main fields

- `source`: `'legacy'` or `'glean'`, the table the week comes from
- `mau`: monthly active users, combined Desktop and mobile
- `mau_desktop` and `mau_mobile`: the Desktop and mobile parts of `mau`, for BigQuery readers; the site doesn't publish them
- `top_locales`: Firefox Desktop's top five locales, counted on the week's Sunday in the 1% sample
- `avg_hours_usage_daily`, `intensity`, `new_profile_rate`, `latest_version_ratio`, `top_addons` and `has_addon_ratio`: legacy figures only

## How to read the values

- Figures are unsuppressed: MAU counts all clients, not a sample, and the other figures come from the 1% sample. The user activity export in `firefox-public-data-report-etl` may apply small-count suppression.
- On Glean weeks, five of the six legacy-only figures are `NULL`, and `top_addons` is empty.
- MAU steps at the boundary: Glean weeks count Desktop clients from Glean, and add MozillaOnline to Desktop and mobile, where legacy weeks count Desktop from legacy telemetry and leave MozillaOnline out.
- Top languages count different clients on each side: on legacy weeks, shares of all clients seen in the week, leaving out any client with 24 or more subsession hours that day as an outlier, with a missing locale ranked like any other; on Glean weeks, full locales among weekly active clients with a locale.
- A client with no country appears under each of the four names `static.country_names_v1` gives its `'??'` code, `n/a`, `UNKNOWN`, `None` and `(not set)`, with the same figures on each row, on both legacy and Glean weeks.

## Sources

- `telemetry_derived.public_data_report_user_activity_v1`, for weeks before the boundary
- `telemetry_derived.public_data_report_user_activity_glean_v1`, for weeks from it

## Downstream

The `user_activity_glean` command in `firefox-public-data-report-etl` reads this view and writes `fxhealth.json` and `webusage.json` to `public-data-report/user_activity_v3/`, in the `firefox_public_data_report` DAG.

## Runs

A view, so it has no schedule. The boundary is a date literal in `view.sql`: moving it later rolls back the switch, as far as the legacy table's last week.

## History

Legacy weeks from 2021-02-01, with their published figures, and `mau_desktop` and `mau_mobile` filled for past weeks by a one-time update; Glean weeks from the boundary.
