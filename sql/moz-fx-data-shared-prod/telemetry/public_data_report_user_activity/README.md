# public_data_report_user_activity

The weekly user activity figures data.firefox.com's new user activity pages will read: legacy weeks from `telemetry_derived.public_data_report_user_activity_v1` before the boundary, and Glean weeks from `telemetry_derived.public_data_report_user_activity_glean_v1` from it. The boundary is set to 2026-10-05 for testing, so the view has Glean weeks the site doesn't publish; it moves to 2027-02-01, the week the site switches.

## Grain

One row per week and country name, plus a `Worldwide` row per week. `submission_date` is the week's Monday. Each week comes from one table, never both.

## Main fields

- `source`: `'legacy'` or `'glean'`, the table the week comes from
- `mau`: monthly active users, combined Desktop and mobile
- `dau`: daily active users, averaged over the same 28 days as `mau`
- `mau_desktop` and `mau_mobile`: the Desktop and mobile parts of `mau`, for BigQuery readers; the site doesn't publish them
- `top_locales`: Firefox Desktop's top five locales, counted on the week's Sunday in the 1% sample
- `avg_hours_usage_daily`, `intensity`, `new_profile_rate`, `latest_version_ratio`, `top_addons` and `has_addon_ratio`: legacy figures only

## How to read the values

- Figures are unsuppressed: MAU and DAU count every client, and the other figures come from the 1% sample. The new user activity export may apply small-count suppression.
- On Glean weeks, five of the six legacy-only figures are `NULL`, and `top_addons` is empty.
- MAU and DAU step at the boundary: Glean weeks count Desktop clients from Glean, and add MozillaOnline to Desktop and mobile, where legacy weeks count Desktop from legacy telemetry and leave MozillaOnline out.
- Top languages count different clients on each side: on legacy weeks, shares of all clients seen in the week, leaving out any client with 24 or more subsession hours that day as an outlier, with a missing locale ranked like any other; on Glean weeks, full locales among weekly active clients with a locale.
- A client with no country is under `'??'` on Glean weeks. On legacy weeks it counts only in `Worldwide`, since the legacy table has no row for a missing country.

## Sources

- `telemetry_derived.public_data_report_user_activity_v1`, for weeks before the boundary
- `telemetry_derived.public_data_report_user_activity_glean_v1`, for weeks from it

## Downstream

The new user activity export in the `firefox_public_data_report` DAG will read it and write the new directory's `fxhealth.json`, with `DAU`, and `webusage.json`.

## Runs

A view, so it has no schedule. The boundary is a date literal in `view.sql`: moving it later rolls back the switch, through the legacy table's last week, 2027-03-29.

## History

Legacy weeks from 2021-02-01, with their published figures, and `dau` filled by a one-time update; Glean weeks from the boundary.
