# public_data_report_user_activity_v1

The weekly legacy user activity figures for data.firefox.com.

## Grain

One row per week and country name, plus a `Worldwide` row per week. `submission_date` is the week's Monday. A country code with several names in `static.country_names_v1` gets a row for each name, with the same figures.

## Main fields

- `mau`: monthly active users, counting clients active in the 28 days ending the week's Monday, for Firefox Desktop, Fenix, Firefox iOS, Focus Android and Focus iOS
- `mau_desktop`: the Firefox Desktop part of `mau`; 0 if a country has no Desktop clients
- `mau_mobile`: the mobile part of `mau`, equal to `mau` minus `mau_desktop`, covering Fenix, Firefox iOS, Focus Android and Focus iOS
- `avg_hours_usage_daily`, `intensity`, `new_profile_rate` and `latest_version_ratio`: Desktop usage figures from the 1% sample
- `top_addons` and `has_addon_ratio`: Desktop add-on figures from the 1% sample
- `top_locales`: Desktop's top five locales by share of weekly active clients in the 1% sample, counted on the week's Sunday

## How to read the values

- `mau_desktop` plus `mau_mobile` always equals `mau`.

## Sources

- `telemetry.active_users_aggregates`, for `mau`, `mau_desktop` and `mau_mobile`
- `telemetry.clients_last_seen`, 1% sample, for the usage, add-on and locale figures
- `firefox_desktop_stable.metrics_v1`, for add-ons on Firefox 156 and later
- `telemetry.buildhub2`, for the latest release in `latest_version_ratio`
- `static.country_names_v1`, for country names

## Downstream

- `telemetry.public_data_report_user_activity` reads this table for weeks before the view's boundary.
- The `user_activity` command in `firefox-public-data-report-etl` reads this table and writes `fxhealth.json` and `webusage.json` to `public-data-report/user_activity/` and `public-data-report/user_activity_v2/`, in the `firefox_public_data_report` DAG.

## Runs

Weekly, every Monday at 01:00 UTC, in the `firefox_public_data_report` DAG in `telemetry-airflow`. Each run overwrites only the partition for the week starting `ds`.
