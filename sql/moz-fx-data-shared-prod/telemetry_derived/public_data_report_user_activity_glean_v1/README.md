# public_data_report_user_activity_glean_v1

The weekly Glean user activity figures behind data.firefox.com's user activity pages, which the site will use from the week of 2027-02-01.

## Grain

One row per week and country name, plus a `Worldwide` row per week. `submission_date` is the week's Monday. Every country with Desktop or mobile MAU that week gets a row. A country code with several names in `static.country_names_v1` gets a row for each name, with the same figures.

## Main fields

- `mau`: monthly active users (`mau_desktop` plus `mau_mobile`)
- `mau_desktop`: Firefox Desktop and Firefox Desktop MozillaOnline clients active in the 28 days ending the week's Monday
- `mau_mobile`: Fenix, Fenix MozillaOnline, Firefox iOS, Focus Android and Focus iOS clients active in the 28 days ending the week's Monday
- `dau`: daily active users, averaged over the 28 days ending the week's Monday, the same days as `mau`, for the same seven apps. Each app is averaged over its days with data in any country, so a day without clients in one country counts as 0 there, and a day with no data for an app is left out. The apps' averages are added and rounded to a whole number.
- `top_locales`: Firefox Desktop's top five full locales, such as `en-US`, among weekly active clients with a locale in the 1% sample, counted on the week's Sunday

## How to read the values

- Figures are unsuppressed: MAU and DAU count every client, and top languages come from the 1% sample. The user activity export in `firefox-public-data-report-etl` may apply small-count suppression.
- MAU is read on the week's Monday, DAU averages the 28 days ending it, and top languages are read on its Sunday, as in `public_data_report_user_activity_v1`.
- The query fails for a `submission_date` that isn't a Monday.
- A country with no locale clients that week has an empty `top_locales`.
- A client with no country counts under `'??'`, which counts in `Worldwide` and isn't on the site's country list.
- The six other legacy figures, such as `avg_hours_usage_daily` and `top_addons`, have no column here; `telemetry.public_data_report_user_activity` will add them as `NULL`, or empty for `top_addons`, on Glean weeks.
- Compared with `public_data_report_user_activity_v1`:
  - Desktop MAU and DAU come from Glean and include MozillaOnline, as do Fenix's
  - a missing locale is dropped rather than ranked
  - locale shares are out of clients with a locale
  - top languages count weekly active clients, the same rule as MAU; the legacy table counted every client seen in the week
  - BrowserStack clients are left out of top languages, as in MAU; the legacy table's top languages included them

## Sources

- `glean_telemetry.active_users_aggregates`, for `mau`, `mau_desktop`, `mau_mobile` and `dau`
- `firefox_desktop.baseline_clients_last_seen`, 1% sample, for each client's full locale and country
- `firefox_desktop.baseline_active_users`, 1% sample, for which Desktop clients are weekly active
- `static.country_names_v1`, for country names

## Downstream

`telemetry.public_data_report_user_activity` will read it for weeks from its boundary.

## Runs

Weekly, every Monday at 01:00 UTC, in the `firefox_public_data_report` DAG in `telemetry-airflow`. Each run overwrites only the partition for the week starting `ds`.

## History

To be backfilled from 2026-10-05.
