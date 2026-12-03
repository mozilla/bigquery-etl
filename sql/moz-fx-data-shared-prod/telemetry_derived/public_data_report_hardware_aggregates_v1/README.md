# public_data_report_hardware_aggregates_v1

Weekly client counts per hardware configuration, the input to data.firefox.com's hardware page.

## Grain

One row per week and combination of the eleven hardware dimensions, with `client_count`. `date_from` is the week's Monday and `date_to` the Monday after.

## Main fields

- `browser_arch`, `os`, `memory_gb`, `is_wow64`, `resolution`, `cpu_cores`, `cpu_vendor`, `cpu_speed`, `has_flash`: the dimensions
- `gfx0_vendor_id` and `gfx0_device_id`: the primary graphics adapter's PCI ids
- `client_count`: clients with that combination that week

## How to read the values

- Each client counts once a week. Its dimensions come from one ping, with CPU vendor and speed filled from the other source where that ping has none.
- Before 2027-02-01, every client comes from its latest legacy main ping of the week, with CPU speed filled from its latest Glean metrics ping where the main ping has none.
- From the week of 2027-02-01, a client whose chosen Glean metrics ping is Firefox 140 or later comes from that ping instead, and every other client stays on legacy. A Glean client without a legacy id can't be matched to its main pings, so it can also count on the legacy side.
- The chosen ping is the latest with an OS name, or else the latest.
- `os` is the name and version joined by `-`: Linux and Darwin keep the kernel's major version and a literal `.x`, and Windows 10.0 builds 20000 to 29999 keep the first digit and a literal `xxxx`, so `Windows_NT-10.0.2xxxx` includes Windows 11 and Windows Server 2022.
- `cpu_vendor` is `Apple` when the CPU name starts with `Apple `.
- `cpu_speed` is the speed in GHz, to one decimal place, as text.
- Clients counted from Glean fill CPU vendor and speed from their legacy main ping where Glean has none, and have `has_flash` `FALSE`, since Glean has no Flash source.
- Clients counted from Glean take the OS name and version from the ping's `system_os_name` and `system_os_version` metrics, or from its `client_info` where a metric is missing; a `client_info.os_version` of `Unknown` counts as missing.
- Missing values are `Other` for an OS part and for `cpu_speed`, `0` for `memory_gb`, `0x0` for `resolution` when there's no monitor, `FALSE` for `is_wow64`, and `NULL` for `browser_arch`, the GPU ids, `cpu_cores` and `cpu_vendor`. A monitor with no width or height gives a `NULL` `resolution`.

## Sources

- `telemetry_stable.main_v5`, for clients counted from legacy, and the CPU fill for Glean clients
- `firefox_desktop_stable.metrics_v1`, for clients counted from Glean, and the CPU speed fill for legacy clients

## Downstream

The hardware export, the `hardware_report` command in `firefox-public-data-report-etl`, reads it and writes `telemetry_derived.public_data_report_hardware_v1` and `hwsurvey-weekly.json`.

## Runs

Weekly, every Monday at 01:00 UTC, as the `hardware_report_query` task in the `firefox_public_data_report` DAG in `telemetry-airflow`, after the week's main pings and metrics pings are copied. Each run overwrites only the partition for the week starting `ds`.

## History

Before the week of 2027-02-01, every client is counted from legacy main pings; from it, Firefox 140 or later is counted from Glean. Weeks from 2026-09-07 have CPU speed filled from Glean where the main ping has none; earlier weeks use no Glean data. Weeks written before 2027-02-01 stay as published.
