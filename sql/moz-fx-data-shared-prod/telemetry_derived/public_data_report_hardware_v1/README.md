# public_data_report_hardware_v1

The weekly hardware shares data.firefox.com's hardware page shows, exported as `hwsurvey-weekly.json`.

## Grain

One row per week. `date_from` is the week's Monday and `date_to` the Monday after. Each dimension column is a list of `key` and `value` pairs: a value of the dimension and its share of the week's clients.

## Main fields

- `browser_arch`, `os`, `memory_gb`, `resolution`, `cpu_cores`, `cpu_vendor`, `cpu_speed`: shares by each value in `telemetry_derived.public_data_report_hardware_aggregates_v1`
- `has_flash`: shares by each value in the aggregates table, for weeks before 2027-02-01
- `os_arch`: shares by operating system architecture, inferred from the browser architecture, the OS and `is_wow64`
- `gfx0_vendor_name`: shares by GPU vendor, named from a fixed list of PCI vendor ids in the export; other vendors, and vendors under 1% of clients, are `Other`
- `gfx0_model`: shares by GPU model, looked up with gpu-db for the vendors the export loads; other GPUs, and models under 1% of clients, are `Other`

## How to read the values

- Values under 1% of the week's clients are grouped into `Other`, or for `cpu_speed`, under 1% of clients that report a speed. An OS version under 1% goes into `<name>-Other` first, and then any group still under 1% into `Other`. `has_flash` and `os_arch` are never grouped.
- A `resolution` of `0x0`, no monitor, counts as `Other`.
- `cpu_speed` shares are out of clients that report a speed: `Other` and `0.0` in the aggregates table are left out of it, and every other dimension counts every client.
- For weeks from 2027-02-01, the export writes `has_flash` empty, since clients counted from Glean have no Flash value; clients still on legacy keep theirs in the aggregates table.
- Before 2027-02-01, `os_arch` doesn't reflect `is_wow64`, so 32-bit Firefox on 64-bit Windows counts as an `x86` OS; from the week of 2027-02-01, it does.

## Sources

`telemetry_derived.public_data_report_hardware_aggregates_v1`, through the hardware export, the `hardware_report` command in `firefox-public-data-report-etl`. The schema is defined here, and only the export writes the table.

## Downstream

The export writes the whole table to `hwsurvey-weekly.json` and a dated copy in the `public-data-report/hardware/` path, which `ensemble-transposer` reads for the hardware page.

## Runs

Weekly, every Monday, as the `hardware_report_export` task in the `firefox_public_data_report` DAG in `telemetry-airflow`, after `hardware_report_query`. Each run overwrites only the partition for the week starting `ds`, then exports the whole table.

## History

Weeks from 2021-03-22 were regenerated with the current export; earlier weeks keep the old CPU speed method. From the week of 2027-02-01, some clients in the aggregates table come from Glean, the export writes `has_flash` empty, and `os_arch` reflects `is_wow64`. Weeks before 2027-02-01 stay as published.
