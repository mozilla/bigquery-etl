## Surface ID Country UDF

This function derives `country` from `surface_id` string, particularly when `country` is `null`.

In general, it should be used for content recommendations in the `newtab_content` ping, which is based on country rather than surface.

For tables:

- `moz-fx-data-shared-prod.firefox_desktop_*.newtab_v1`
- `moz-fx-data-shared-prod.firefox_desktop_*.newtab_content_v1`

As of 2025-09-16, the `newtab-content` ping was rolled out to all users, so most content-recommendation data now flows primarily through `newtab_content_v1`; `newtab_content_items_daily_combined_v1` combines data from both the `newtab` and `newtab-content` pings for historical continuity.
