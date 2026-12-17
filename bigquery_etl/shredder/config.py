#!/usr/bin/env python3

"""Meta data about tables and ids for self serve deletion."""

import logging
import re
from collections import defaultdict
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from functools import partial
from itertools import chain
from multiprocessing.pool import ThreadPool
from typing import List, Optional

from google.cloud import bigquery
from google.cloud.exceptions import NotFound

from bigquery_etl.cli.utils import get_glean_app_id_to_app_name_mapping

from ..util.bigquery_id import qualified_table_id

MOZDATA = "mozdata"
SHARED_PROD = "moz-fx-data-shared-prod"
GLEAN_SCHEMA_ID_PREFIX = "glean_ping_"
GLEAN_MIN_SCHEMA_ID_PREFIX = "glean-min_ping_"


@dataclass(frozen=True)
class DeleteSource:
    """Data class for deletion request source."""

    table: str
    field: str
    project: str = SHARED_PROD
    conditions: tuple[str, ...] = ()

    def __post_init__(self):
        """Validate the table string."""
        if len(self.table.split(".")) != 2:
            raise ValueError(
                "DeleteSource table must be in the 'dataset.table' format."
            )

    @property
    def table_id(self):
        """Table Id."""
        return self.table.split(".", 1)[-1]

    @property
    def dataset_id(self):
        """Dataset Id."""
        return self.table.split(".", 1)[0]


@dataclass(frozen=True)
class DeleteTarget:
    """Data class for deletion request target.

    Rows will be removed using either one DELETE statement for the whole table,
    or one DELETE statement per partition if the table is larger than some
    configurable threshold.
    """

    table: str
    field: str | tuple[str, ...]
    project: str = SHARED_PROD

    def __post_init__(self):
        """Validate the table string."""
        if len(self.table.split(".")) != 2:
            raise ValueError(
                "DeleteTarget table must be in the 'dataset.table' format."
            )

    @property
    def table_id(self):
        """Table Id."""
        return self.table.partition(".")[2]

    @property
    def dataset_id(self):
        """Dataset Id."""
        return self.table.partition(".")[0]

    @property
    def fields(self) -> tuple[str, ...]:
        """Fields."""
        if isinstance(self.field, tuple):
            return self.field
        return (self.field,)


DeleteIndex = dict[DeleteTarget, DeleteSource | tuple[DeleteSource, ...]]

CLIENT_ID = "client_id"
GLEAN_CLIENT_ID = "client_info.client_id"
GLEAN_USAGE_PROFILE_ID = "metrics.uuid.usage_profile_id"
USAGE_PROFILE_ID = "usage_profile_id"
IMPRESSION_ID = "impression_id"
USER_ID = "user_id"
POCKET_ID = "pocket_id"
SHIELD_ID = "shield_id"
PIONEER_ID = "pioneer_id"
RALLY_ID = "metrics.uuid.rally_id"
RALLY_ID_TOP_LEVEL = "rally_id"
ID = "id"
FXA_USER_ID = "jsonPayload.fields.user_id"
# these must be in the same order as SYNC_SOURCES
SYNC_IDS = ("SUBSTR(payload.device_id, 0, 32)", "payload.uid")
CONTEXT_ID = "context_id"
QUICK_SUGGEST_CONTEXT_ID = "metrics.uuid.quick_suggest_context_id"
SEARCH_WITH_CONTEXT_ID = "metrics.uuid.search_with_context_id"
USER_CHARACTERISTICS_ID = "metrics.uuid.characteristics_client_identifier"
MOZ_ACCOUNT_ID = "metrics.string.client_association_uid"
MOZ_ACCOUNT_ID_IOS = "metrics.string.user_client_association_uid"
NIMBUS_USER_ID = "metrics.string.nimbus_nimbus_user_id"

DESKTOP_SRC = DeleteSource(
    table="telemetry_stable.deletion_request_v4", field=CLIENT_ID
)
DESKTOP_GLEAN_SRC = DeleteSource(
    table="firefox_desktop_stable.deletion_request_v1", field=GLEAN_CLIENT_ID
)
IMPRESSION_SRC = DeleteSource(
    table="telemetry_stable.deletion_request_v4",
    field="payload.scalars.parent.deletion_request_impression_id",
)

CONTEXT_ID_DELETION_SRC = DeleteSource(
    table="firefox_desktop_stable.context_id_deletion_request_v1",
    field="metrics.uuid.contextual_services_context_id",
)

# Legacy context_id deletion sources
CONTEXTUAL_SERVICES_SRC = DeleteSource(
    table="telemetry_stable.deletion_request_v4",
    field="payload.scalars.parent.deletion_request_context_id",
)
QUICK_SUGGEST_SRC = DeleteSource(
    table="firefox_desktop_stable.quick_suggest_deletion_request_v1",
    field=QUICK_SUGGEST_CONTEXT_ID,
)

FXA_HMAC_SRC = DeleteSource(
    table="firefox_accounts.fxa_delete_events", field="hmac_user_id"
)
FXA_SRC = DeleteSource(table="firefox_accounts.fxa_delete_events", field=USER_ID)
FXA_UNHASHED_SRC = DeleteSource(
    table="firefox_accounts.fxa_delete_events", field="user_id_unhashed"
)
FXA_FRONTEND_GLEAN_SRC = DeleteSource(
    table="accounts_frontend_stable.deletion_request_v1", field=GLEAN_CLIENT_ID
)
SUBPLAT_CIRRUS_SRC = DeleteSource(
    table="subscription_platform_backend_cirrus.delete_events", field="nimbus_user_id"
)
EXPERIMENTER_BACKEND_SRC = DeleteSource(
    table="experimenter_backend_stable.data_collection_opt_out_v1",
    field=NIMBUS_USER_ID,
)
# these must be in the same order as SYNC_IDS
SYNC_SOURCES = (
    DeleteSource(
        table="telemetry_stable.deletion_request_v4",
        field="payload.scalars.parent.deletion_request_sync_device_id",
    ),
    DeleteSource(
        table="firefox_accounts.fxa_delete_events",
        field="SUBSTR(hmac_user_id, 0, 32)",
    ),
)
LEGACY_MOBILE_SOURCES = tuple(
    DeleteSource(
        table=f"{product}_stable.deletion_request_v1",
        field="metrics.uuid.legacy_ids_client_id",
    )
    for product in (
        # These apps send their pre-Glean core ping id in Glean deletion requests
        "org_mozilla_ios_fennec",
        "org_mozilla_ios_firefox",
        "org_mozilla_ios_firefoxbeta",
        "org_mozilla_tv_firefox",
        "org_mozilla_focus",
        "org_mozilla_focus_beta",
        "org_mozilla_focus_nightly",
        "org_mozilla_klar",
        "org_mozilla_ios_focus",
        "org_mozilla_ios_klar",
    )
)
# Focus Android channels that send legacy_ids.client_id in their deletion
# requests and some Glean pings, e.g. activation
FOCUS_LEGACY_CHANNELS = (
    "org_mozilla_focus",
    "org_mozilla_focus_beta",
    "org_mozilla_focus_nightly",
    "org_mozilla_klar",
)
FOCUS_ADDITIONAL_DELETIONS = tuple(
    DeleteSource(
        table=f"{product}_derived.additional_deletion_requests_v1",
        field="client_id",
    )
    for product in (
        "org_mozilla_focus",
        "org_mozilla_focus_beta",
        "org_mozilla_focus_nightly",
    )
)
USER_CHARACTERISTICS_SRC = DeleteSource(
    table="firefox_desktop_stable.deletion_request_v1",
    field=USER_CHARACTERISTICS_ID,
)

SOURCES = (
    [
        DESKTOP_SRC,
        IMPRESSION_SRC,
        CONTEXTUAL_SERVICES_SRC,
        FXA_HMAC_SRC,
        FXA_SRC,
    ]
    + list(SYNC_SOURCES)
    + list(LEGACY_MOBILE_SOURCES)
)

LEGACY_MOBILE_IDS = tuple(CLIENT_ID for _ in LEGACY_MOBILE_SOURCES)


client_id_target = partial(DeleteTarget, field=CLIENT_ID)
usage_profile_id_target = partial(DeleteTarget, field=USAGE_PROFILE_ID)
glean_target = partial(DeleteTarget, field=GLEAN_CLIENT_ID)
impression_id_target = partial(DeleteTarget, field=IMPRESSION_ID)
fxa_user_id_target = partial(DeleteTarget, field=FXA_USER_ID)
user_id_target = partial(DeleteTarget, field=USER_ID)
context_id_target = partial(DeleteTarget, field=(CONTEXT_ID, CONTEXT_ID))

# App -> account_id_field mappings for mobile client association pings
CLIENT_ASSOCIATION_MOBILE_APPS = {
    **{
        app: MOZ_ACCOUNT_ID
        for app in [
            "org_mozilla_fenix",
            "org_mozilla_fenix_nightly",
            "org_mozilla_fennec_aurora",
            "org_mozilla_firefox_beta",
            "org_mozilla_firefox",
        ]
    },
    **{
        app: MOZ_ACCOUNT_ID_IOS
        for app in [
            "org_mozilla_ios_fennec",
            "org_mozilla_ios_firefoxbeta",
            "org_mozilla_ios_firefox",
        ]
    },
}

# telemetry.core client IDs (legacy core pings, e.g. Firefox iOS before 28) are deleted
# through the apps' deletion requests' legacy_ids_client_id (LEGACY_MOBILE_SOURCES).
MOBILE_SEARCH_SRCS = (
    DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID),
    DeleteSource(table="firefox_ios.deletion_request", field=GLEAN_CLIENT_ID),
    DeleteSource(table="focus_android.deletion_request", field=GLEAN_CLIENT_ID),
    DeleteSource(table="focus_ios.deletion_request", field=GLEAN_CLIENT_ID),
    DeleteSource(table="klar_android.deletion_request", field=GLEAN_CLIENT_ID),
    DeleteSource(table="klar_ios.deletion_request", field=GLEAN_CLIENT_ID),
    *FOCUS_ADDITIONAL_DELETIONS,
    *LEGACY_MOBILE_SOURCES,
)

DELETE_TARGETS: DeleteIndex = {
    # Other
    client_id_target(table="search_derived.acer_cohort_v1"): DESKTOP_SRC,
    # These hold Glean client IDs from the mobile apps and legacy core-ping client IDs.
    DeleteTarget(
        table="search_derived.mobile_search_clients_daily_v1",
        field=(CLIENT_ID,) * len(MOBILE_SEARCH_SRCS),
    ): MOBILE_SEARCH_SRCS,
    DeleteTarget(
        table="search_derived.mobile_search_clients_daily_v2",
        field=(CLIENT_ID,) * len(MOBILE_SEARCH_SRCS),
    ): MOBILE_SEARCH_SRCS,
    client_id_target(table="search_derived.search_clients_daily_v8"): DESKTOP_SRC,
    # client_id is the Glean id here, so this pairs with the Glean deletion stream while
    # v8 above pairs with the legacy one. The row also carries
    # legacy_telemetry_client_id, but it needs no second target: deleting on client_id
    # removes the whole row, and client_id is a grain key that is never null.
    client_id_target(
        table="search_derived.search_clients_daily_glean_v1"
    ): DESKTOP_GLEAN_SRC,
    # Keyed on the Glean id, like search_clients_daily_glean_v1 above.
    client_id_target(
        table="search_derived.desktop_client_day_dims_v1"
    ): DESKTOP_GLEAN_SRC,
    client_id_target(table="search_derived.urlbar_clients_daily_v1"): DESKTOP_GLEAN_SRC,
    # The Glean id is named glean_client_id
    # Rows also carry legacy_telemetry_client_id
    # Deletions should happen regardless of the telemetry system the request is received through
    DeleteTarget(
        table="firefox_desktop_derived.urlbar_events_v2",
        field=("glean_client_id", "legacy_telemetry_client_id"),
    ): (DESKTOP_GLEAN_SRC, DESKTOP_SRC),
    DeleteTarget(
        table="search_derived.search_kpi_clients_daily_v1",
        field=(CLIENT_ID, CLIENT_ID, CLIENT_ID),
    ): (
        DESKTOP_GLEAN_SRC,
        DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="firefox_ios.deletion_request", field=GLEAN_CLIENT_ID),
    ),
    client_id_target(
        table="telemetry_derived.desktop_engagement_clients_v1"
    ): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.cfs_ga4_attr_v1"): DESKTOP_SRC,
    client_id_target(table="search_derived.search_clients_last_seen_v1"): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.clients_daily_v6"): DESKTOP_SRC,
    client_id_target(
        table="google_ads_derived.conversion_event_categorization_v2"
    ): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.clients_daily_joined_v1"): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.clients_last_seen_v1"): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.clients_last_seen_v2"): DESKTOP_SRC,
    client_id_target(
        table="telemetry_derived.clients_last_seen_joined_v1"
    ): DESKTOP_SRC,
    # core_clients tables are built from legacy mobile core pings only
    DeleteTarget(
        table="telemetry_derived.core_clients_daily_v1",
        field=LEGACY_MOBILE_IDS,
    ): LEGACY_MOBILE_SOURCES,
    DeleteTarget(
        table="telemetry_derived.core_clients_first_seen_v1",
        field=LEGACY_MOBILE_IDS,
    ): LEGACY_MOBILE_SOURCES,
    DeleteTarget(
        table="telemetry_derived.core_clients_last_seen_v1",
        field=LEGACY_MOBILE_IDS,
    ): LEGACY_MOBILE_SOURCES,
    client_id_target(table="telemetry_derived.event_events_v1"): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.main_events_v1"): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.main_1pct_v1"): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.main_remainder_1pct_v1"): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.main_use_counter_1pct_v1"): DESKTOP_SRC,
    client_id_target(
        table="telemetry_derived.desktop_retention_clients_v1"
    ): DESKTOP_SRC,
    client_id_target(
        table="telemetry_derived.desktop_retention_clients_v2"
    ): DESKTOP_SRC,
    # Legacy first-seen tables, added in DENG-11876.
    client_id_target(table="telemetry_derived.clients_first_seen_v1"): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.clients_first_seen_v2"): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.clients_first_seen_v3"): DESKTOP_SRC,
    client_id_target(
        table="telemetry_derived.clients_first_seen_28_days_later_v1"
    ): DESKTOP_SRC,
    client_id_target(
        table="telemetry_derived.clients_first_seen_28_days_later_v3"
    ): DESKTOP_SRC,
    client_id_target(
        table="firefox_desktop_derived.desktop_retention_clients_v1"
    ): DESKTOP_GLEAN_SRC,
    client_id_target(
        table="google_ads_derived.glean_conversion_event_categorization_v1"
    ): DESKTOP_GLEAN_SRC,
    client_id_target(
        table="google_ads_derived.fenix_conversion_event_categorization_v1"
    ): DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID),
    client_id_target(
        table="firefox_desktop_derived.desktop_engagement_clients_v1"
    ): DESKTOP_GLEAN_SRC,
    client_id_target(
        table="ltv_derived.firefox_desktop_new_profile_ltv_v1"
    ): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.block_autoplay_v1"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.crash_v4"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.downgrade_v4"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.event_v4"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.first_shutdown_v4"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.first_shutdown_v5"): DESKTOP_SRC,
    client_id_target(
        table="telemetry_stable.first_shutdown_use_counter_v4"
    ): DESKTOP_SRC,
    DeleteTarget(
        table="telemetry_stable.focus_event_v1",
        field=LEGACY_MOBILE_IDS,
    ): LEGACY_MOBILE_SOURCES,
    client_id_target(table="telemetry_stable.frecency_update_v4"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.health_v4"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.heartbeat_v4"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.main_v5"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.main_use_counter_v4"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.new_profile_v4"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.shield_icq_v1_v4"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.shield_study_addon_v3"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.shield_study_error_v3"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.shield_study_v3"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.testpilot_v4"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.third_party_modules_v4"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.untrusted_modules_v4"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.update_v4"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.voice_v4"): DESKTOP_SRC,
    DeleteTarget(
        table="telemetry_derived.cohort_weekly_active_clients_staging_v1",
        field=(CLIENT_ID,) * 10,
    ): (
        DESKTOP_SRC,
        DeleteSource(table="focus_android.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="firefox_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="klar_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="focus_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="klar_android.deletion_request", field=GLEAN_CLIENT_ID),
        *FOCUS_ADDITIONAL_DELETIONS,
    ),
    DeleteTarget(
        table="glean_telemetry_derived.cohort_weekly_active_clients_staging_v1",
        field=(CLIENT_ID,) * 10,
    ): (
        DESKTOP_GLEAN_SRC,
        DeleteSource(table="focus_android.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="firefox_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="klar_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="focus_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="klar_android.deletion_request", field=GLEAN_CLIENT_ID),
        *FOCUS_ADDITIONAL_DELETIONS,
    ),
    # Firefox Desktop Glean clients only, so only the Desktop Glean stream applies.
    client_id_target(
        table="glean_telemetry_derived.new_profile_churn_clients_v2"
    ): DESKTOP_GLEAN_SRC,
    client_id_target(
        table="glean_telemetry_derived.recent_new_profile_churn_clients_v2"
    ): DESKTOP_GLEAN_SRC,
    client_id_target(
        table="glean_telemetry_derived.new_profile_churn_clients_v1"
    ): DESKTOP_GLEAN_SRC,
    client_id_target(
        table="glean_telemetry_derived.recent_new_profile_churn_clients_v1"
    ): DESKTOP_GLEAN_SRC,
    DeleteTarget(
        table="telemetry_derived.cohort_weekly_cfs_staging_v1",
        field=(CLIENT_ID,) * (10 + len(LEGACY_MOBILE_SOURCES)),
    ): (
        DESKTOP_SRC,
        DeleteSource(table="focus_android.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="firefox_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="klar_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="focus_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="klar_android.deletion_request", field=GLEAN_CLIENT_ID),
        *FOCUS_ADDITIONAL_DELETIONS,
        *LEGACY_MOBILE_SOURCES,
    ),
    DeleteTarget(
        table="telemetry_derived.mobile_engagement_clients_v1",
        field=(CLIENT_ID, CLIENT_ID),
    ): (
        DeleteSource(table="firefox_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID),
    ),
    DeleteTarget(
        table="remote_settings_derived.clients_uptake_events_v1",
        field=(CLIENT_ID, CLIENT_ID, CLIENT_ID),
    ): (
        DESKTOP_GLEAN_SRC,
        DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="firefox_ios.deletion_request", field=GLEAN_CLIENT_ID),
    ),
    DeleteTarget(
        table="ltv_derived.fenix_new_profile_ltv_v1",
        field=(CLIENT_ID),
    ): (DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID)),
    DeleteTarget(
        table="ltv_derived.firefox_ios_new_profile_ltv_v1",
        field=(CLIENT_ID),
    ): (DeleteSource(table="firefox_ios.deletion_request", field=GLEAN_CLIENT_ID)),
    # addons_derived: per-client add-on inventories with 775-day retention.
    # client_id is the Glean id; rows also carry legacy_telemetry_client_id, so
    # delete on either id regardless of which telemetry system sent the request.
    DeleteTarget(
        table="addons_derived.firefox_desktop_addons_by_client_v1",
        field=(CLIENT_ID, "legacy_telemetry_client_id"),
    ): (DESKTOP_GLEAN_SRC, DESKTOP_SRC),
    # client_id is the legacy telemetry id (built from telemetry.main)
    client_id_target(
        table="addons_derived.firefox_desktop_addons_by_client_legacy_source_v1"
    ): DESKTOP_SRC,
    # client_id is the Glean id from the Fenix metrics pings (all channels)
    DeleteTarget(
        table="addons_derived.fenix_addons_by_client_v1",
        field=(CLIENT_ID),
    ): (DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID)),
    DeleteTarget(
        table="telemetry_derived.fx_accounts_active_daily_clients_v1",
        field=(CLIENT_ID),
    ): (DESKTOP_GLEAN_SRC),
    DeleteTarget(
        table="telemetry_derived.fx_accounts_linked_clients_staging_v1",
        field=(CLIENT_ID, "linked_client_id"),
    ): (DESKTOP_GLEAN_SRC, DESKTOP_GLEAN_SRC),
    DeleteTarget(
        table="telemetry_derived.fx_accounts_linked_clients_v1",
        field=(CLIENT_ID, "linked_client_id"),
    ): (DESKTOP_GLEAN_SRC, DESKTOP_GLEAN_SRC),
    DeleteTarget(
        table="telemetry_derived.fx_accounts_linked_clients_ordered_v1",
        field=(CLIENT_ID, "linked_client_id"),
    ): (DESKTOP_GLEAN_SRC, DESKTOP_GLEAN_SRC),
    DeleteTarget(
        table="fx_quant_user_research_analysis.viewpoint_desktop_telem_current",
        field=CLIENT_ID,
        project=MOZDATA,
    ): DESKTOP_SRC,
    DeleteTarget(
        table="fx_quant_user_research_analysis.viewpoint_desktop_telem_old",
        field=CLIENT_ID,
        project=MOZDATA,
    ): DESKTOP_SRC,
    DeleteTarget(
        table="fx_quant_user_research_analysis.viewpoint_desktop_telem_temp",
        field=CLIENT_ID,
        project=MOZDATA,
    ): DESKTOP_SRC,
    DeleteTarget(
        table="fx_quant_user_research_analysis.viewpoint_mobile_telem_current",
        field=(CLIENT_ID, CLIENT_ID),
        project=MOZDATA,
    ): (
        DeleteSource(table="firefox_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID),
    ),
    DeleteTarget(
        table="fx_quant_user_research_analysis.viewpoint_mobile_telem_old",
        field=(CLIENT_ID, CLIENT_ID),
        project=MOZDATA,
    ): (
        DeleteSource(table="firefox_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID),
    ),
    DeleteTarget(
        table="fx_quant_user_research_analysis.viewpoint_mobile_telem_temp",
        field=(CLIENT_ID, CLIENT_ID),
        project=MOZDATA,
    ): (
        DeleteSource(table="firefox_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID),
    ),
    DeleteTarget(
        table="telemetry_derived.rolling_cohorts_v2",
        field=(CLIENT_ID,) * (10 + len(LEGACY_MOBILE_SOURCES)),
    ): (
        DESKTOP_SRC,
        DeleteSource(table="focus_android.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="firefox_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="klar_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="focus_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="klar_android.deletion_request", field=GLEAN_CLIENT_ID),
        *FOCUS_ADDITIONAL_DELETIONS,
        *LEGACY_MOBILE_SOURCES,
    ),
    DeleteTarget(
        table="glean_telemetry_derived.rolling_cohorts_v1",
        field=(CLIENT_ID,) * 10,
    ): (
        DESKTOP_GLEAN_SRC,
        DeleteSource(table="focus_android.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="firefox_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="klar_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="focus_ios.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="klar_android.deletion_request", field=GLEAN_CLIENT_ID),
        *FOCUS_ADDITIONAL_DELETIONS,
    ),
    DeleteTarget(
        table="telemetry_derived.firefox_crashes_v1",
        field=(GLEAN_CLIENT_ID,) * 8,
    ): (
        DESKTOP_GLEAN_SRC,
        DeleteSource(
            table="firefox_crashreporter_stable.deletion_request_v1",
            field=GLEAN_CLIENT_ID,
        ),
        DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="focus_android.deletion_request", field=GLEAN_CLIENT_ID),
        DeleteSource(table="klar_android.deletion_request", field=GLEAN_CLIENT_ID),
        *FOCUS_ADDITIONAL_DELETIONS,
    ),
    client_id_target(table="telemetry_derived.crashes_daily_v1"): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.addon_aggregates_v2"): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.addons_v2"): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.clients_daily_event_v1"): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.clients_last_seen_event_v1"): DESKTOP_SRC,
    # glean_client_ids can't be targeted because it's an array, but the row is
    # removed when the legacy client_id is deleted
    client_id_target(
        table="telemetry_derived.desktop_automated_clients_v1"
    ): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.events_1pct_v1"): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.feature_usage_v2"): DESKTOP_SRC,
    # one-off load from the v2 query, never rebuilt
    client_id_target(
        table="telemetry_derived.firefox_desktop_unified_attribution_clients_historical_v2"
    ): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.main_nightly_v1"): DESKTOP_SRC,
    client_id_target(table="telemetry_derived.suggest_clients_daily_v1"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.dnssec_study_v1_v4"): DESKTOP_SRC,
    client_id_target(table="telemetry_stable.uninstall_v4"): DESKTOP_SRC,
    # These have the Glean client_id and legacy_telemetry_client_id
    DeleteTarget(
        table="telemetry_derived.newtab_clients_daily_v1",
        field=(CLIENT_ID, "legacy_telemetry_client_id"),
    ): (DESKTOP_GLEAN_SRC, DESKTOP_SRC),
    DeleteTarget(
        table="telemetry_derived.newtab_interactions_v1",
        field=(CLIENT_ID, "legacy_telemetry_client_id"),
    ): (DESKTOP_GLEAN_SRC, DESKTOP_SRC),
    DeleteTarget(
        table="telemetry_derived.newtab_visits_v1",
        field=(CLIENT_ID, "legacy_telemetry_client_id"),
    ): (DESKTOP_GLEAN_SRC, DESKTOP_SRC),
    # Glean desktop client_id only
    client_id_target(
        table="ads_derived.firefox_desktop_visits_revenue_v1"
    ): DESKTOP_GLEAN_SRC,
    client_id_target(
        table="relay_derived.relay_mask_firefox_retention_v1"
    ): DESKTOP_GLEAN_SRC,
    # Fenix client_id only
    client_id_target(
        table="device_manufacturer_partnerships_derived.fenix_distribution_deal_clients_v2"
    ): DeleteSource(table="fenix.deletion_request", field=GLEAN_CLIENT_ID),
    # Rows from the ads backend put ad_client_context_id in client_id, and there is
    # no Android deletion stream for that id yet, so only the Fenix rows are covered
    client_id_target(table="ads_derived.android_pocket_spocs_v1"): DeleteSource(
        table="fenix.deletion_request", field=GLEAN_CLIENT_ID
    ),
    # activity stream
    DeleteTarget(
        table="messaging_system_stable.cfr_v1", field=(CLIENT_ID, IMPRESSION_ID)
    ): (DESKTOP_SRC, IMPRESSION_SRC),
    DeleteTarget(
        table="messaging_system_derived.cfr_users_daily_v1",
        field=(CLIENT_ID, IMPRESSION_ID),
    ): (DESKTOP_SRC, IMPRESSION_SRC),
    DeleteTarget(
        table="messaging_system_derived.cfr_users_last_seen_v1",
        field=(CLIENT_ID, IMPRESSION_ID),
    ): (DESKTOP_SRC, IMPRESSION_SRC),
    client_id_target(table="activity_stream_stable.events_v1"): DESKTOP_SRC,
    DeleteTarget(
        table="messaging_system_stable.moments_v1", field=(CLIENT_ID, IMPRESSION_ID)
    ): (DESKTOP_SRC, IMPRESSION_SRC),
    client_id_target(table="messaging_system_stable.infobar_v1"): DESKTOP_SRC,
    client_id_target(table="messaging_system_stable.spotlight_v1"): DESKTOP_SRC,
    # Glean messaging_system pings have include_client_id=false and use the legacy
    # client id. The impression id in this ping has no braces, unlike the one in the
    # legacy and Glean deletion requests. Most Glean deletion requests have no
    # matching legacy deletion request, so the Glean impression id is also needed.
    **{
        DeleteTarget(
            table=f"{app}_stable.messaging_system_v1",
            field=(
                "metrics.uuid.messaging_system_client_id",
                "CONCAT('{', metrics.uuid.messaging_system_impression_id, '}')",
                "CONCAT('{', metrics.uuid.messaging_system_impression_id, '}')",
            ),
        ): (
            DESKTOP_SRC,
            IMPRESSION_SRC,
            DeleteSource(
                table=f"{app}_stable.deletion_request_v1",
                field="metrics.string.deletion_request_impression_id",
            ),
        )
        for app in ("firefox_desktop", "firefox_enterprise_desktop")
    },
    client_id_target(table="messaging_system_stable.onboarding_v1"): DESKTOP_SRC,
    client_id_target(table="messaging_system_stable.snippets_v1"): DESKTOP_SRC,
    client_id_target(table="activity_stream_stable.sessions_v1"): DESKTOP_SRC,
    client_id_target(
        table="messaging_system_derived.onboarding_users_daily_v1"
    ): DESKTOP_SRC,
    client_id_target(
        table="messaging_system_derived.onboarding_users_last_seen_v1"
    ): DESKTOP_SRC,
    client_id_target(
        table="messaging_system_derived.snippets_users_daily_v1"
    ): DESKTOP_SRC,
    client_id_target(
        table="messaging_system_derived.snippets_users_last_seen_v1"
    ): DESKTOP_SRC,
    impression_id_target(
        table="activity_stream_stable.impression_stats_v1"
    ): IMPRESSION_SRC,
    impression_id_target(table="activity_stream_stable.spoc_fills_v1"): IMPRESSION_SRC,
    impression_id_target(
        table="messaging_system_stable.undesired_events_v1"
    ): IMPRESSION_SRC,
    impression_id_target(
        table="messaging_system_stable.personalization_experiment_v1"
    ): IMPRESSION_SRC,
    # sync
    DeleteTarget(table="telemetry_stable.sync_v4", field=SYNC_IDS): SYNC_SOURCES,
    DeleteTarget(table="telemetry_stable.sync_v5", field=SYNC_IDS): SYNC_SOURCES,
    # Glean sync pings have include_client_id=false. The hashed device id is 64
    # characters, and sync deletion requests use the first 32.
    **{
        DeleteTarget(
            table=f"{app}_stable.sync_v1",
            field=(
                "SUBSTR(metrics.string.syncs_hashed_device_id, 0, 32)",
                "SUBSTR(metrics.string.syncs_hashed_device_id, 0, 32)",
                "metrics.string.syncs_hashed_fxa_uid",
            ),
        ): (
            DeleteSource(
                table=f"{app}_stable.deletion_request_v1",
                field="metrics.string.deletion_request_sync_device_id",
            ),
            *SYNC_SOURCES,
        )
        for app in ("firefox_desktop", "firefox_enterprise_desktop")
    },
    DeleteTarget(
        table="syncstorage_stable.events_v1",
        field="metrics.string.syncstorage_hashed_fxa_uid",
    ): SYNC_SOURCES[1],
    DeleteTarget(
        table="syncstorage_derived.events_stream_v1",
        field="JSON_VALUE(metrics, '$.string.syncstorage_hashed_fxa_uid')",
    ): SYNC_SOURCES[1],
    # fxa
    # uid is the raw FxA uid, sometimes uppercase
    **{
        DeleteTarget(
            table=f"firefox_accounts_derived.docker_fxa_admin_server_sanitized_{version}",
            field="TO_HEX(SHA256(LOWER(jsonPayload.fields.uid)))",
        ): FXA_SRC
        for version in ("v1", "v2")
    },
    DeleteTarget(table="mozilla_vpn_derived.add_device_events_v1", field="fxa_uid"): (
        FXA_SRC
    ),
    user_id_target(
        table="firefox_accounts_derived.fxa_amplitude_export_v1"
    ): FXA_HMAC_SRC,
    user_id_target(
        table="firefox_accounts_derived.fxa_amplitude_user_ids_v1"
    ): FXA_HMAC_SRC,
    fxa_user_id_target(
        table="firefox_accounts_derived.fxa_auth_bounce_events_v1"
    ): FXA_SRC,
    fxa_user_id_target(table="firefox_accounts_derived.fxa_auth_events_v1"): FXA_SRC,
    fxa_user_id_target(table="firefox_accounts_derived.fxa_content_events_v1"): FXA_SRC,
    fxa_user_id_target(
        table="firefox_accounts_derived.fxa_gcp_stderr_events_v1"
    ): FXA_SRC,
    fxa_user_id_target(
        table="firefox_accounts_derived.fxa_gcp_stdout_events_v1"
    ): FXA_SRC,
    user_id_target(
        table="firefox_accounts_derived.fxa_log_device_command_events_v1"
    ): FXA_HMAC_SRC,
    user_id_target(
        table="firefox_accounts_derived.fxa_log_device_command_events_v2"
    ): FXA_HMAC_SRC,
    fxa_user_id_target(table="firefox_accounts_derived.fxa_oauth_events_v1"): FXA_SRC,
    fxa_user_id_target(table="firefox_accounts_derived.fxa_stdout_events_v1"): FXA_SRC,
    user_id_target(table="firefox_accounts_derived.fxa_users_daily_v1"): FXA_SRC,
    user_id_target(table="firefox_accounts_derived.fxa_users_daily_v2"): FXA_SRC,
    user_id_target(table="firefox_accounts_derived.fxa_users_first_seen_v1"): FXA_SRC,
    user_id_target(table="firefox_accounts_derived.fxa_users_first_seen_v2"): FXA_SRC,
    user_id_target(table="firefox_accounts_derived.fxa_users_last_seen_v1"): FXA_SRC,
    user_id_target(table="firefox_accounts_derived.fxa_users_last_seen_v2"): FXA_SRC,
    user_id_target(
        table="firefox_accounts_derived.fxa_users_services_daily_v1"
    ): FXA_SRC,
    user_id_target(
        table="firefox_accounts_derived.fxa_users_services_daily_v2"
    ): FXA_SRC,
    user_id_target(
        table="firefox_accounts_derived.fxa_users_services_first_seen_v1"
    ): FXA_SRC,
    user_id_target(
        table="firefox_accounts_derived.fxa_users_services_first_seen_v2"
    ): FXA_SRC,
    user_id_target(
        table="firefox_accounts_derived.fxa_users_services_last_seen_v1"
    ): FXA_SRC,
    user_id_target(
        table="firefox_accounts_derived.fxa_users_services_last_seen_v2"
    ): FXA_SRC,
    user_id_target(
        table="firefox_accounts_derived.fxa_users_services_devices_daily_v1"
    ): FXA_SRC,
    user_id_target(
        table="firefox_accounts_derived.fxa_users_services_devices_first_seen_v1"
    ): FXA_SRC,
    user_id_target(
        table="firefox_accounts_derived.fxa_users_services_devices_last_seen_v1"
    ): FXA_SRC,
    context_id_target(table="contextual_services_stable.topsites_click_v1"): (
        CONTEXT_ID_DELETION_SRC,
        CONTEXTUAL_SERVICES_SRC,
    ),
    context_id_target(table="contextual_services_stable.topsites_impression_v1"): (
        CONTEXT_ID_DELETION_SRC,
        CONTEXTUAL_SERVICES_SRC,
    ),
    context_id_target(table="contextual_services_stable.quicksuggest_click_v1"): (
        CONTEXT_ID_DELETION_SRC,
        CONTEXTUAL_SERVICES_SRC,
    ),
    context_id_target(table="contextual_services_stable.quicksuggest_impression_v1"): (
        CONTEXT_ID_DELETION_SRC,
        CONTEXTUAL_SERVICES_SRC,
    ),
    DeleteTarget(
        table="firefox_desktop_stable.quick_suggest_v1",
        field=(QUICK_SUGGEST_CONTEXT_ID, QUICK_SUGGEST_CONTEXT_ID),
    ): (CONTEXT_ID_DELETION_SRC, QUICK_SUGGEST_SRC),
    DeleteTarget(
        table="firefox_desktop_stable.search_with_v1",
        field=(SEARCH_WITH_CONTEXT_ID, SEARCH_WITH_CONTEXT_ID, SEARCH_WITH_CONTEXT_ID),
    ): (CONTEXT_ID_DELETION_SRC, QUICK_SUGGEST_SRC, DESKTOP_GLEAN_SRC),
    # client association ping - desktop
    DeleteTarget(
        table="firefox_desktop_stable.fx_accounts_v1",
        field=(MOZ_ACCOUNT_ID, GLEAN_CLIENT_ID),
    ): (FXA_UNHASHED_SRC, DESKTOP_GLEAN_SRC),
    # fx-accounts-client-info ping has no client_id, only the account uid
    DeleteTarget(
        table="firefox_desktop_stable.fx_accounts_client_info_v1",
        field=MOZ_ACCOUNT_ID,
    ): FXA_UNHASHED_SRC,
    # Braze tables built from fx_accounts_client_info_v1, ALIAS_NAME is the FxA uid
    DeleteTarget(
        table="braze_derived.fxa_default_browser_first_set_v1",
        field="uid",
    ): FXA_UNHASHED_SRC,
    DeleteTarget(
        table="braze_external.changed_fxa_default_browser_events_sync_v1",
        field="ALIAS_NAME",
    ): FXA_UNHASHED_SRC,
    # client association pings - mobile
    **{
        DeleteTarget(
            table=f"{app}_stable.fx_accounts_v1",
            field=(moz_account_id_field, GLEAN_CLIENT_ID),
        ): (
            FXA_UNHASHED_SRC,
            DeleteSource(
                table=f"{app}_stable.deletion_request_v1",
                field=GLEAN_CLIENT_ID,
            ),
        )
        for app, moz_account_id_field in CLIENT_ASSOCIATION_MOBILE_APPS.items()
    },
    # FxA on Glean
    DeleteTarget(
        table="accounts_backend_stable.events_v1",
        field="metrics.string.account_user_id_sha256",
    ): FXA_SRC,
    DeleteTarget(
        table="accounts_backend_stable.accounts_events_v1",
        field="metrics.string.account_user_id_sha256",
    ): FXA_SRC,
    DeleteTarget(
        table="accounts_backend_derived.events_stream_v1",
        field="metrics.string.account_user_id_sha256",
    ): FXA_SRC,
    DeleteTarget(
        table="accounts_backend_derived.users_services_daily_v1",
        field="user_id_sha256",
    ): FXA_SRC,
    DeleteTarget(
        table="accounts_backend_derived.users_services_last_seen_v1",
        field="user_id_sha256",
    ): FXA_SRC,
    DeleteTarget(
        table="accounts_frontend_stable.events_v1",
        field=("metrics.string.account_user_id_sha256", GLEAN_CLIENT_ID),
    ): (FXA_SRC, FXA_FRONTEND_GLEAN_SRC),
    DeleteTarget(
        table="accounts_frontend_stable.accounts_events_v1",
        field=("metrics.string.account_user_id_sha256", GLEAN_CLIENT_ID),
    ): (FXA_SRC, FXA_FRONTEND_GLEAN_SRC),
    DeleteTarget(
        table="accounts_frontend_derived.events_stream_v1",
        field=("metrics.string.account_user_id_sha256", CLIENT_ID),
    ): (FXA_SRC, FXA_FRONTEND_GLEAN_SRC),
    DeleteTarget(
        table="relay_backend_stable.events_v1",
        # Temporary workaround for identifier nested in event extras
        # This triggers custom query override in `delete.py`
        # We'll be able to remove this once fxa_id is migrated to string metric
        # See https://mozilla-hub.atlassian.net/browse/DENG-7965 and 7964
        field="events[*].extra.fxa_id",
    ): FXA_SRC,
    # legacy mobile
    DeleteTarget(
        table="telemetry_stable.core_v1",
        field=LEGACY_MOBILE_IDS,
    ): LEGACY_MOBILE_SOURCES,
    DeleteTarget(
        table="telemetry_stable.core_v2",
        field=LEGACY_MOBILE_IDS,
    ): LEGACY_MOBILE_SOURCES,
    DeleteTarget(
        table="telemetry_stable.core_v3",
        field=LEGACY_MOBILE_IDS,
    ): LEGACY_MOBILE_SOURCES,
    DeleteTarget(
        table="telemetry_stable.core_v4",
        field=LEGACY_MOBILE_IDS,
    ): LEGACY_MOBILE_SOURCES,
    DeleteTarget(
        table="telemetry_stable.core_v5",
        field=LEGACY_MOBILE_IDS,
    ): LEGACY_MOBILE_SOURCES,
    DeleteTarget(
        table="telemetry_stable.core_v6",
        field=LEGACY_MOBILE_IDS,
    ): LEGACY_MOBILE_SOURCES,
    DeleteTarget(
        table="telemetry_stable.core_v7",
        field=LEGACY_MOBILE_IDS,
    ): LEGACY_MOBILE_SOURCES,
    DeleteTarget(
        table="telemetry_stable.core_v8",
        field=LEGACY_MOBILE_IDS,
    ): LEGACY_MOBILE_SOURCES,
    DeleteTarget(
        table="telemetry_stable.core_v9",
        field=LEGACY_MOBILE_IDS,
    ): LEGACY_MOBILE_SOURCES,
    DeleteTarget(
        table="telemetry_stable.core_v10",
        field=LEGACY_MOBILE_IDS,
    ): LEGACY_MOBILE_SOURCES,
    DeleteTarget(
        table="telemetry_stable.mobile_event_v1",
        field=LEGACY_MOBILE_IDS,
    ): LEGACY_MOBILE_SOURCES,
    # Focus activation pings don't include client_info.client_id, but older app
    # versions send legacy_ids.client_id, which deletion requests also include
    **{
        DeleteTarget(
            table=f"{channel}_stable.activation_v1",
            field="metrics.uuid.legacy_ids_client_id",
        ): DeleteSource(
            table=f"{channel}_stable.deletion_request_v1",
            field="metrics.uuid.legacy_ids_client_id",
        )
        for channel in FOCUS_LEGACY_CHANNELS
    },
    DeleteTarget(
        table="firefox_desktop_stable.user_characteristics_v1",
        field=USER_CHARACTERISTICS_ID,
    ): USER_CHARACTERISTICS_SRC,
    # tables in Glean derived datasets that use different sources than the find_glean_targets defaults
    client_id_target(table="firefox_desktop_derived.adclick_history_v1"): DESKTOP_SRC,
    client_id_target(table="firefox_desktop_derived.client_ltv_v1"): DESKTOP_SRC,
    client_id_target(table="firefox_desktop_derived.ltv_states_v1"): DESKTOP_SRC,
    # client_id is metrics.uuid.messaging_system_client_id, the legacy client id
    client_id_target(table="firefox_desktop_derived.onboarding_v2"): DESKTOP_SRC,
    client_id_target(
        table="firefox_desktop_derived.review_checker_microsurvey_v1"
    ): DESKTOP_SRC,
    client_id_target(table="firefox_desktop_derived.snippets_v2"): DESKTOP_SRC,
    DeleteTarget(
        table="firefox_desktop_derived.terms_of_use_messages_v1",
        field="legacy_telemetry_client_id",
    ): DESKTOP_SRC,
    # client_id is legacy_telemetry_client_id
    client_id_target(
        table="firefox_desktop_derived.urlbar_events_daily_engagement_by_product_result_type_v1"
    ): DESKTOP_SRC,
    # No client_id column, so find_glean_targets skips it. Same ids as urlbar_events_v2.
    DeleteTarget(
        table="firefox_desktop_derived.serp_events_v2",
        field=("glean_client_id", "legacy_telemetry_client_id"),
    ): (DESKTOP_GLEAN_SRC, DESKTOP_SRC),
    DeleteTarget(
        table="experimenter_backend_stable.page_view_v1",
        field=NIMBUS_USER_ID,
    ): EXPERIMENTER_BACKEND_SRC,
    # Cirrus tables use sources from the upstream glean app
    DeleteTarget(
        table="experimenter_cirrus_stable.enrollment_v1",
        field=NIMBUS_USER_ID,
    ): EXPERIMENTER_BACKEND_SRC,
    DeleteTarget(
        table="experimenter_cirrus_stable.enrollment_status_v1",
        field=NIMBUS_USER_ID,
    ): EXPERIMENTER_BACKEND_SRC,
    DeleteTarget(
        table="subscription_platform_backend_cirrus_stable.enrollment_v1",
        field=NIMBUS_USER_ID,
    ): SUBPLAT_CIRRUS_SRC,
    DeleteTarget(
        table="subscription_platform_backend_cirrus_stable.enrollment_status_v1",
        field=NIMBUS_USER_ID,
    ): SUBPLAT_CIRRUS_SRC,
    DeleteTarget(
        table="accounts_cirrus_stable.enrollment_v1",
        field=NIMBUS_USER_ID,
    ): FXA_UNHASHED_SRC,
    DeleteTarget(
        table="accounts_cirrus_stable.enrollment_status_v1",
        field=NIMBUS_USER_ID,
    ): FXA_UNHASHED_SRC,
}

# Tables with a client id that are intentionally not shredded, keyed by
# project.dataset.table with the reason as the value. find_glean_targets and the
# shredder_targets_v1 monitoring job skip these.
NOT_SHREDDED: dict[str, str] = {
    f"{SHARED_PROD}.{table}": reason
    for table, reason in {
        "default_browser_agent_stable.default_browser_v1": "Client ids are null.",
        "firefox_accounts_derived.docker_fxa_customs_sanitized_v2": (
            "uid and user_id are null in every row since 2025."
        ),
        "firefox_accounts_derived.fxa_log_auth_events_v1": (
            "Only has device_id and flow_id, nothing to join deletion requests on."
        ),
        "firefoxdotcom_derived.site_engagement_events_v1": "Only has GA client id.",
        "messaging_system_stable.whats_new_panel_v1": "No client ids, empty table.",
        "pine_stable.messaging_system_v1": "Test channel with no data.",
        "telemetry_derived.firefox_desktop_unified_attribution_ga4_sessions_v1": (
            "Only has GA client id."
        ),
        "telemetry_stable.bhr_v4": "Client ids are null.",
        "telemetry_stable.installation_v1": (
            "Only sent by Fennec 68, which has no deletion requests."
        ),
        "telemetry_stable.pre_account_v4": (
            "uid and ecosystem_client_id only have placeholder values."
        ),
        "firefox_accounts_derived.docker_fxa_customs_sanitized_v1": (
            "split.uid is null in every row and there is no FxA uid column."
        ),
        # Partitions expire before deletion requests would be processed
        "firefox_desktop_derived.onboarding_hourly_v2": "7 day partition expiration.",
        **{
            f"{dataset}.nimbus_sizing_clients_v1": "14 day partition expiration."
            for dataset in (
                "firefox_desktop_derived",
                "org_mozilla_fenix_derived",
                "org_mozilla_ios_firefox_derived",
            )
        },
        # Rebuilt daily from tables that are shredded
        **{
            f"{dataset}.cohort_weekly_active_clients_v1": (
                "Recreated daily from cohort_weekly_active_clients_staging_v1."
            )
            for dataset in ("telemetry_derived", "glean_telemetry_derived")
        },
        "glean_telemetry_derived.cohort_weekly_cfs_staging_v1": (
            "Recreated daily from glean_telemetry_derived.rolling_cohorts_v1."
        ),
        **{
            f"telemetry_derived.firefox_desktop_unified_attribution_clients_{version}": (
                "Recreated daily from telemetry_derived.cfs_ga4_attr_v1."
            )
            for version in ("v1", "v2")
        },
        "firefox_desktop_derived.migration_esr_incorrect_deletion_request_v1": (
            "Deletion request table."
        ),
        "firefox_desktop_derived.pageload_1pct_v1": (
            "Subset of firefox_desktop_stable.pageload_v1, which doesn't have client ids."
        ),
        "firefox_desktop_derived.pageload_nightly_v1": (
            "Subset of firefox_desktop_stable.pageload_v1, which doesn't have client ids."
        ),
        "ltv_derived.fenix_client_ltv_v1": "Recreated daily from a shredded source.",
        **{
            f"{channel}_stable.migration_v1": "Glean migration ping, potential deletion source for legacy telemetry."
            for channel in (
                "org_mozilla_fenix_nightly",
                "org_mozilla_fenix",
                "org_mozilla_fennec_aurora",
                "org_mozilla_firefox_beta",
                "org_mozilla_firefox",
            )
        },
        **{
            f"{channel}_stable.sync_v1": (
                "syncs_hashed_* fields are never populated on Android."
            )
            for channel in (
                "org_mozilla_fenix_nightly",
                "org_mozilla_fenix",
                "org_mozilla_fennec_aurora",
                "org_mozilla_firefox_beta",
                "org_mozilla_firefox",
            )
        },
        **{
            f"{channel}_stable.sync_v1": "Only has a per-sync random uuid."
            for channel in (
                "org_mozilla_ios_fennec",
                "org_mozilla_ios_firefox",
                "org_mozilla_ios_firefoxbeta",
            )
        },
        "mobile_stable.activation_v1": (
            "Legacy Fennec activation ping with no deletion requests."
        ),
        **{
            f"{product}_derived.additional_deletion_requests_v1": (
                "Deletion request table."
            )
            for product in (
                "org_mozilla_focus",
                "org_mozilla_focus_beta",
                "org_mozilla_focus_nightly",
            )
        },
        "ads_backend_stable.interaction_v1": (
            "Data must be retained, see https://mozilla-hub.atlassian.net/browse/DENG-12108"
        ),
        "ads_backend_derived.events_stream_v1": (
            "No events pings; tables empty as of 2027-01-10. See https://mozilla-hub.atlassian.net/browse/DENG-11870?focusedCommentId=1967931"
        ),
        "ads_backend_stable.events_v1": (
            "No events pings; tables empty as of 2027-01-10. See https://mozilla-hub.atlassian.net/browse/DENG-11870?focusedCommentId=1967931"
        ),
    }.items()
}


def not_shredded_tables(project: str) -> set[str]:
    """Return NOT_SHREDDED tables in the given project in dataset.table form."""
    return {
        table.removeprefix(f"{project}.")
        for table in NOT_SHREDDED
        if table.startswith(f"{project}.")
    }


SEARCH_IGNORE_TABLES = {source.table for source in SOURCES}
SEARCH_IGNORE_TABLES |= {target.table for target in DELETE_TARGETS}
SEARCH_IGNORE_TABLES |= not_shredded_tables(SHARED_PROD)
# these tables have a known user identifier, but do not yet have associated
# deletion requests, or do not keep data for older than 30 days
SEARCH_IGNORE_TABLES |= {
    target.table
    for target in [
        # pocket
        DeleteTarget(table="pocket_stable.fire_tv_events_v1", field=POCKET_ID),
        # mobile
        client_id_target(table="telemetry_stable.core_v1"),
        client_id_target(table="telemetry_stable.core_v2"),
        client_id_target(table="telemetry_stable.core_v3"),
        client_id_target(table="telemetry_stable.core_v4"),
        client_id_target(table="telemetry_stable.core_v5"),
        client_id_target(table="telemetry_stable.core_v6"),
        client_id_target(table="telemetry_stable.core_v7"),
        client_id_target(table="telemetry_stable.core_v8"),
        client_id_target(table="telemetry_stable.core_v9"),
        client_id_target(table="telemetry_stable.core_v10"),
        client_id_target(table="telemetry_stable.mobile_event_v1"),
        client_id_target(table="telemetry_stable.mobile_metrics_v1"),
        # internal
        client_id_target(table="eng_workflow_stable.build_v1"),
        # other
        DeleteTarget(table="telemetry_stable.pioneer_study_v4", field=PIONEER_ID),
    ]
}

# these fields should be ignored by search because they are not user identifiers
SEARCH_IGNORE_FIELDS = {
    # id is the source for document_id in these tables
    ("firefox_launcher_process_stable.launcher_process_failure_v1", ID),
    ("telemetry_stable.anonymous_v4", ID),
    ("telemetry_stable.optout_v4", ID),
    ("telemetry_stable.pre_account_v4", ID),
    ("telemetry_stable.prio_v4", ID),
}


GLEAN_DELETION_REQUEST_DOCTYPE = "deletion_request"
ADDITIONAL_DELETION_REQUESTS_PREFIX = "additional_deletion_requests"
USAGE_DELETION_REQUEST_DOCTYPE = "usage_deletion_request"
USAGE_DELETION_REQUEST_TABLE = f"{USAGE_DELETION_REQUEST_DOCTYPE}_v1"
USAGE_REPORTING_TABLE = "usage_reporting_v1"


@dataclass
class GleanTableInfo:
    """Table metadata used by build_glean_targets.

    field_paths has the dotted path of every column, e.g. client_info.client_id. It's
    only read for derived tables and usage_deletion_request_v1 stable tables.
    """

    dataset_id: str
    table_id: str
    labels: dict[str, str] = dataclass_field(default_factory=dict)
    field_paths: frozenset[str] = frozenset()


def field_paths(
    schema: Iterable[bigquery.SchemaField | Mapping], prefix: str = ""
) -> frozenset[str]:
    """Return the dotted path of every field in a BigQuery schema.

    Fields can be SchemaField objects or dicts in the JSON schema format, e.g. from
    schema.yaml or a mozilla-pipeline-schemas .bq file. Dicts aren't changed, which
    matters because the stable table schemas are cached and shared.
    """
    paths: set[str] = set()
    for schema_field in schema:
        if isinstance(schema_field, Mapping):
            name, fields = schema_field["name"], schema_field.get("fields", ())
        else:
            name, fields = schema_field.name, schema_field.fields
        path = f"{prefix}{name}"
        paths.add(path)
        paths |= field_paths(fields, prefix=f"{path}.")
    return frozenset(paths)


def _is_glean_v1_table(table, schema_id_prefix: str) -> bool:
    """Return whether a stable table has the given schema id prefix and a _v1 suffix.

    Matches any schema version (glean_ping_1, glean_ping_2, ...) but only includes _v1 tables;
    _v2+ tables are ignored. This is for https://mozilla-hub.atlassian.net/browse/DENG-8494
    where the _v1 tables are still the user-facing data.
    """
    return table.labels.get("schema_id", "").startswith(
        schema_id_prefix
    ) and table.table_id.endswith("_v1")


def _add_channel_source(
    sources: dict[str, tuple[DeleteSource, ...]],
    source: DeleteSource,
    channel_name: str,
    app_name: Optional[str],
) -> Optional[str]:
    """Add a deletion source to a Glean channel's stable and derived datasets.

    Apps with multiple channels have a derived dataset that combines every channel,
    so the source is also added there. Return the app name in that case.
    """
    # append to tuples so every source for a dataset is used
    sources[channel_name + "_stable"] += (source,)
    sources[channel_name + "_derived"] += (source,)
    if app_name is not None and app_name != channel_name:
        sources[app_name + "_derived"] += (source,)
        return app_name
    return None


# Return the metadata of the tables in the given derived datasets.
LoadDerivedTables = Callable[[list[str]], Iterable[GleanTableInfo]]
# Return whether an app has the given view, e.g. ("fenix", "deletion_request").
HasView = Callable[[str, str], bool]


def _use_app_source_views(
    sources: dict[str, tuple[DeleteSource, ...]],
    app_names: Iterable[str],
    has_view: HasView,
    view_id: str,
    field: str,
    project: str,
):
    """Replace the per-channel sources of app derived datasets with the app's view.

    The view combines every channel of the app. Apps without the view keep the
    per-channel sources. Some apps don't have views generated by glean_usage
    because they are skipped in bqetl_project.yaml.
    """
    for app_name in app_names:
        if has_view(app_name, view_id):
            sources[app_name + "_derived"] = (
                DeleteSource(f"{app_name}.{view_id}", field, project),
            )


def _glean_deletion_request_sources(
    glean_stable_tables: Iterable[GleanTableInfo],
    channel_to_app_name: Mapping[str, str],
    project: str,
) -> tuple[dict[str, tuple[DeleteSource, ...]], set[str]]:
    """Return dataset -> deletion_request sources, and app names with multiple channels.

    glean_stable_tables are the _v1 stable tables with a glean_ping_ schema_id.
    Values are tuples because that is what DeleteIndex values must be.
    """
    sources: dict[str, tuple[DeleteSource, ...]] = defaultdict(tuple)
    app_names = set()
    for table in glean_stable_tables:
        if table.table_id.startswith(GLEAN_DELETION_REQUEST_DOCTYPE):
            source = DeleteSource(qualified_table_id(table), GLEAN_CLIENT_ID, project)
            channel_name = re.sub("_stable$", "", table.dataset_id)
            # every version of deletion request tables is used
            app_name = _add_channel_source(
                sources, source, channel_name, channel_to_app_name.get(channel_name)
            )
            if app_name is not None:
                app_names.add(app_name)
    return sources, app_names


def _usage_deletion_request_sources(
    glean_min_stable_tables: Iterable[GleanTableInfo],
    channel_to_app_name: Mapping[str, str],
    project: str,
) -> tuple[dict[str, tuple[DeleteSource, ...]], set[str]]:
    """Return dataset -> usage_deletion_request sources, and app names with multiple channels.

    glean_min_stable_tables are the _v1 stable tables with a glean-min_ping_
    schema_id. The usage_deletion_request ping is defined in application code, so
    only tables that have the usage_profile_id metric are sources.
    """
    sources: dict[str, tuple[DeleteSource, ...]] = defaultdict(tuple)
    app_names = set()
    for table in glean_min_stable_tables:
        if (
            table.table_id == USAGE_DELETION_REQUEST_TABLE
            and GLEAN_USAGE_PROFILE_ID in table.field_paths
        ):
            source = DeleteSource(
                qualified_table_id(table), GLEAN_USAGE_PROFILE_ID, project
            )
            channel_name = re.sub("_stable$", "", table.dataset_id)
            app_name = _add_channel_source(
                sources, source, channel_name, channel_to_app_name.get(channel_name)
            )
            if app_name is not None:
                app_names.add(app_name)
    return sources, app_names


def _glean_derived_datasets(sources: Mapping[str, tuple]) -> list[str]:
    """Return the derived datasets that have Glean deletion request sources."""
    return [dataset_id for dataset_id in sources if dataset_id.endswith("_derived")]


def build_glean_targets(
    stable_tables: Iterable[GleanTableInfo],
    load_derived_tables: LoadDerivedTables,
    has_view: HasView,
    channel_to_app_name: Mapping[str, str],
    project: str = SHARED_PROD,
    column_removal_backfill_tables: Optional[Collection[str]] = None,
) -> DeleteIndex:
    """Return a dict like DELETE_TARGETS for Glean tables from table metadata.

    Only _v1 stable tables with a glean_ping_ or glean-min_ping_ schema_id label are used.
    load_derived_tables is called once with the derived datasets that have Glean
    deletion_request or usage_deletion_request sources, and only those datasets are
    loaded. has_view is called for apps
    with multiple channels to check for the deletion_request and usage_deletion_request
    views that combine every channel. channel_to_app_name is the output of
    get_glean_app_id_to_app_name_mapping.

    Note that dict values must be either DeleteSource or tuple[DeleteSource, ...],
    and other iterable types, e.g. list[DeleteSource] are not allowed or supported.
    """
    if column_removal_backfill_tables is None:
        column_removal_backfill_tables = []

    stable_tables = list(stable_tables)
    glean_stable_tables = [
        table
        for table in stable_tables
        if _is_glean_v1_table(table, GLEAN_SCHEMA_ID_PREFIX)
    ]
    glean_min_stable_tables = [
        table
        for table in stable_tables
        if _is_glean_v1_table(table, GLEAN_MIN_SCHEMA_ID_PREFIX)
    ]

    # create mapping of dataset -> (tables containing associated deletion requests)
    sources, app_names = _glean_deletion_request_sources(
        glean_stable_tables, channel_to_app_name, project
    )

    _use_app_source_views(
        sources,
        app_names,
        has_view,
        GLEAN_DELETION_REQUEST_DOCTYPE,
        GLEAN_CLIENT_ID,
        project,
    )

    # Handle custom deletion requests for usage_reporting pings
    usage_reporting_sources, usage_app_names = _usage_deletion_request_sources(
        glean_min_stable_tables, channel_to_app_name, project
    )
    # Use the usage deletion request view containing all channels, if found,
    # instead of each app_channel table
    _use_app_source_views(
        usage_reporting_sources,
        usage_app_names,
        has_view,
        USAGE_DELETION_REQUEST_DOCTYPE,
        GLEAN_USAGE_PROFILE_ID,
        project,
    )

    # A channel can have a usage_deletion_request ping without a deletion_request
    # ping, so its derived dataset is loaded for usage_reporting targets only.
    derived_datasets = _glean_derived_datasets(sources)
    usage_only_datasets = [
        dataset_id
        for dataset_id in _glean_derived_datasets(usage_reporting_sources)
        if dataset_id not in derived_datasets
    ]
    loaded_derived_tables = list(
        load_derived_tables(derived_datasets + usage_only_datasets)
    )
    glean_derived_tables = [
        table for table in loaded_derived_tables if table.dataset_id in derived_datasets
    ]
    usage_derived_tables = [
        table
        for table in loaded_derived_tables
        if table.dataset_id in usage_reporting_sources
    ]

    # handle additional source for deletion requests for things like
    # https://bugzilla.mozilla.org/show_bug.cgi?id=1810236
    # table must contain client_id at the top level and be partitioned on
    # submission_timestamp
    for table in glean_derived_tables:
        if table.table_id.startswith(ADDITIONAL_DELETION_REQUESTS_PREFIX):
            source = DeleteSource(qualified_table_id(table), CLIENT_ID, project)
            channel_name = re.sub("_derived$", "", table.dataset_id)
            _add_channel_source(
                sources, source, channel_name, channel_to_app_name.get(channel_name)
            )

    # skip tables already added to DELETE_TARGETS or intentionally not shredded
    manually_added_tables = {target.table for target in DELETE_TARGETS.keys()}
    skipped_tables = manually_added_tables | not_shredded_tables(project)

    delete_targets = {
        **{
            # glean stable tables that have a source
            DeleteTarget(
                table=qualified_table_id(table),
                # field must be repeated for each deletion source
                field=(GLEAN_CLIENT_ID,) * len(sources[table.dataset_id]),
            ): sources[table.dataset_id]
            for table in glean_stable_tables
            if table.dataset_id in sources
            and not table.table_id.startswith(GLEAN_DELETION_REQUEST_DOCTYPE)
            # skip tables with explicitly excluded client ids
            and table.labels.get("include_client_id", "true").lower() != "false"
            and qualified_table_id(table) not in skipped_tables
        },
        **{
            # glean derived tables that contain client_id
            DeleteTarget(
                table=qualified_table_id(table),
                # field must be repeated for each deletion source
                field=(CLIENT_ID,) * len(sources[table.dataset_id]),
            ): sources[table.dataset_id]
            for table in glean_derived_tables
            if CLIENT_ID in table.field_paths
            and not table.table_id.startswith(ADDITIONAL_DELETION_REQUESTS_PREFIX)
            and qualified_table_id(table) not in skipped_tables
        },
        **{
            # glean derived tables that contain client_info.client_id but not client_id
            DeleteTarget(
                table=qualified_table_id(table),
                # field must be repeated for each deletion source
                field=(GLEAN_CLIENT_ID,) * len(sources[table.dataset_id]),
            ): sources[table.dataset_id]
            for table in glean_derived_tables
            if GLEAN_CLIENT_ID in table.field_paths
            and CLIENT_ID not in table.field_paths
            and not table.table_id.startswith(ADDITIONAL_DELETION_REQUESTS_PREFIX)
            and qualified_table_id(table) not in skipped_tables
        },
        **{
            # usage_reporting tables via custom usage_deletion_request ping
            DeleteTarget(
                table=qualified_table_id(table),
                # field must be repeated for each deletion source
                field=(GLEAN_USAGE_PROFILE_ID,)
                * len(usage_reporting_sources[table.dataset_id]),
            ): usage_reporting_sources[table.dataset_id]
            for table in glean_min_stable_tables
            if table.table_id == USAGE_REPORTING_TABLE
            and table.dataset_id in usage_reporting_sources
            and qualified_table_id(table) not in skipped_tables
        },
        **{
            # usage_reporting derived tables that contain usage_profile_id
            DeleteTarget(
                table=qualified_table_id(table),
                # field must be repeated for each deletion source
                field=(USAGE_PROFILE_ID,)
                * len(usage_reporting_sources[table.dataset_id]),
            ): usage_reporting_sources[table.dataset_id]
            for table in usage_derived_tables
            if USAGE_PROFILE_ID in table.field_paths
            and CLIENT_ID not in table.field_paths
            and not table.table_id.startswith(ADDITIONAL_DELETION_REQUESTS_PREFIX)
            and qualified_table_id(table) not in skipped_tables
        },
    }

    return {
        **delete_targets,
        # backfill tables are included with no deletion requests sources if they normally would not be shredded
        **{
            DeleteTarget(
                table=qualified_table_id(table),
                field=tuple(),
            ): tuple()
            for table in glean_stable_tables
            if qualified_table_id(table) in column_removal_backfill_tables
            and qualified_table_id(table) not in {d.table for d in delete_targets}
        },
    }


def find_glean_targets(
    pool: ThreadPool,
    client: bigquery.Client,
    project: str = SHARED_PROD,
    column_removal_backfill_tables: Optional[List] = None,
) -> DeleteIndex:
    """Return a dict like DELETE_TARGETS for glean tables.

    Lists table metadata in BigQuery and passes it to build_glean_targets.

    Note that dict values *must* be either DeleteSource or tuple[DeleteSource, ...],
    and other iterable types, e.g. list[DeleteSource] are not allowed or supported.
    """
    datasets = {dataset.dataset_id for dataset in client.list_datasets(project)}

    stable_tables = []
    # _list_tables pages through each dataset in the pool and skips datasets that
    # were deleted since they were listed
    for tables in pool.starmap(
        _list_tables,
        [
            (bigquery.DatasetReference(project, dataset_id), client)
            for dataset_id in datasets
            if dataset_id.endswith("_stable")
        ],
        chunksize=1,
    ):
        for table in tables:
            paths: frozenset[str] = frozenset()
            if table.table_id == USAGE_DELETION_REQUEST_TABLE and _is_glean_v1_table(
                table, GLEAN_MIN_SCHEMA_ID_PREFIX
            ):
                # the schema is needed to check for the usage_profile_id metric
                paths = field_paths(client.get_table(table).schema)
            stable_tables.append(
                GleanTableInfo(
                    dataset_id=table.dataset_id,
                    table_id=table.table_id,
                    labels=dict(table.labels),
                    field_paths=paths,
                )
            )

    def has_view(app_name: str, view_id: str) -> bool:
        try:
            client.get_table(f"{project}.{app_name}.{view_id}")
        except NotFound:
            return False
        return True

    def load_derived_tables(dataset_ids: list[str]) -> list[GleanTableInfo]:
        return [
            GleanTableInfo(
                dataset_id=table.dataset_id,
                table_id=table.table_id,
                labels=dict(table.labels or {}),
                field_paths=field_paths(table.schema),
            )
            for table in pool.map(
                client.get_table,
                chain(
                    *pool.starmap(
                        _list_tables,
                        [
                            (bigquery.DatasetReference(project, dataset_id), client)
                            for dataset_id in dataset_ids
                        ],
                        chunksize=1,
                    )
                ),
                chunksize=1,
            )
            if table.table_type == "TABLE"
        ]

    return build_glean_targets(
        stable_tables,
        load_derived_tables,
        has_view,
        get_glean_app_id_to_app_name_mapping(),
        project=project,
        column_removal_backfill_tables=column_removal_backfill_tables,
    )


def _list_tables(
    dataset_ref: bigquery.DatasetReference,
    client: bigquery.Client,
) -> List:
    """Wrap bigquery list_tables and return an empty list for non-existent datasets.

    Intended to be used with thread pool map function. Some glean apps do not have
    derived datasets so this wrapper handles exceptions when listing them.
    """
    try:
        return list(client.list_tables(dataset_ref))
    except NotFound:
        return []


EXPERIMENT_ANALYSIS = "moz-fx-data-experiments"


def find_experiment_analysis_targets(
    client: bigquery.Client, project: str = EXPERIMENT_ANALYSIS
) -> DeleteIndex:
    """Return a dict like DELETE_TARGETS for experiment analysis tables.

    Note that dict values *must* be either DeleteSource or tuple[DeleteSource, ...],
    and other iterable types, e.g. list[DeleteSource] are not allowed or supported.
    """
    table_query = f"""
    SELECT
      table_schema AS dataset_id,
      table_name,
    FROM
      `{project}.region-us.INFORMATION_SCHEMA.TABLES`
    WHERE
      table_type = 'BASE TABLE'
      AND NOT STARTS_WITH(table_name, "statistics")
      AND ddl LIKE '%client_id STRING,%'
    """

    target_tables = client.query_and_wait(query=table_query)

    return {
        client_id_target(
            table=f"{table.dataset_id}.{table.table_name}", project=project
        ): DESKTOP_SRC
        for table in target_tables
    }


PIONEER_PROD = "moz-fx-data-pioneer-prod"


def find_pioneer_targets(
    pool: ThreadPool,
    client: bigquery.Client,
    project: str = PIONEER_PROD,
    study_projects: list[str] = [],
) -> DeleteIndex:
    """Return a dict like DELETE_TARGETS for Pioneer tables.

    Note that dict values *must* be either DeleteSource or tuple[DeleteSource, ...],
    and other iterable types, e.g. list[DeleteSource] are not allowed or supported.
    """

    def _has_nested_rally_id(field):
        """Check if any of the fields contains nested `metrics.uuid_rally_id`."""
        if field.name == "metrics" and field.field_type == "RECORD":
            uuid_field = next(filter(lambda f: f.name == "uuid", field.fields), None)
            if uuid_field and uuid_field.field_type == "RECORD":
                return any(field.name == "rally_id" for field in uuid_field.fields)
        return False

    def _get_tables_with_pioneer_id(dataset):
        tables_with_pioneer_id = []
        for table in client.list_tables(dataset):
            table_ref = client.get_table(table)
            if (
                any(field.name == PIONEER_ID for field in table_ref.schema)
                or any(field.name == RALLY_ID_TOP_LEVEL for field in table_ref.schema)
                or any(_has_nested_rally_id(field) for field in table_ref.schema)
            ) and table_ref.table_type != "VIEW":
                tables_with_pioneer_id.append(table_ref)
        return tables_with_pioneer_id

    def _get_client_id_field(table, deletion_request_view=False, study_name=None):
        """Determine which column should be used as client id for a given table."""
        if table.dataset_id.startswith("rally_"):
            # `rally_zero_one` is a special case where top-level rally_id is used
            # both in the ping tables and the deletion_requests view
            if table.dataset_id in ["rally_zero_one_stable", "rally_zero_one_derived"]:
                return RALLY_ID_TOP_LEVEL
            # deletion request views expose rally_id as a top-level field
            if deletion_request_view:
                return RALLY_ID_TOP_LEVEL
            else:
                return RALLY_ID
        elif table.dataset_id == "analysis":
            # Rally analysis tables do not have schemas specified upfront,
            # analysts might decide to use either nested or top-level rally_id.
            # Shared datasets, like attention stream, may also have derived
            # datasets with rally IDs
            # See https://github.com/mozilla-services/cloudops-infra/blob/master/projects/data-pioneer/tf/prod/envs/prod/study-projects/main.tf#L60-L67 # noqa
            if any(_has_nested_rally_id(field) for field in table.schema):
                return RALLY_ID
            elif any(field.name == RALLY_ID_TOP_LEVEL for field in table.schema):
                return RALLY_ID_TOP_LEVEL
            # Pioneer derived tables will have a PIONEER_ID
            elif any(field.name == PIONEER_ID for field in table.schema):
                return PIONEER_ID
            else:
                logging.error(f"Failed to find client_id field for {table}")
        else:
            return PIONEER_ID

    datasets = {
        dataset.reference
        for dataset in client.list_datasets(project)
        if dataset.reference.dataset_id.startswith("pioneer_")
        or dataset.reference.dataset_id.startswith("rally_")
    }
    # There should be a single stable and derived dataset per study
    stable_datasets = {dr for dr in datasets if dr.dataset_id.endswith("_stable")}
    derived_datasets = {dr for dr in datasets if dr.dataset_id.endswith("_derived")}

    stable_tables = [
        table
        for tables in pool.map(client.list_tables, stable_datasets, chunksize=1)
        for table in tables
    ]

    # Each derived deletion request view is a union of:
    # * corresponding deletion_request table from the _stable dataset
    # * uninstall_deletion pings from pioneer_core_stable dataset
    derived_deletion_request_views = [
        table
        for tables in pool.map(client.list_tables, derived_datasets, chunksize=1)
        for table in tables
        if (table.table_type == "VIEW" and table.table_id == "deletion_requests")
    ]

    # There is a derived dataset for each stable one
    # For simplicity when accessing this map later on, keys are changed to `_stable` here
    sources = {
        table.dataset_id.replace("_derived", "_stable"): DeleteSource(
            qualified_table_id(table),
            _get_client_id_field(table, deletion_request_view=True),
            project,
        )
        # dict comprehension will only keep the last value for a given key, so
        # sort by table_id to use the latest version
        for table in sorted(derived_deletion_request_views, key=lambda t: t.table_id)
    }

    # Dictionary mapping analysis dataset names to corresponding study names.
    # We expect analysis tables to be created only under `analysis` datasets
    # in study projects. These datasets are labeled with study names which
    # we use for discovering corresponding delete request tables later on.
    analysis_datasets = {}
    for project in study_projects:
        analysis_dataset = bigquery.DatasetReference(project, "analysis")
        labels = client.get_dataset(analysis_dataset).labels
        # study names in labels are not normalized (contain '-', not '_')
        study_name = labels.get("study_name")
        if study_name is None:
            logging.error(
                f"Dataset {analysis_dataset} does not have `study_name` label, skipping..."
            )
        else:
            analysis_datasets[analysis_dataset] = study_name

    return {
        **{
            # stable tables
            DeleteTarget(
                table=qualified_table_id(table),
                field=_get_client_id_field(table),
                project=PIONEER_PROD,
            ): sources[table.dataset_id]
            for table in stable_tables
            if not table.table_id.startswith("deletion_request_")
            and not table.table_id.startswith("pioneer_enrollment_")
            and not table.table_id.startswith("enrollment_")
            and not table.table_id.startswith("study_enrollment_")
            and not table.table_id.startswith("study_unenrollment_")
            and not table.table_id.startswith("unenrollment_")
        },
        **{
            # derived tables with pioneer_id
            DeleteTarget(
                table=qualified_table_id(table),
                field=_get_client_id_field(table),
                project=PIONEER_PROD,
            ): sources[table.dataset_id]
            for dataset in derived_datasets
            for table in _get_tables_with_pioneer_id(dataset)
        },
        **{
            # tables with pioneer_id located in study analysis projects
            DeleteTarget(
                table=qualified_table_id(table),
                field=_get_client_id_field(table, study_name=study),
                project=table.project,
            ): sources[study.replace("-", "_") + "_stable"]
            for dataset, study in analysis_datasets.items()
            for table in _get_tables_with_pioneer_id(dataset)
        },
    }
