"""
Dagster Job & Schedule Definitions — Azure Lakehouse Platform
─────────────────────────────────────────────────────────────
Centralises asset job and cron schedule definitions used to orchestrate
the Bronze freshness checks, dbt Silver/Gold transformations, Feature Store
handoff, and Microsoft Purview lineage synchronization.
"""

from typing import Any

from dagster import DefaultScheduleStatus, ScheduleDefinition, define_asset_job

# ── Asset Selections ──────────────────────────────────────────────────────────
BRONZE_FRESHNESS_SELECTION: list[str] = [
    "bronze_raw_orders",
    "bronze_raw_customers",
    "bronze_raw_transactions",
]

GOVERNANCE_SYNC_SELECTION: list[str] = [
    "purview_lineage_sync",
]

DAILY_LAKEHOUSE_SELECTION: list[str] = [
    *BRONZE_FRESHNESS_SELECTION,
    "lakehouse_dbt_assets",
    "feature_store_customer_features",
    *GOVERNANCE_SYNC_SELECTION,
]

# ── Job Definitions ───────────────────────────────────────────────────────────
daily_lakehouse_job = define_asset_job(
    name="daily_lakehouse_pipeline",
    selection=DAILY_LAKEHOUSE_SELECTION,
    description="Full daily run: Bronze freshness checks → dbt Silver/Gold → Feature Store → Purview sync.",
    tags={"layer": "all", "cadence": "daily"},
)

bronze_freshness_job = define_asset_job(
    name="bronze_freshness_check",
    selection=BRONZE_FRESHNESS_SELECTION,
    description="Hourly freshness checks across Bronze ADLS Gen2 / Unity Catalog sentinel tables.",
    tags={"layer": "bronze", "cadence": "hourly"},
)

governance_sync_job = define_asset_job(
    name="purview_governance_sync",
    selection=GOVERNANCE_SYNC_SELECTION,
    description="Pushes dbt manifest and run results to Microsoft Purview Atlas API.",
    tags={"layer": "governance"},
)

# ── Schedules ─────────────────────────────────────────────────────────────────
daily_schedule = ScheduleDefinition(
    job=daily_lakehouse_job,
    cron_schedule="0 3 * * *",  # 03:00 UTC daily
    execution_timezone="UTC",
    description="Triggers the full daily lakehouse pipeline at 03:00 UTC.",
)

bronze_freshness_schedule = ScheduleDefinition(
    job=bronze_freshness_job,
    cron_schedule="0 * * * *",  # Top of every hour UTC
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.STOPPED,
    description="Triggers hourly Bronze table freshness checks at minute 00 UTC.",
)

JOBS: list[Any] = [
    daily_lakehouse_job,
    bronze_freshness_job,
    governance_sync_job,
]

SCHEDULES: list[ScheduleDefinition] = [
    daily_schedule,
    bronze_freshness_schedule,
]


def get_jobs() -> list[Any]:
    """Return all configured Dagster asset jobs."""
    return list(JOBS)


def get_schedules() -> list[ScheduleDefinition]:
    """Return all configured Dagster cron schedules."""
    return list(SCHEDULES)
