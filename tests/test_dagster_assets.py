"""Unit tests for orchestration.dagster_jobs assets, resources, and jobs."""

from __future__ import annotations

import importlib
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from dagster import (
    AssetKey,
    DefaultScheduleStatus,
    Definitions,
    FreshnessPolicy,
    MetadataValue,
    Output,
    build_asset_context,
)
from dagster_databricks import DatabricksClientResource
from dagster_dbt import DbtCliResource

import orchestration.dagster_jobs.jobs as dagster_jobs
import orchestration.dagster_jobs.resources as dagster_resources


def _make_manifest_model(
    name: str,
    schema: str,
    *,
    depends_on: list[str] | None = None,
    tags: list[str] | None = None,
    description: str = "",
) -> tuple[str, dict]:
    """Build a minimal valid dbt manifest node dictionary for dagster-dbt."""
    unique_id = f"model.azure_lakehouse.{name}"
    node = {
        "unique_id": unique_id,
        "name": name,
        "alias": name,
        "resource_type": "model",
        "package_name": "azure_lakehouse",
        "original_file_path": f"models/{schema}/{name}.sql",
        "path": f"{schema}/{name}.sql",
        "database": "main",
        "schema": schema,
        "fqn": ["azure_lakehouse", schema, name],
        "relation_name": f'"main"."{schema}"."{name}"',
        "config": {
            "enabled": True,
            "materialized": "table" if schema == "gold" else "view",
            "tags": tags or [],
            "meta": {},
        },
        "tags": tags or [],
        "meta": {},
        "description": description,
        "columns": {},
        "depends_on": {"macros": [], "nodes": depends_on or []},
        "refs": [],
        "sources": [],
        "raw_code": "SELECT 1",
        "compiled_code": "SELECT 1",
        "language": "sql",
        "checksum": {"name": "sha256", "checksum": "test-checksum"},
        "patch_path": f"azure_lakehouse://models/{schema}/schema.yml",
    }
    return unique_id, node


def _build_sample_manifest() -> dict:
    """Create a realistic dbt manifest matching the lakehouse Silver/Gold DAG."""
    stg_id, stg_node = _make_manifest_model(
        "stg_orders",
        "silver",
        tags=["silver", "staging"],
        description="Cleaned staging orders model.",
    )
    dim_id, dim_node = _make_manifest_model(
        "dim_customers",
        "gold",
        tags=["gold", "mart"],
        description="Gold customer dimension.",
    )
    mart_id, mart_node = _make_manifest_model(
        "mart_customer_lifetime",
        "gold",
        depends_on=[stg_id, dim_id],
        tags=["gold", "mart"],
        description="Customer lifetime OBT for feature store.",
    )
    return {
        "metadata": {
            "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
            "dbt_version": "1.8.0",
            "project_name": "azure_lakehouse",
            "project_id": "test-project-id",
            "adapter_type": "duckdb",
            "generated_at": "2026-12-01T00:00:00Z",
        },
        "nodes": {
            stg_id: stg_node,
            dim_id: dim_node,
            mart_id: mart_node,
        },
        "sources": {},
        "macros": {},
        "exposures": {},
        "metrics": {},
        "groups": {},
        "selectors": {},
        "disabled": {},
        "parent_map": {
            stg_id: [],
            dim_id: [],
            mart_id: [stg_id, dim_id],
        },
        "child_map": {
            stg_id: [mart_id],
            dim_id: [mart_id],
            mart_id: [],
        },
        "group_map": {},
        "docs": {},
        "semantic_models": {},
        "unit_tests": {},
        "saved_queries": {},
    }


def _unwrap_metadata(raw_metadata: dict) -> dict:
    """Extract underlying Python values from Dagster MetadataValue wrappers."""
    return {k: getattr(v, "value", v) for k, v in raw_metadata.items()}


@pytest.fixture(scope="module")
def dagster_assets_module(tmp_path_factory: pytest.TempPathFactory):
    """Import orchestration.dagster_jobs.assets against a temporary fixture manifest."""
    manifest_dir = tmp_path_factory.mktemp("dbt_target")
    manifest_path = manifest_dir / "manifest.json"
    manifest_path.write_text(json.dumps(_build_sample_manifest()), encoding="utf-8")

    original_dbt_project = dagster_resources.dbt_project
    dagster_resources.dbt_project = SimpleNamespace(manifest_path=manifest_path)
    try:
        sys.modules.pop("orchestration.dagster_jobs.assets", None)
        module = importlib.import_module("orchestration.dagster_jobs.assets")
    finally:
        dagster_resources.dbt_project = original_dbt_project

    return module


def test_assets_exports_and_definitions_wiring(dagster_assets_module) -> None:
    expected_assets = [
        dagster_assets_module.bronze_raw_orders,
        dagster_assets_module.bronze_raw_customers,
        dagster_assets_module.bronze_raw_transactions,
        dagster_assets_module.lakehouse_dbt_assets,
        dagster_assets_module.feature_store_customer_features,
        dagster_assets_module.purview_lineage_sync,
    ]
    assert dagster_assets_module.ASSETS == expected_assets

    assert set(dagster_assets_module.__all__) == {
        "ASSETS",
        "bronze_raw_customers",
        "bronze_raw_orders",
        "bronze_raw_transactions",
        "daily_lakehouse_job",
        "daily_schedule",
        "defs",
        "feature_store_customer_features",
        "lakehouse_dbt_assets",
        "purview_lineage_sync",
    }

    defs = dagster_assets_module.defs
    assert isinstance(defs, Definitions)
    assert set(defs.resources.keys()) == {"dbt", "databricks"}
    assert [j.name for j in defs.jobs] == [
        "daily_lakehouse_pipeline",
        "bronze_freshness_check",
        "purview_governance_sync",
    ]
    assert len(defs.schedules) == 2


@pytest.mark.parametrize(
    ("asset_name", "expected_lag", "expected_source"),
    [
        ("bronze_raw_orders", 60, "SAP BW"),
        ("bronze_raw_customers", 1440, "CRM"),
        ("bronze_raw_transactions", 30, "Payment Gateway"),
    ],
)
def test_bronze_asset_definitions_metadata_and_freshness(
    dagster_assets_module,
    asset_name: str,
    expected_lag: int,
    expected_source: str,
) -> None:
    asset_def = getattr(dagster_assets_module, asset_name)
    key = asset_def.key

    assert key == AssetKey([asset_name])
    assert asset_def.group_names_by_key[key] == "bronze"
    assert asset_def.descriptions_by_key[key]

    policy = asset_def.freshness_policies_by_key[key]
    assert isinstance(policy, FreshnessPolicy)
    assert policy.maximum_lag_minutes == expected_lag

    meta = _unwrap_metadata(asset_def.metadata_by_key[key])
    assert meta == {
        "layer": "bronze",
        "source": expected_source,
        "format": "Delta",
    }


def test_dbt_assets_definition_graph_from_manifest(dagster_assets_module) -> None:
    dbt_assets_def = dagster_assets_module.lakehouse_dbt_assets

    assert {
        AssetKey(["stg_orders"]),
        AssetKey(["dim_customers"]),
        AssetKey(["mart_customer_lifetime"]),
    }.issubset(dbt_assets_def.keys)

    mart_deps = dbt_assets_def.asset_deps[AssetKey(["mart_customer_lifetime"])]
    assert AssetKey(["stg_orders"]) in mart_deps
    assert AssetKey(["dim_customers"]) in mart_deps


def test_downstream_asset_definitions_and_dependencies(dagster_assets_module) -> None:
    feature_asset = dagster_assets_module.feature_store_customer_features
    purview_asset = dagster_assets_module.purview_lineage_sync

    assert feature_asset.group_names_by_key[feature_asset.key] == "feature_store"
    assert AssetKey(["mart_customer_lifetime"]) in feature_asset.dependency_keys
    feature_meta = _unwrap_metadata(feature_asset.metadata_by_key[feature_asset.key])
    assert feature_meta["downstream"] == "fraud_detection, recommendation_model"

    assert purview_asset.group_names_by_key[purview_asset.key] == "governance"
    assert AssetKey(["mart_customer_lifetime"]) in purview_asset.dependency_keys
    assert "Purview" in purview_asset.descriptions_by_key[purview_asset.key]


@pytest.mark.parametrize(
    ("asset_name", "expected_table", "mock_count", "expect_extra_metadata"),
    [
        ("bronze_raw_orders", "main.bronze.raw_orders", 4200, True),
        ("bronze_raw_customers", "main.bronze.raw_customers", 850, False),
        ("bronze_raw_transactions", "main.bronze.raw_transactions", 19500, False),
    ],
)
def test_bronze_assets_materialization_with_mocked_row_count(
    dagster_assets_module,
    monkeypatch: pytest.MonkeyPatch,
    asset_name: str,
    expected_table: str,
    mock_count: int,
    expect_extra_metadata: bool,
) -> None:
    row_count_mock = MagicMock(return_value=mock_count)
    monkeypatch.setattr(dagster_assets_module, "_get_delta_table_row_count", row_count_mock)

    asset_def = getattr(dagster_assets_module, asset_name)
    context = build_asset_context()
    outputs = list(asset_def(context))

    assert len(outputs) == 1
    output = outputs[0]
    assert isinstance(output, Output)
    row_count_mock.assert_called_once_with(expected_table)
    assert output.value == {"table": expected_table, "row_count": mock_count}
    assert output.metadata["row_count"] == MetadataValue.int(mock_count)

    if expect_extra_metadata:
        assert output.metadata["table_path"] == MetadataValue.text(
            "abfss://bronze@<adls>.dfs.core.windows.net/raw_orders"
        )
        assert output.metadata["format"] == MetadataValue.text("Delta")


def test_lakehouse_dbt_assets_streams_dbt_build(dagster_assets_module) -> None:
    context = build_asset_context()
    mock_event = {"event": "dbt_model_materialized", "node": "stg_orders"}
    mock_invocation = MagicMock()
    mock_invocation.stream.return_value = iter([mock_event])

    mock_dbt = MagicMock(spec=DbtCliResource)
    mock_dbt.cli.return_value = mock_invocation

    results = list(dagster_assets_module.lakehouse_dbt_assets(context=context, dbt=mock_dbt))

    mock_dbt.cli.assert_called_once_with(["build"], context=context)
    mock_invocation.stream.assert_called_once_with()
    assert results == [mock_event]


def test_feature_store_customer_features_publishes_to_kafka(
    dagster_assets_module,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    publish_mock = MagicMock(return_value=325)
    monkeypatch.setattr(dagster_assets_module, "_trigger_feature_store_publish", publish_mock)

    context = build_asset_context()
    outputs = list(
        dagster_assets_module.feature_store_customer_features(
            context=context,
            mart_customer_lifetime=None,
        )
    )

    assert len(outputs) == 1
    output = outputs[0]
    assert isinstance(output, Output)
    publish_mock.assert_called_once_with(
        source_table="main.gold.mart_customer_lifetime",
        kafka_topic="feature-store.customer-features",
    )
    assert output.value == {"features_published": 325}
    assert output.metadata["features_published"] == MetadataValue.int(325)
    assert output.metadata["kafka_topic"] == MetadataValue.text("feature-store.customer-features")
    assert output.metadata["freshness_sla"] == MetadataValue.text("< 2 minutes")


def test_purview_lineage_sync_runs_lineage_bridge_successfully(
    dagster_assets_module,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PURVIEW_ENDPOINT", "https://lakehouse-purview.purview.azure.com")
    run_mock = MagicMock(
        return_value=SimpleNamespace(returncode=0, stdout="Pushed 7 entities.", stderr="")
    )
    monkeypatch.setattr(dagster_assets_module.subprocess, "run", run_mock)

    context = build_asset_context()
    outputs = list(
        dagster_assets_module.purview_lineage_sync(
            context=context,
            mart_customer_lifetime=None,
        )
    )

    assert len(outputs) == 1
    output = outputs[0]
    assert output.value == {"status": "synced"}
    assert output.metadata["exit_code"] == MetadataValue.int(0)

    expected_script = str(dagster_resources.DBT_PROJECT_DIR.parent / "purview" / "lineage_bridge.py")
    expected_manifest = str(dagster_resources.DBT_PROJECT_DIR / "target" / "manifest.json")
    run_mock.assert_called_once_with(
        [
            "python",
            expected_script,
            "--manifest",
            expected_manifest,
            "--purview-endpoint",
            "https://lakehouse-purview.purview.azure.com",
        ],
        capture_output=True,
        text=True,
    )


def test_purview_lineage_sync_logs_warning_on_nonzero_exit(
    dagster_assets_module,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("PURVIEW_ENDPOINT", raising=False)
    run_mock = MagicMock(
        return_value=SimpleNamespace(returncode=1, stdout="", stderr="Purview auth failed")
    )
    monkeypatch.setattr(dagster_assets_module.subprocess, "run", run_mock)

    context = build_asset_context()
    with patch.object(context.log, "warning", wraps=context.log.warning) as warning_spy:
        outputs = list(
            dagster_assets_module.purview_lineage_sync(
                context=context,
                mart_customer_lifetime=None,
            )
        )

    assert len(outputs) == 1
    assert outputs[0].value == {"status": "synced"}
    assert outputs[0].metadata["exit_code"] == MetadataValue.int(1)
    warning_spy.assert_called_once_with("Purview sync warning: Purview auth failed")


def test_asset_placeholder_helpers_return_sentinel(dagster_assets_module) -> None:
    assert dagster_assets_module._get_delta_table_row_count("main.bronze.raw_orders") == -1
    assert (
        dagster_assets_module._trigger_feature_store_publish(
            source_table="main.gold.mart_customer_lifetime",
            kafka_topic="feature-store.customer-features",
        )
        == -1
    )


def test_resolve_dbt_profiles_dir_precedence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_dir = tmp_path / "project"
    project_dir.mkdir()
    home_dir = tmp_path / "home"
    home_dir.mkdir()

    # 3. Fallback to project_dir when neither DBT_PROFILES_DIR nor ~/.dbt/profiles.yml exists
    monkeypatch.delenv("DBT_PROFILES_DIR", raising=False)
    assert dagster_resources.resolve_dbt_profiles_dir(project_dir=project_dir, home_dir=home_dir) == project_dir

    # 2. ~/.dbt when ~/.dbt/profiles.yml exists
    user_dbt_dir = home_dir / ".dbt"
    user_dbt_dir.mkdir()
    (user_dbt_dir / "profiles.yml").write_text("azure_lakehouse: {}", encoding="utf-8")
    assert dagster_resources.resolve_dbt_profiles_dir(project_dir=project_dir, home_dir=home_dir) == user_dbt_dir

    # 1. DBT_PROFILES_DIR overrides everything
    custom_dir = tmp_path / "custom_profiles"
    monkeypatch.setenv("DBT_PROFILES_DIR", str(custom_dir))
    assert dagster_resources.resolve_dbt_profiles_dir(project_dir=project_dir, home_dir=home_dir) == custom_dir


def test_build_dbt_resource_uses_explicit_or_env_target(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DBT_TARGET", "dev")
    explicit_res = dagster_resources.build_dbt_resource(
        project_dir=dagster_resources.DBT_PROJECT_DIR,
        profiles_dir=tmp_path,
        target="local",
    )
    assert isinstance(explicit_res, DbtCliResource)
    assert Path(explicit_res.project_dir) == dagster_resources.DBT_PROJECT_DIR
    assert Path(explicit_res.profiles_dir) == tmp_path
    assert explicit_res.target == "local"

    env_res = dagster_resources.build_dbt_resource(
        project_dir=dagster_resources.DBT_PROJECT_DIR,
        profiles_dir=tmp_path,
    )
    assert env_res.target == "dev"


def test_build_databricks_resource_dev_and_prod_env_vars(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for var in ("DATABRICKS_HOST", "DATABRICKS_TOKEN", "DATABRICKS_PROD_HOST", "DATABRICKS_PROD_TOKEN"):
        monkeypatch.delenv(var, raising=False)

    # Construction succeeds lazily even before env vars are populated
    lazy_dev = dagster_resources.build_databricks_resource("dev")
    assert isinstance(lazy_dev, DatabricksClientResource)

    monkeypatch.setenv("DATABRICKS_HOST", "https://adb-dev.azuredatabricks.net")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dev-token")
    monkeypatch.setenv("DATABRICKS_PROD_HOST", "https://adb-prod.azuredatabricks.net")
    monkeypatch.setenv("DATABRICKS_PROD_TOKEN", "prod-token")

    dev_res = dagster_resources.build_databricks_resource("dev")
    assert dev_res.host == "https://adb-dev.azuredatabricks.net"
    assert dev_res.token == "dev-token"

    prod_res = dagster_resources.build_databricks_resource("prod")
    assert prod_res.host == "https://adb-prod.azuredatabricks.net"
    assert prod_res.token == "prod-token"


def test_get_resources_returns_dbt_and_databricks(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATABRICKS_PROD_HOST", "https://adb-prod.azuredatabricks.net")
    monkeypatch.setenv("DATABRICKS_PROD_TOKEN", "prod-token")

    resources = dagster_resources.get_resources("prod")
    assert set(resources.keys()) == {"dbt", "databricks"}
    assert isinstance(resources["dbt"], DbtCliResource)
    assert resources["dbt"].target == "prod"
    assert isinstance(resources["databricks"], DatabricksClientResource)


def test_jobs_and_schedules_helpers_and_definitions_resolution(dagster_assets_module) -> None:
    jobs = dagster_jobs.get_jobs()
    assert jobs == dagster_jobs.JOBS
    assert jobs is not dagster_jobs.JOBS

    schedules = dagster_jobs.get_schedules()
    assert schedules == dagster_jobs.SCHEDULES
    assert schedules is not dagster_jobs.SCHEDULES

    assert dagster_jobs.daily_lakehouse_job.tags == {"layer": "all", "cadence": "daily"}
    assert dagster_jobs.bronze_freshness_job.tags == {"layer": "bronze", "cadence": "hourly"}
    assert dagster_jobs.governance_sync_job.tags == {"layer": "governance"}

    assert dagster_jobs.daily_schedule.cron_schedule == "0 3 * * *"
    assert dagster_jobs.daily_schedule.execution_timezone == "UTC"
    assert dagster_jobs.bronze_freshness_schedule.cron_schedule == "0 * * * *"
    assert dagster_jobs.bronze_freshness_schedule.execution_timezone == "UTC"
    assert dagster_jobs.bronze_freshness_schedule.default_status == DefaultScheduleStatus.STOPPED

    defs = dagster_assets_module.defs
    bronze_job_def = defs.get_job_def("bronze_freshness_check")
    assert {node.name for node in bronze_job_def.all_node_defs} == {
        "bronze_raw_orders",
        "bronze_raw_customers",
        "bronze_raw_transactions",
    }

    governance_job_def = defs.get_job_def("purview_governance_sync")
    assert {node.name for node in governance_job_def.all_node_defs} == {"purview_lineage_sync"}
