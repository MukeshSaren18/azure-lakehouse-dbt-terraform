"""Unit tests for purview.lineage_bridge."""

import json
import logging
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from purview.lineage_bridge import (
    DbtModel,
    build_atlas_entities,
    build_model_fqn_map,
    extract_models,
    main,
    resolve_upstream_fqns,
)


@pytest.fixture
def sample_manifest() -> dict:
    """Return a realistic dbt manifest fixture with models and non-model nodes."""
    return {
        "nodes": {
            "model.lakehouse.stg_orders": {
                "resource_type": "model",
                "name": "stg_orders",
                "schema": "silver",
                "database": "lakehouse_dev",
                "depends_on": {
                    "nodes": [
                        "source.lakehouse.raw.orders",
                        "seed.lakehouse.country_codes",
                    ]
                },
                "columns": {
                    "order_id": {
                        "description": "Primary key for orders",
                        "data_type": "string",
                    },
                    "order_total": {
                        "description": "Total amount in USD",
                    },
                },
                "tags": ["silver", "orders"],
                "description": "Cleaned orders staging model.",
            },
            "model.lakehouse.fct_orders": {
                "resource_type": "model",
                "name": "fct_orders",
                "schema": "gold",
                "database": "lakehouse_dev",
                "depends_on": {
                    "nodes": [
                        "model.lakehouse.stg_orders",
                        "source.lakehouse.raw.payments",
                    ]
                },
                "columns": {
                    "order_id": {
                        "description": "Order identifier",
                        "data_type": "string",
                    },
                    "net_amount": {
                        "description": "Net order value",
                        "data_type": "decimal(18,2)",
                    },
                },
                "tags": ["gold", "finance"],
                "description": "",
            },
            "test.lakehouse.not_null_stg_orders_order_id": {
                "resource_type": "test",
                "name": "not_null_stg_orders_order_id",
                "schema": "dbt_test__audit",
                "database": "lakehouse_dev",
                "depends_on": {"nodes": ["model.lakehouse.stg_orders"]},
            },
            "seed.lakehouse.country_codes": {
                "resource_type": "seed",
                "name": "country_codes",
                "schema": "seeds",
                "database": "lakehouse_dev",
            },
            "snapshot.lakehouse.snap_customers": {
                "resource_type": "snapshot",
                "name": "snap_customers",
                "schema": "snapshots",
                "database": "lakehouse_dev",
            },
        }
    }


@pytest.fixture
def manifest_file(tmp_path: Path, sample_manifest: dict) -> Path:
    """Write the sample manifest fixture to a temporary JSON file."""
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(sample_manifest), encoding="utf-8")
    return path


def test_extract_models_filters_non_model_nodes(sample_manifest: dict) -> None:
    models = extract_models(sample_manifest)

    assert len(models) == 2
    assert [m.name for m in models] == ["stg_orders", "fct_orders"]


def test_extract_models_populates_fields_and_filters_depends_on(sample_manifest: dict) -> None:
    models = {m.name: m for m in extract_models(sample_manifest)}

    stg = models["stg_orders"]
    assert isinstance(stg, DbtModel)
    assert stg.unique_id == "model.lakehouse.stg_orders"
    assert stg.database == "lakehouse_dev"
    assert stg.schema == "silver"
    assert stg.fqn == "lakehouse_dev.silver.stg_orders"
    assert stg.depends_on == []
    assert set(stg.columns.keys()) == {"order_id", "order_total"}
    assert stg.tags == ["silver", "orders"]
    assert stg.description == "Cleaned orders staging model."

    fct = models["fct_orders"]
    assert fct.unique_id == "model.lakehouse.fct_orders"
    assert fct.fqn == "lakehouse_dev.gold.fct_orders"
    assert fct.depends_on == ["model.lakehouse.stg_orders"]


def test_extract_models_defaults_missing_optional_fields() -> None:
    manifest = {
        "nodes": {
            "model.lakehouse.minimal": {
                "resource_type": "model",
                "name": "minimal",
            }
        }
    }

    models = extract_models(manifest)

    assert len(models) == 1
    model = models[0]
    assert model.database == "main"
    assert model.schema == ""
    assert model.fqn == "main..minimal"
    assert model.depends_on == []
    assert model.columns == {}
    assert model.tags == []
    assert model.description == ""


def test_extract_models_empty_manifest() -> None:
    assert extract_models({}) == []
    assert extract_models({"nodes": {}}) == []


def test_build_atlas_entities_creates_tables_columns_and_processes(sample_manifest: dict) -> None:
    models = extract_models(sample_manifest)
    entities = build_atlas_entities(models, databricks_workspace="https://adb-123.azuredatabricks.net")

    tables = [e for e in entities if e["typeName"] == "databricks_table"]
    columns = [e for e in entities if e["typeName"] == "column"]
    processes = [e for e in entities if e["typeName"] == "Process"]

    assert len(tables) == 2
    assert len(columns) == 4
    assert len(processes) == 1

    tables_by_name = {t["attributes"]["name"]: t for t in tables}
    stg_table = tables_by_name["stg_orders"]
    assert stg_table["guid"].startswith("-")
    assert stg_table["attributes"]["qualifiedName"] == "lakehouse_dev.silver.stg_orders"
    assert stg_table["attributes"]["description"] == "Cleaned orders staging model."
    assert stg_table["attributes"]["dbtModelId"] == "model.lakehouse.stg_orders"
    assert stg_table["attributes"]["dbtTags"] == ["silver", "orders"]
    assert stg_table["attributes"]["schema"]["uniqueAttributes"]["qualifiedName"] == "lakehouse_dev.silver"
    assert [c["uniqueAttributes"]["qualifiedName"] for c in stg_table["attributes"]["columns"]] == [
        "lakehouse_dev.silver.stg_orders#order_id",
        "lakehouse_dev.silver.stg_orders#order_total",
    ]
    assert isinstance(stg_table["attributes"]["createTime"], int)
    assert isinstance(stg_table["attributes"]["updateTime"], int)

    fct_table = tables_by_name["fct_orders"]
    assert fct_table["attributes"]["description"] == "dbt model: fct_orders"

    columns_by_fqn = {c["attributes"]["qualifiedName"]: c for c in columns}
    order_total_col = columns_by_fqn["lakehouse_dev.silver.stg_orders#order_total"]
    assert order_total_col["attributes"]["dataType"] == "unknown"
    assert order_total_col["attributes"]["table"] == {
        "typeName": "databricks_table",
        "uniqueAttributes": {"qualifiedName": "lakehouse_dev.silver.stg_orders"},
    }

    process = processes[0]
    assert process["guid"].startswith("-")
    assert process["attributes"]["qualifiedName"] == "dbt://model.lakehouse.fct_orders"
    assert process["attributes"]["name"] == "dbt model: fct_orders"
    assert process["attributes"]["inputs"] == [
        {
            "typeName": "databricks_table",
            "uniqueAttributes": {"qualifiedName": "lakehouse_dev.silver.stg_orders"},
        }
    ]
    assert process["attributes"]["inputs"][0]["uniqueAttributes"]["qualifiedName"] == (
        stg_table["attributes"]["qualifiedName"]
    )
    assert process["attributes"]["outputs"] == [
        {
            "typeName": "databricks_table",
            "uniqueAttributes": {"qualifiedName": "lakehouse_dev.gold.fct_orders"},
        }
    ]


def test_build_atlas_entities_empty_models() -> None:
    assert build_atlas_entities([], databricks_workspace="") == []


def test_build_model_fqn_map() -> None:
    models = [
        DbtModel(
            unique_id="model.lakehouse.stg_orders",
            name="stg_orders",
            schema="silver",
            database="lakehouse_dev",
            fqn="lakehouse_dev.silver.stg_orders",
        ),
        DbtModel(
            unique_id="model.lakehouse.fct_orders",
            name="fct_orders",
            schema="gold",
            database="lakehouse_dev",
            fqn="lakehouse_dev.gold.fct_orders",
        ),
    ]

    assert build_model_fqn_map(models) == {
        "model.lakehouse.stg_orders": "lakehouse_dev.silver.stg_orders",
        "model.lakehouse.fct_orders": "lakehouse_dev.gold.fct_orders",
    }


def test_resolve_upstream_fqns_maps_ids_and_deduplicates() -> None:
    model_fqns = {
        "model.lakehouse.stg_orders": "lakehouse_dev.silver.stg_orders",
        "model.lakehouse.dim_customers": "lakehouse_dev.gold.dim_customers",
    }
    depends_on = [
        "model.lakehouse.stg_orders",
        "model.lakehouse.dim_customers",
        "model.lakehouse.stg_orders",
    ]

    assert resolve_upstream_fqns(depends_on, model_fqns, model_id="model.lakehouse.fct_orders") == [
        "lakehouse_dev.silver.stg_orders",
        "lakehouse_dev.gold.dim_customers",
    ]


def test_resolve_upstream_fqns_skips_unresolved_and_logs_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    model_fqns = {"model.lakehouse.stg_orders": "lakehouse_dev.silver.stg_orders"}
    depends_on = ["model.lakehouse.stg_orders", "model.lakehouse.missing_model"]

    with caplog.at_level(logging.WARNING):
        resolved = resolve_upstream_fqns(depends_on, model_fqns, model_id="model.lakehouse.fct_orders")

    assert resolved == ["lakehouse_dev.silver.stg_orders"]
    assert "model.lakehouse.missing_model" in caplog.text
    assert "model.lakehouse.fct_orders" in caplog.text


def test_extract_models_uses_alias_for_fqn_and_deduplicates_depends_on() -> None:
    manifest = {
        "nodes": {
            "model.azure_lakehouse.stg_orders": {
                "resource_type": "model",
                "name": "stg_orders",
                "alias": "orders_clean",
                "schema": "silver_core",
                "database": "analytics_prod",
            },
            "model.azure_lakehouse.fct_orders": {
                "resource_type": "model",
                "name": "fct_orders",
                "schema": "gold_finance",
                "database": "analytics_prod",
                "depends_on": {
                    "nodes": [
                        "model.azure_lakehouse.stg_orders",
                        "model.azure_lakehouse.stg_orders",
                        "source.azure_lakehouse.raw.orders",
                    ]
                },
            },
        }
    }

    models = {m.name: m for m in extract_models(manifest)}

    assert models["stg_orders"].fqn == "analytics_prod.silver_core.orders_clean"
    assert models["fct_orders"].depends_on == ["model.azure_lakehouse.stg_orders"]


def test_build_atlas_entities_resolves_multi_hop_and_aliased_upstream_fqns() -> None:
    manifest = {
        "nodes": {
            "model.pkg.stg_orders": {
                "resource_type": "model",
                "name": "stg_orders",
                "alias": "orders_clean",
                "schema": "silver",
                "database": "prod_catalog",
            },
            "model.pkg.dim_customers": {
                "resource_type": "model",
                "name": "dim_customers",
                "schema": "gold",
                "database": "prod_catalog",
            },
            "model.pkg.mart_customer_lifetime": {
                "resource_type": "model",
                "name": "mart_customer_lifetime",
                "schema": "gold",
                "database": "prod_catalog",
                "depends_on": {
                    "nodes": [
                        "model.pkg.stg_orders",
                        "model.pkg.dim_customers",
                    ]
                },
            },
        }
    }

    models = extract_models(manifest)
    entities = build_atlas_entities(models, databricks_workspace="")
    processes = [e for e in entities if e["typeName"] == "Process"]

    assert len(processes) == 1
    assert processes[0]["attributes"]["inputs"] == [
        {
            "typeName": "databricks_table",
            "uniqueAttributes": {"qualifiedName": "prod_catalog.silver.orders_clean"},
        },
        {
            "typeName": "databricks_table",
            "uniqueAttributes": {"qualifiedName": "prod_catalog.gold.dim_customers"},
        },
    ]


def test_build_atlas_entities_uses_upstream_fqns_override_and_skips_unresolved_process() -> None:
    fct_orders = DbtModel(
        unique_id="model.lakehouse.fct_orders",
        name="fct_orders",
        schema="gold",
        database="lakehouse_dev",
        fqn="lakehouse_dev.gold.fct_orders",
        depends_on=["model.lakehouse.stg_orders", "model.lakehouse.missing_model"],
    )
    orphan_model = DbtModel(
        unique_id="model.lakehouse.orphan_mart",
        name="orphan_mart",
        schema="gold",
        database="lakehouse_dev",
        fqn="lakehouse_dev.gold.orphan_mart",
        depends_on=["model.lakehouse.missing_model"],
    )

    entities = build_atlas_entities(
        [fct_orders, orphan_model],
        databricks_workspace="",
        upstream_fqns={"model.lakehouse.stg_orders": "lakehouse_dev.silver.stg_orders"},
    )
    processes = {e["attributes"]["qualifiedName"]: e for e in entities if e["typeName"] == "Process"}

    assert list(processes.keys()) == ["dbt://model.lakehouse.fct_orders"]
    assert processes["dbt://model.lakehouse.fct_orders"]["attributes"]["inputs"] == [
        {
            "typeName": "databricks_table",
            "uniqueAttributes": {"qualifiedName": "lakehouse_dev.silver.stg_orders"},
        }
    ]


def test_main_dry_run_skips_purview_push_and_prints_sample(
    manifest_file: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    token_mock = MagicMock()
    push_mock = MagicMock()
    monkeypatch.setattr("purview.lineage_bridge.get_purview_token", token_mock)
    monkeypatch.setattr("purview.lineage_bridge.push_to_purview", push_mock)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "lineage_bridge.py",
            "--manifest",
            str(manifest_file),
            "--purview-endpoint",
            "https://test-purview.purview.azure.com",
            "--dry-run",
        ],
    )

    with pytest.raises(SystemExit) as exc_info:
        main()

    assert exc_info.value.code == 0
    token_mock.assert_not_called()
    push_mock.assert_not_called()

    captured = capsys.readouterr()
    stdout = captured.out
    json_start = 0 if stdout.startswith("[\n") else stdout.index("\n[\n") + 1
    sample_output = json.loads(stdout[json_start:])
    assert isinstance(sample_output, list)
    assert len(sample_output) == 2
    assert sample_output[0]["typeName"] == "databricks_table"
    assert sample_output[1]["typeName"] == "column"


def test_main_missing_manifest_exits_with_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    missing_path = tmp_path / "does_not_exist.json"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "lineage_bridge.py",
            "--manifest",
            str(missing_path),
            "--purview-endpoint",
            "https://test-purview.purview.azure.com",
            "--dry-run",
        ],
    )

    with pytest.raises(SystemExit) as exc_info:
        main()

    assert exc_info.value.code == 1


def test_main_empty_models_exits_cleanly(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    empty_manifest = tmp_path / "empty_manifest.json"
    empty_manifest.write_text(json.dumps({"nodes": {}}), encoding="utf-8")

    token_mock = MagicMock()
    push_mock = MagicMock()
    monkeypatch.setattr("purview.lineage_bridge.get_purview_token", token_mock)
    monkeypatch.setattr("purview.lineage_bridge.push_to_purview", push_mock)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "lineage_bridge.py",
            "--manifest",
            str(empty_manifest),
            "--purview-endpoint",
            "https://test-purview.purview.azure.com",
            "--dry-run",
        ],
    )

    with pytest.raises(SystemExit) as exc_info:
        main()

    assert exc_info.value.code == 0
    token_mock.assert_not_called()
    push_mock.assert_not_called()
