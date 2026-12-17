"""Unit tests for purview.lineage_bridge."""

import json
import logging
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import requests

from purview.lineage_bridge import (
    DbtModel,
    build_atlas_entities,
    build_model_fqn_map,
    enrich_models_with_run_results,
    extract_models,
    extract_run_results,
    main,
    push_to_purview,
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


@pytest.fixture
def sample_run_results() -> dict:
    """Return a realistic dbt run_results.json fixture."""
    return {
        "metadata": {
            "generated_at": "2026-12-01T10:20:00Z",
            "invocation_id": "inv-001",
        },
        "results": [
            {
                "unique_id": "model.lakehouse.stg_orders",
                "status": "success",
                "execution_time": 1.25,
                "message": "OK",
                "adapter_response": {"rows_affected": 1500},
                "timing": [
                    {
                        "name": "compile",
                        "started_at": "2026-12-01T10:19:58Z",
                        "completed_at": "2026-12-01T10:19:58.500Z",
                    },
                    {
                        "name": "execute",
                        "started_at": "2026-12-01T10:19:58.500Z",
                        "completed_at": "2026-12-01T10:19:59.750Z",
                    },
                ],
            },
            {
                "unique_id": "model.lakehouse.fct_orders",
                "status": "error",
                "execution_time": 0.42,
                "message": "Database Error in model fct_orders",
                "adapter_response": {},
                "timing": [],
            },
            {
                "unique_id": "test.lakehouse.not_null_stg_orders_order_id",
                "status": "pass",
                "execution_time": 0.1,
            },
        ],
    }


def _make_response(
    status_code: int,
    payload: dict | None = None,
    headers: dict | None = None,
    text: str = "",
) -> MagicMock:
    response = MagicMock(spec=requests.Response)
    response.status_code = status_code
    response.headers = headers or {}
    response.text = text
    response.json.return_value = payload or {}
    if status_code >= 400:
        response.raise_for_status.side_effect = requests.exceptions.HTTPError(
            f"{status_code} Error", response=response
        )
    else:
        response.raise_for_status.return_value = None
    return response


def test_extract_run_results_parses_statuses_and_timings(sample_run_results: dict) -> None:
    indexed = extract_run_results(sample_run_results)

    assert indexed["model.lakehouse.stg_orders"] == {
        "status": "success",
        "execution_time": 1.25,
        "completed_at": "2026-12-01T10:19:59.750Z",
        "message": "OK",
        "rows_affected": 1500,
    }
    assert indexed["model.lakehouse.fct_orders"] == {
        "status": "error",
        "execution_time": 0.42,
        "completed_at": "2026-12-01T10:20:00Z",
        "message": "Database Error in model fct_orders",
        "rows_affected": None,
    }


def test_extract_run_results_handles_invalid_and_empty_inputs() -> None:
    assert extract_run_results({}) == {}
    assert extract_run_results({"results": ["bad", {"status": "success"}]}) == {}
    parsed = extract_run_results(
        {
            "results": [
                {
                    "unique_id": "model.pkg.a",
                    "execution_time": True,
                    "adapter_response": {"rows_affected": False},
                    "timing": [{"name": "compile", "completed_at": "2026-12-01T09:00:00Z"}],
                }
            ]
        }
    )
    assert parsed["model.pkg.a"] == {
        "status": "unknown",
        "execution_time": None,
        "completed_at": "2026-12-01T09:00:00Z",
        "message": "",
        "rows_affected": None,
    }


def test_enrich_models_with_run_results_and_build_atlas_entities(
    sample_manifest: dict,
    sample_run_results: dict,
) -> None:
    models = extract_models(sample_manifest)
    enrich_models_with_run_results(models, sample_run_results)

    entities = build_atlas_entities(models, databricks_workspace="")
    tables = {e["attributes"]["name"]: e["attributes"] for e in entities if e["typeName"] == "databricks_table"}
    processes = {e["attributes"]["qualifiedName"]: e["attributes"] for e in entities if e["typeName"] == "Process"}

    stg_attrs = tables["stg_orders"]
    assert stg_attrs["dbtLastRunStatus"] == "success"
    assert stg_attrs["dbtExecutionTimeSeconds"] == 1.25
    assert stg_attrs["dbtLastRunAt"] == "2026-12-01T10:19:59.750Z"
    assert stg_attrs["dbtRowsAffected"] == 1500

    fct_attrs = tables["fct_orders"]
    assert fct_attrs["dbtLastRunStatus"] == "error"
    assert fct_attrs["dbtExecutionTimeSeconds"] == 0.42
    assert fct_attrs["dbtLastRunAt"] == "2026-12-01T10:20:00Z"
    assert "dbtRowsAffected" not in fct_attrs

    proc_attrs = processes["dbt://model.lakehouse.fct_orders"]
    assert proc_attrs["dbtRunStatus"] == "error"
    assert proc_attrs["dbtExecutionTimeSeconds"] == 0.42
    assert proc_attrs["dbtLastRunAt"] == "2026-12-01T10:20:00Z"
    assert proc_attrs["dbtRunMessage"] == "Database Error in model fct_orders"


def test_build_atlas_entities_accepts_run_results_directly(
    sample_manifest: dict,
    sample_run_results: dict,
) -> None:
    models = extract_models(sample_manifest)
    entities = build_atlas_entities(models, databricks_workspace="", run_results=sample_run_results)
    tables = {e["attributes"]["name"]: e["attributes"] for e in entities if e["typeName"] == "databricks_table"}

    assert tables["stg_orders"]["dbtLastRunStatus"] == "success"
    assert tables["fct_orders"]["dbtLastRunStatus"] == "error"


def test_enrich_models_with_empty_run_results_logs_warning(
    sample_manifest: dict,
    caplog: pytest.LogCaptureFixture,
) -> None:
    models = extract_models(sample_manifest)
    with caplog.at_level(logging.WARNING):
        enrich_models_with_run_results(models, {})

    assert "skipping status enrichment" in caplog.text
    assert all(m.run_status is None for m in models)


def test_push_to_purview_succeeds_without_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    post_mock = MagicMock(return_value=_make_response(200, {"guidAssignments": {"-1": "guid-1"}}))
    sleep_mock = MagicMock()
    monkeypatch.setattr("purview.lineage_bridge.requests.post", post_mock)
    monkeypatch.setattr("purview.lineage_bridge.time.sleep", sleep_mock)

    result = push_to_purview([{"typeName": "databricks_table"}], "https://test.purview.azure.com", "tok")

    assert result == {"guidAssignments": {"-1": "guid-1"}}
    assert post_mock.call_count == 1
    sleep_mock.assert_not_called()


def test_push_to_purview_retries_transient_http_with_exponential_backoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    responses = [
        _make_response(503, text="Service Unavailable"),
        _make_response(429, headers={"Retry-After": "not-a-number"}, text="Rate limited"),
        _make_response(201, {"guidAssignments": {"-1": "guid-1"}}),
    ]
    post_mock = MagicMock(side_effect=responses)
    sleep_mock = MagicMock()
    monkeypatch.setattr("purview.lineage_bridge.requests.post", post_mock)
    monkeypatch.setattr("purview.lineage_bridge.time.sleep", sleep_mock)

    result = push_to_purview(
        [{"typeName": "databricks_table"}],
        "https://test.purview.azure.com",
        "tok",
        max_retries=3,
        backoff_seconds=1.5,
    )

    assert result == {"guidAssignments": {"-1": "guid-1"}}
    assert post_mock.call_count == 3
    assert [call.args[0] for call in sleep_mock.call_args_list] == [1.5, 3.0]


def test_push_to_purview_respects_retry_after_header(monkeypatch: pytest.MonkeyPatch) -> None:
    responses = [
        _make_response(429, headers={"Retry-After": "5"}, text="Too Many Requests"),
        _make_response(200, {"guidAssignments": {}}),
    ]
    post_mock = MagicMock(side_effect=responses)
    sleep_mock = MagicMock()
    monkeypatch.setattr("purview.lineage_bridge.requests.post", post_mock)
    monkeypatch.setattr("purview.lineage_bridge.time.sleep", sleep_mock)

    push_to_purview(
        [{"typeName": "databricks_table"}],
        "https://test.purview.azure.com",
        "tok",
        max_retries=2,
        backoff_seconds=1.0,
    )

    sleep_mock.assert_called_once_with(5.0)


def test_push_to_purview_retries_timeout_and_raises_when_exhausted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    post_mock = MagicMock(
        side_effect=[
            requests.exceptions.Timeout("timed out"),
            requests.exceptions.ConnectionError("connection reset"),
            requests.exceptions.Timeout("still timed out"),
        ]
    )
    sleep_mock = MagicMock()
    monkeypatch.setattr("purview.lineage_bridge.requests.post", post_mock)
    monkeypatch.setattr("purview.lineage_bridge.time.sleep", sleep_mock)

    with pytest.raises(requests.exceptions.Timeout):
        push_to_purview(
            [{"typeName": "databricks_table"}],
            "https://test.purview.azure.com",
            "tok",
            max_retries=2,
            backoff_seconds=0.5,
        )

    assert post_mock.call_count == 3
    assert [call.args[0] for call in sleep_mock.call_args_list] == [0.5, 1.0]


def test_push_to_purview_fails_immediately_on_non_retryable_status(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    post_mock = MagicMock(return_value=_make_response(403, text="Forbidden"))
    sleep_mock = MagicMock()
    monkeypatch.setattr("purview.lineage_bridge.requests.post", post_mock)
    monkeypatch.setattr("purview.lineage_bridge.time.sleep", sleep_mock)

    with pytest.raises(requests.exceptions.HTTPError):
        push_to_purview(
            [{"typeName": "databricks_table"}],
            "https://test.purview.azure.com",
            "tok",
            max_retries=3,
            backoff_seconds=1.0,
        )

    assert post_mock.call_count == 1
    sleep_mock.assert_not_called()


def test_push_to_purview_raises_after_exhausting_retryable_status(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    post_mock = MagicMock(side_effect=[_make_response(503), _make_response(503), _make_response(503)])
    sleep_mock = MagicMock()
    monkeypatch.setattr("purview.lineage_bridge.requests.post", post_mock)
    monkeypatch.setattr("purview.lineage_bridge.time.sleep", sleep_mock)

    with pytest.raises(requests.exceptions.HTTPError):
        push_to_purview(
            [{"typeName": "databricks_table"}],
            "https://test.purview.azure.com",
            "tok",
            max_retries=2,
            backoff_seconds=1.0,
        )

    assert post_mock.call_count == 3
    assert [call.args[0] for call in sleep_mock.call_args_list] == [1.0, 2.0]


def test_push_to_purview_validates_retry_arguments() -> None:
    with pytest.raises(ValueError, match="max_retries"):
        push_to_purview([], "https://test.purview.azure.com", "tok", max_retries=-1)
    with pytest.raises(ValueError, match="backoff_seconds"):
        push_to_purview([], "https://test.purview.azure.com", "tok", backoff_seconds=-0.5)


def test_main_enriches_entities_with_run_results_on_dry_run(
    manifest_file: Path,
    tmp_path: Path,
    sample_run_results: dict,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    run_results_file = tmp_path / "run_results.json"
    run_results_file.write_text(json.dumps(sample_run_results), encoding="utf-8")

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "lineage_bridge.py",
            "--manifest",
            str(manifest_file),
            "--run-results",
            str(run_results_file),
            "--purview-endpoint",
            "https://test-purview.purview.azure.com",
            "--dry-run",
        ],
    )

    with pytest.raises(SystemExit) as exc_info:
        main()

    assert exc_info.value.code == 0
    stdout = capsys.readouterr().out
    json_start = 0 if stdout.startswith("[\n") else stdout.index("\n[\n") + 1
    sample_output = json.loads(stdout[json_start:])
    assert sample_output[0]["attributes"]["dbtLastRunStatus"] == "success"
    assert sample_output[0]["attributes"]["dbtExecutionTimeSeconds"] == 1.25
    assert sample_output[0]["attributes"]["dbtRowsAffected"] == 1500


def test_main_missing_run_results_exits_with_error(
    manifest_file: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    missing_run_results = tmp_path / "missing_run_results.json"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "lineage_bridge.py",
            "--manifest",
            str(manifest_file),
            "--run-results",
            str(missing_run_results),
            "--purview-endpoint",
            "https://test-purview.purview.azure.com",
            "--dry-run",
        ],
    )

    with pytest.raises(SystemExit) as exc_info:
        main()

    assert exc_info.value.code == 1


def test_main_passes_retry_options_to_push_to_purview(
    manifest_file: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    token_mock = MagicMock(return_value="test-token")
    push_mock = MagicMock(return_value={"guidAssignments": {}})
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
            "--max-retries",
            "5",
            "--backoff-seconds",
            "2.5",
        ],
    )

    result = main()

    assert result == {"guidAssignments": {}}
    token_mock.assert_called_once_with("https://test-purview.purview.azure.com")
    push_mock.assert_called_once()
    assert push_mock.call_args.kwargs == {"max_retries": 5, "backoff_seconds": 2.5}
