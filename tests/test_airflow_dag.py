"""Unit tests for orchestration.airflow_dags.lakehouse_pipeline.

Validates DAG metadata, schedule, task graph, operator wiring, and CLI command
helpers without requiring an initialized Airflow metadata database (and falls
back to lightweight in-memory Airflow shims when ``apache-airflow`` is not
installed in minimal CI environments).
"""

from __future__ import annotations

import importlib
import shlex
import sys
import types
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import pytest


# ── Lightweight In-Memory Airflow Shims (Fallback When Airflow Is Absent) ────
def _install_airflow_shims() -> dict[str, types.ModuleType]:
    """Build minimal in-memory Airflow DAG/operator shims for DB-free testing."""
    active_dag_stack: list[_StubDAG] = []

    class _StubDAG:
        def __init__(
            self,
            dag_id: str,
            description: str = "",
            default_args: dict[str, Any] | None = None,
            schedule: str | None = None,
            start_date: datetime | None = None,
            catchup: bool = True,
            max_active_runs: int = 16,
            tags: list[str] | None = None,
            **kwargs: Any,
        ) -> None:
            self.dag_id = dag_id
            self.description = description
            self.default_args = dict(default_args or {})
            self.schedule = schedule
            self.schedule_interval = schedule
            self.start_date = start_date
            self.catchup = catchup
            self.max_active_runs = max_active_runs
            self.tags = list(tags or [])
            self.task_dict: dict[str, _StubBaseOperator] = {}

        def __enter__(self) -> _StubDAG:
            active_dag_stack.append(self)
            return self

        def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            active_dag_stack.pop()

        def add_task(self, task: _StubBaseOperator) -> None:
            if task.task_id in self.task_dict:
                raise ValueError(f"Duplicate task_id: {task.task_id}")
            self.task_dict[task.task_id] = task
            task.dag = self

        @property
        def tasks(self) -> list[_StubBaseOperator]:
            return list(self.task_dict.values())

        @property
        def task_ids(self) -> list[str]:
            return list(self.task_dict.keys())

        def get_task(self, task_id: str) -> _StubBaseOperator:
            return self.task_dict[task_id]

        @property
        def roots(self) -> list[_StubBaseOperator]:
            return [t for t in self.tasks if not t.upstream_task_ids]

        @property
        def leaves(self) -> list[_StubBaseOperator]:
            return [t for t in self.tasks if not t.downstream_task_ids]

    class _StubBaseOperator:
        def __init__(self, task_id: str, dag: _StubDAG | None = None, **kwargs: Any) -> None:
            self.task_id = task_id
            self.upstream_task_ids: set[str] = set()
            self.downstream_task_ids: set[str] = set()
            self.dag: _StubDAG | None = None
            target_dag = dag or (active_dag_stack[-1] if active_dag_stack else None)
            if target_dag is not None:
                target_dag.add_task(self)

        def set_downstream(self, other: _StubBaseOperator | list[_StubBaseOperator]) -> None:
            targets = other if isinstance(other, list) else [other]
            for target in targets:
                self.downstream_task_ids.add(target.task_id)
                target.upstream_task_ids.add(self.task_id)

        def set_upstream(self, other: _StubBaseOperator | list[_StubBaseOperator]) -> None:
            sources = other if isinstance(other, list) else [other]
            for source in sources:
                source.set_downstream(self)

        def __rshift__(self, other: _StubBaseOperator | list[_StubBaseOperator]):
            self.set_downstream(other)
            return other

        def __rrshift__(self, other: _StubBaseOperator | list[_StubBaseOperator]):
            self.set_upstream(other)
            return self

        def __lshift__(self, other: _StubBaseOperator | list[_StubBaseOperator]):
            self.set_upstream(other)
            return other

        def __rlshift__(self, other: _StubBaseOperator | list[_StubBaseOperator]):
            self.set_downstream(other)
            return self

    class _StubBashOperator(_StubBaseOperator):
        def __init__(self, task_id: str, bash_command: str, **kwargs: Any) -> None:
            super().__init__(task_id=task_id, **kwargs)
            self.bash_command = bash_command

    class _StubPythonOperator(_StubBaseOperator):
        def __init__(
            self,
            task_id: str,
            python_callable: Callable[..., Any],
            op_args: tuple[Any, ...] = (),
            op_kwargs: dict[str, Any] | None = None,
            **kwargs: Any,
        ) -> None:
            super().__init__(task_id=task_id, **kwargs)
            self.python_callable = python_callable
            self.op_args = op_args
            self.op_kwargs = dict(op_kwargs or {})

    airflow_mod = types.ModuleType("airflow")
    airflow_mod.DAG = _StubDAG  # type: ignore[attr-defined]

    operators_mod = types.ModuleType("airflow.operators")
    bash_mod = types.ModuleType("airflow.operators.bash")
    bash_mod.BashOperator = _StubBashOperator  # type: ignore[attr-defined]
    python_mod = types.ModuleType("airflow.operators.python")
    python_mod.PythonOperator = _StubPythonOperator  # type: ignore[attr-defined]

    return {
        "airflow": airflow_mod,
        "airflow.operators": operators_mod,
        "airflow.operators.bash": bash_mod,
        "airflow.operators.python": python_mod,
    }


def _topological_order(dag: Any) -> list[str]:
    """Compute a topological ordering of task IDs to verify DAG acyclicity."""
    in_degree = {tid: len(task.upstream_task_ids) for tid, task in dag.task_dict.items()}
    queue = deque(sorted(tid for tid, deg in in_degree.items() if deg == 0))
    order: list[str] = []

    while queue:
        current = queue.popleft()
        order.append(current)
        for downstream in sorted(dag.task_dict[current].downstream_task_ids):
            in_degree[downstream] -= 1
            if in_degree[downstream] == 0:
                queue.append(downstream)

    return order


@pytest.fixture(scope="module")
def airflow_dag_module():
    """Import orchestration.airflow_dags.lakehouse_pipeline without an Airflow DB."""
    module_name = "orchestration.airflow_dags.lakehouse_pipeline"
    injected_modules: dict[str, types.ModuleType] = {}

    try:
        import airflow  # noqa: F401
    except ModuleNotFoundError:
        injected_modules = _install_airflow_shims()
        sys.modules.update(injected_modules)

    sys.modules.pop(module_name, None)
    try:
        module = importlib.import_module(module_name)
        yield module
    finally:
        if injected_modules:
            sys.modules.pop(module_name, None)
            for name in injected_modules:
                sys.modules.pop(name, None)


# ── DAG Metadata, Schedule & Exports ──────────────────────────────────────────
def test_dag_metadata_schedule_and_default_args(airflow_dag_module) -> None:
    dag = airflow_dag_module.dag

    assert dag.dag_id == airflow_dag_module.DAG_ID == "azure_lakehouse_daily_pipeline"
    assert dag.description
    assert "Bronze" in dag.description
    assert "Purview" in dag.description

    schedule = getattr(dag, "schedule", getattr(dag, "schedule_interval", None))
    assert schedule == airflow_dag_module.DAILY_SCHEDULE == "0 3 * * *"

    assert dag.start_date == datetime(2024, 1, 1, tzinfo=timezone.utc)
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert set(dag.tags) == {"lakehouse", "bronze", "dbt", "purview", "legacy-compat"}

    assert dag.default_args == {
        "owner": "data-engineering",
        "depends_on_past": False,
        "email_on_failure": False,
        "email_on_retry": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    }


def test_module_exports_and_repo_paths(airflow_dag_module) -> None:
    expected_exports = {
        "BRONZE_TABLES",
        "DAG_ID",
        "DAILY_SCHEDULE",
        "DBT_MANIFEST_PATH",
        "DBT_PROJECT_DIR",
        "DBT_RUN_RESULTS_PATH",
        "DEFAULT_ARGS",
        "PURVIEW_BRIDGE_PATH",
        "REPO_ROOT",
        "build_dbt_command",
        "build_purview_sync_command",
        "check_bronze_freshness",
        "dag",
        "dbt_deps",
        "dbt_run_gold",
        "dbt_run_silver",
        "dbt_seed",
        "dbt_snapshot",
        "dbt_test",
        "feature_store_handoff",
        "purview_lineage_sync",
        "resolve_dbt_profiles_dir",
        "trigger_feature_store_handoff",
        "verify_bronze_tables",
        "verify_bronze_tables_task",
    }
    assert set(airflow_dag_module.__all__) == expected_exports

    assert airflow_dag_module.DBT_PROJECT_DIR == airflow_dag_module.REPO_ROOT / "dbt_project"
    assert airflow_dag_module.DBT_PROJECT_DIR.is_dir()
    assert airflow_dag_module.PURVIEW_BRIDGE_PATH == airflow_dag_module.REPO_ROOT / "purview" / "lineage_bridge.py"
    assert airflow_dag_module.PURVIEW_BRIDGE_PATH.is_file()
    assert airflow_dag_module.DBT_MANIFEST_PATH == airflow_dag_module.DBT_PROJECT_DIR / "target" / "manifest.json"
    assert airflow_dag_module.DBT_RUN_RESULTS_PATH == airflow_dag_module.DBT_PROJECT_DIR / "target" / "run_results.json"


# ── DAG Structure & Task Dependencies ─────────────────────────────────────────
EXPECTED_GRAPH: dict[str, tuple[set[str], set[str]]] = {
    "verify_bronze_tables": (set(), {"dbt_deps"}),
    "dbt_deps": ({"verify_bronze_tables"}, {"check_bronze_freshness"}),
    "check_bronze_freshness": ({"dbt_deps"}, {"dbt_seed"}),
    "dbt_seed": ({"check_bronze_freshness"}, {"dbt_run_silver"}),
    "dbt_run_silver": ({"dbt_seed"}, {"dbt_snapshot", "dbt_run_gold"}),
    "dbt_snapshot": ({"dbt_run_silver"}, {"dbt_test"}),
    "dbt_run_gold": ({"dbt_run_silver"}, {"dbt_test"}),
    "dbt_test": ({"dbt_snapshot", "dbt_run_gold"}, {"purview_lineage_sync", "feature_store_handoff"}),
    "purview_lineage_sync": ({"dbt_test"}, set()),
    "feature_store_handoff": ({"dbt_test"}, set()),
}


def test_dag_task_inventory_roots_leaves_and_acyclicity(airflow_dag_module) -> None:
    dag = airflow_dag_module.dag

    assert set(dag.task_ids) == set(EXPECTED_GRAPH.keys())
    assert len(dag.tasks) == len(EXPECTED_GRAPH)

    assert {t.task_id for t in dag.roots} == {"verify_bronze_tables"}
    assert {t.task_id for t in dag.leaves} == {"purview_lineage_sync", "feature_store_handoff"}

    topo_order = _topological_order(dag)
    assert len(topo_order) == len(EXPECTED_GRAPH), "DAG must be acyclic"
    assert topo_order[0] == "verify_bronze_tables"
    assert topo_order.index("dbt_run_silver") < topo_order.index("dbt_snapshot")
    assert topo_order.index("dbt_run_silver") < topo_order.index("dbt_run_gold")
    assert topo_order.index("dbt_snapshot") < topo_order.index("dbt_test")
    assert topo_order.index("dbt_run_gold") < topo_order.index("dbt_test")
    assert topo_order.index("dbt_test") < topo_order.index("purview_lineage_sync")
    assert topo_order.index("dbt_test") < topo_order.index("feature_store_handoff")


@pytest.mark.parametrize(
    ("task_id", "expected_upstreams", "expected_downstreams"),
    [(tid, up, down) for tid, (up, down) in EXPECTED_GRAPH.items()],
)
def test_task_dependencies_match_expected_graph(
    airflow_dag_module,
    task_id: str,
    expected_upstreams: set[str],
    expected_downstreams: set[str],
) -> None:
    task = airflow_dag_module.dag.get_task(task_id)

    assert set(task.upstream_task_ids) == expected_upstreams
    assert set(task.downstream_task_ids) == expected_downstreams


# ── Operator Configuration & Commands ─────────────────────────────────────────
def test_python_operator_tasks_wire_expected_callables(airflow_dag_module) -> None:
    verify_task = airflow_dag_module.dag.get_task("verify_bronze_tables")
    handoff_task = airflow_dag_module.dag.get_task("feature_store_handoff")

    assert verify_task.python_callable is airflow_dag_module.verify_bronze_tables
    assert handoff_task.python_callable is airflow_dag_module.trigger_feature_store_handoff


@pytest.mark.parametrize(
    ("task_id", "expected_tokens", "expect_target"),
    [
        ("dbt_deps", ["dbt", "deps"], False),
        ("check_bronze_freshness", ["dbt", "source", "freshness"], True),
        ("dbt_seed", ["dbt", "seed"], True),
        ("dbt_run_silver", ["dbt", "run", "--select", "silver"], True),
        ("dbt_snapshot", ["dbt", "snapshot"], True),
        ("dbt_run_gold", ["dbt", "run", "--select", "gold"], True),
        ("dbt_test", ["dbt", "test"], True),
    ],
)
def test_dbt_bash_operator_commands(
    airflow_dag_module,
    task_id: str,
    expected_tokens: list[str],
    expect_target: bool,
) -> None:
    task = airflow_dag_module.dag.get_task(task_id)
    tokens = shlex.split(task.bash_command)

    for token in expected_tokens:
        assert token in tokens
    assert "--project-dir" in tokens
    assert "--profiles-dir" in tokens
    assert ("--target" in tokens) is expect_target


def test_purview_lineage_sync_bash_command(airflow_dag_module) -> None:
    task = airflow_dag_module.dag.get_task("purview_lineage_sync")
    tokens = shlex.split(task.bash_command)

    assert str(airflow_dag_module.PURVIEW_BRIDGE_PATH) in tokens
    assert "--manifest" in tokens
    assert str(airflow_dag_module.DBT_MANIFEST_PATH) in tokens
    assert "--purview-endpoint" in tokens
    assert "--run-results" in tokens
    assert str(airflow_dag_module.DBT_RUN_RESULTS_PATH) in tokens


# ── Helper Function Unit Tests ────────────────────────────────────────────────
def test_resolve_dbt_profiles_dir_precedence(
    airflow_dag_module,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_dir = tmp_path / "project"
    project_dir.mkdir()
    home_dir = tmp_path / "home"
    home_dir.mkdir()

    # 3. Fallback to project_dir when neither DBT_PROFILES_DIR nor ~/.dbt/profiles.yml exists
    monkeypatch.delenv("DBT_PROFILES_DIR", raising=False)
    assert airflow_dag_module.resolve_dbt_profiles_dir(project_dir=project_dir, home_dir=home_dir) == project_dir

    # 2. ~/.dbt when ~/.dbt/profiles.yml exists
    user_dbt_dir = home_dir / ".dbt"
    user_dbt_dir.mkdir()
    (user_dbt_dir / "profiles.yml").write_text("azure_lakehouse: {}", encoding="utf-8")
    assert airflow_dag_module.resolve_dbt_profiles_dir(project_dir=project_dir, home_dir=home_dir) == user_dbt_dir

    # 1. DBT_PROFILES_DIR takes highest precedence
    custom_dir = tmp_path / "custom_profiles"
    monkeypatch.setenv("DBT_PROFILES_DIR", str(custom_dir))
    assert airflow_dag_module.resolve_dbt_profiles_dir(project_dir=project_dir, home_dir=home_dir) == custom_dir


def test_build_dbt_command_options_and_target_resolution(
    airflow_dag_module,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_dir = tmp_path / "my dbt project"
    profiles_dir = tmp_path / "my profiles"

    # deps never appends --target
    deps_cmd = airflow_dag_module.build_dbt_command(
        "deps",
        project_dir=project_dir,
        profiles_dir=profiles_dir,
        target="prod",
    )
    assert "--target" not in deps_cmd
    assert shlex.split(deps_cmd) == [
        "dbt",
        "deps",
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(profiles_dir),
    ]

    # Explicit target + select
    run_cmd = airflow_dag_module.build_dbt_command(
        "run",
        select="silver",
        project_dir=project_dir,
        profiles_dir=profiles_dir,
        target="local",
    )
    assert shlex.split(run_cmd) == [
        "dbt",
        "run",
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(profiles_dir),
        "--target",
        "local",
        "--select",
        "silver",
    ]

    # Env var target
    monkeypatch.setenv("DBT_TARGET", "prod")
    env_cmd = airflow_dag_module.build_dbt_command(
        "test",
        project_dir=project_dir,
        profiles_dir=profiles_dir,
    )
    assert shlex.split(env_cmd)[-2:] == ["--target", "prod"]

    # Shell fallback when DBT_TARGET is unset
    monkeypatch.delenv("DBT_TARGET", raising=False)
    fallback_cmd = airflow_dag_module.build_dbt_command(
        "source freshness",
        project_dir=project_dir,
        profiles_dir=profiles_dir,
    )
    assert '"${DBT_TARGET:-dev}"' in fallback_cmd


def test_build_purview_sync_command_options(
    airflow_dag_module,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest = tmp_path / "manifest.json"
    run_results = tmp_path / "run_results.json"

    # Explicit arguments including workspace and dry-run
    cmd = airflow_dag_module.build_purview_sync_command(
        manifest_path=manifest,
        run_results_path=run_results,
        purview_endpoint="https://lakehouse.purview.azure.com",
        databricks_workspace="https://adb-123.azuredatabricks.net",
        dry_run=True,
    )
    tokens = shlex.split(cmd)
    assert tokens[0] == sys.executable
    assert tokens[1] == str(airflow_dag_module.PURVIEW_BRIDGE_PATH)
    assert "--manifest" in tokens and str(manifest) in tokens
    assert "--purview-endpoint" in tokens and "https://lakehouse.purview.azure.com" in tokens
    assert "--run-results" in tokens and str(run_results) in tokens
    assert "--databricks-workspace" in tokens and "https://adb-123.azuredatabricks.net" in tokens
    assert "--dry-run" in tokens

    # Fallback to shell variable when env vars are unset and run_results_path is omitted
    monkeypatch.delenv("PURVIEW_ENDPOINT", raising=False)
    monkeypatch.delenv("DATABRICKS_HOST", raising=False)
    minimal_cmd = airflow_dag_module.build_purview_sync_command(
        manifest_path=manifest,
        run_results_path=None,
    )
    assert '"${PURVIEW_ENDPOINT:-}"' in minimal_cmd
    assert "--run-results" not in minimal_cmd
    assert "--databricks-workspace" not in minimal_cmd
    assert "--dry-run" not in minimal_cmd


def test_verify_bronze_tables_callable_returns_all_expected_tables(airflow_dag_module) -> None:
    result = airflow_dag_module.verify_bronze_tables()

    assert set(result.keys()) == set(airflow_dag_module.BRONZE_TABLES)
    assert len(result) == 4
    for status in result.values():
        assert status == {"status": "verified", "format": "Delta"}


def test_trigger_feature_store_handoff_callable_defaults_and_overrides(airflow_dag_module) -> None:
    default_res = airflow_dag_module.trigger_feature_store_handoff()
    assert default_res == {
        "source_table": "main.gold.mart_customer_lifetime",
        "kafka_topic": "feature-store.customer-features",
        "status": "triggered",
    }

    custom_res = airflow_dag_module.trigger_feature_store_handoff(
        source_table="main.gold.fct_orders",
        kafka_topic="feature-store.order-features",
    )
    assert custom_res == {
        "source_table": "main.gold.fct_orders",
        "kafka_topic": "feature-store.order-features",
        "status": "triggered",
    }
