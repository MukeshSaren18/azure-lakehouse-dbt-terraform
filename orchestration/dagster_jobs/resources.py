"""
Dagster Resource Configurations — Azure Lakehouse Platform
──────────────────────────────────────────────────────────
Centralises dbt CLI, dbt Project, and Azure Databricks resource definitions
used across Dagster assets, jobs, and schedules.

Environment Variables:
    DBT_TARGET              dbt profile target ("dev", "prod", or "local")
    DBT_PROFILES_DIR        Optional override directory containing profiles.yml
    DATABRICKS_HOST         Azure Databricks workspace URL (dev / CI)
    DATABRICKS_TOKEN        Azure Databricks authentication token (dev / CI)
    DATABRICKS_PROD_HOST    Azure Databricks workspace URL (prod)
    DATABRICKS_PROD_TOKEN   Azure Databricks authentication token (prod)
"""

import os
from pathlib import Path
from typing import Any, Optional

from dagster import EnvVar
from dagster_databricks import DatabricksClientResource
from dagster_dbt import DbtCliResource, DbtProject

# ── Project & Profile Paths ───────────────────────────────────────────────────
REPO_ROOT = Path(__file__).resolve().parent.parent.parent
DBT_PROJECT_DIR = REPO_ROOT / "dbt_project"


def resolve_dbt_profiles_dir(
    project_dir: Path = DBT_PROJECT_DIR,
    home_dir: Optional[Path] = None,
) -> Path:
    """Resolve the dbt profiles directory.

    Precedence:
      1. ``DBT_PROFILES_DIR`` environment variable, if set.
      2. ``~/.dbt`` when a user-level ``profiles.yml`` exists.
      3. The repository's ``dbt_project/`` directory (which ships ``profiles.yml``).
    """
    env_profiles_dir = os.environ.get("DBT_PROFILES_DIR")
    if env_profiles_dir:
        return Path(env_profiles_dir).expanduser()

    user_profiles_dir = (home_dir or Path.home()) / ".dbt"
    if (user_profiles_dir / "profiles.yml").exists():
        return user_profiles_dir

    return project_dir


DBT_PROFILES_DIR = resolve_dbt_profiles_dir()

# ── dbt Project Reference ─────────────────────────────────────────────────────
dbt_project = DbtProject(
    project_dir=DBT_PROJECT_DIR,
    packaged_project_dir=DBT_PROJECT_DIR,
)


# ── Resource Builders ─────────────────────────────────────────────────────────
def build_dbt_resource(
    project_dir: Path = DBT_PROJECT_DIR,
    profiles_dir: Path = DBT_PROFILES_DIR,
    target: Optional[str] = None,
) -> DbtCliResource:
    """Create a configured ``DbtCliResource`` for executing dbt commands."""
    resolved_target = target if target is not None else os.environ.get("DBT_TARGET")
    kwargs: dict[str, Any] = {
        "project_dir": str(project_dir),
        "profiles_dir": str(profiles_dir),
    }
    if resolved_target:
        kwargs["target"] = resolved_target
    return DbtCliResource(**kwargs)


def build_databricks_resource(
    environment: Optional[str] = None,
) -> DatabricksClientResource:
    """Create a ``DatabricksClientResource`` backed by lazy Dagster ``EnvVar``s."""
    resolved_env = (environment or os.environ.get("DBT_TARGET", "dev")).lower()
    if resolved_env == "prod":
        return DatabricksClientResource(
            host=EnvVar("DATABRICKS_PROD_HOST"),
            token=EnvVar("DATABRICKS_PROD_TOKEN"),
        )
    return DatabricksClientResource(
        host=EnvVar("DATABRICKS_HOST"),
        token=EnvVar("DATABRICKS_TOKEN"),
    )


def get_resources(environment: Optional[str] = None) -> dict[str, Any]:
    """Return the Dagster resource mapping for the requested environment."""
    return {
        "dbt": build_dbt_resource(target=environment),
        "databricks": build_databricks_resource(environment=environment),
    }


dbt_resource = build_dbt_resource()
databricks_resource = build_databricks_resource()
RESOURCES: dict[str, Any] = {
    "dbt": dbt_resource,
    "databricks": databricks_resource,
}
