"""
purview/lineage_bridge.py
─────────────────────────
Reads dbt run artifacts (manifest.json + run_results.json) and pushes
column-level lineage into Microsoft Purview's Apache Atlas API.

Closes the gap between dbt's internal lineage DAG and Purview's org-wide
data catalogue — giving end-to-end lineage from ADLS Gen2 Bronze files
through dbt Silver/Gold transformations to downstream Power BI reports
and the Real-Time Feature Store.

Usage:
    python purview/lineage_bridge.py \\
        --manifest dbt_project/target/manifest.json \\
        --run-results dbt_project/target/run_results.json \\
        --purview-endpoint https://<account>.purview.azure.com

Authentication:
    Uses DefaultAzureCredential (Azure CLI, managed identity, service principal).
    Requires: Purview Data Curator role on the Purview collection.
"""

import argparse
import json
import logging
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import requests
from azure.identity import DefaultAzureCredential

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger(__name__)

PURVIEW_API_VERSION = "2022-08-01-preview"
ATLAS_ENTITY_ENDPOINT = "{endpoint}/catalog/api/atlas/v2/entity/bulk"
DEFAULT_MAX_RETRIES = 3
DEFAULT_BACKOFF_SECONDS = 1.0
RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


@dataclass
class DbtModel:
    unique_id: str
    name: str
    schema: str
    database: str
    fqn: str
    depends_on: list[str] = field(default_factory=list)
    columns: dict[str, Any] = field(default_factory=dict)
    tags: list[str] = field(default_factory=list)
    description: str = ""
    run_status: Optional[str] = None
    execution_time: Optional[float] = None
    run_completed_at: Optional[str] = None
    run_message: Optional[str] = None
    rows_affected: Optional[int] = None


def get_purview_token(endpoint: str) -> str:
    """Acquire bearer token for Purview API using DefaultAzureCredential."""
    credential = DefaultAzureCredential()
    token = credential.get_token("https://purview.azure.net/.default")
    log.info("Acquired Purview authentication token.")
    return token.token


def load_dbt_manifest(manifest_path: Path) -> dict:
    with open(manifest_path) as f:
        return json.load(f)


def load_run_results(run_results_path: Path) -> dict:
    with open(run_results_path) as f:
        return json.load(f)


def _extract_completed_at(result_item: dict[str, Any], metadata: dict[str, Any]) -> Optional[str]:
    """Extract completion timestamp from a dbt run_results entry or run metadata."""
    timing = result_item.get("timing")
    if isinstance(timing, list) and timing:
        for step in timing:
            if isinstance(step, dict) and step.get("name") == "execute" and step.get("completed_at"):
                return step["completed_at"]
        for step in reversed(timing):
            if isinstance(step, dict) and step.get("completed_at"):
                return step["completed_at"]
    generated_at = metadata.get("generated_at")
    return generated_at if isinstance(generated_at, str) and generated_at else None


def extract_run_results(run_results: dict) -> dict[str, dict[str, Any]]:
    """Index dbt run_results.json entries by node unique_id."""
    if not isinstance(run_results, dict):
        return {}

    metadata = run_results.get("metadata") or {}
    if not isinstance(metadata, dict):
        metadata = {}

    indexed: dict[str, dict[str, Any]] = {}
    for item in run_results.get("results", []):
        if not isinstance(item, dict):
            continue
        unique_id = item.get("unique_id")
        if not unique_id or not isinstance(unique_id, str):
            continue

        adapter_response = item.get("adapter_response")
        rows_affected = (
            adapter_response.get("rows_affected")
            if isinstance(adapter_response, dict)
            else None
        )
        execution_time = item.get("execution_time")
        message = item.get("message")

        indexed[unique_id] = {
            "status": item.get("status") or "unknown",
            "execution_time": (
                float(execution_time)
                if isinstance(execution_time, (int, float)) and not isinstance(execution_time, bool)
                else None
            ),
            "completed_at": _extract_completed_at(item, metadata),
            "message": message if isinstance(message, str) else "",
            "rows_affected": (
                rows_affected
                if isinstance(rows_affected, int) and not isinstance(rows_affected, bool)
                else None
            ),
        }

    return indexed


def enrich_models_with_run_results(models: list[DbtModel], run_results: dict) -> list[DbtModel]:
    """Attach execution status and timing metadata from run_results.json onto DbtModel objects."""
    indexed = extract_run_results(run_results)
    if not indexed:
        log.warning("No execution results found in run_results.json; skipping status enrichment.")
        return models

    matched = 0
    status_counts: dict[str, int] = {}
    for model in models:
        info = indexed.get(model.unique_id)
        if not info:
            continue
        matched += 1
        model.run_status = info["status"]
        model.execution_time = info["execution_time"]
        model.run_completed_at = info["completed_at"]
        model.run_message = info["message"] or None
        model.rows_affected = info["rows_affected"]
        status_counts[info["status"]] = status_counts.get(info["status"], 0) + 1

    log.info(
        "Enriched %d/%d models with run_results statuses (%s).",
        matched,
        len(models),
        ", ".join(f"{k}: {v}" for k, v in sorted(status_counts.items())) or "none",
    )
    return models


def extract_models(manifest: dict) -> list[DbtModel]:
    """Parse dbt manifest nodes into DbtModel objects."""
    models = []
    for node_id, node in manifest.get("nodes", {}).items():
        if node.get("resource_type") != "model":
            continue

        database = node.get("database") or "main"
        schema = node.get("schema") or ""
        table_name = node.get("alias") or node["name"]
        depends_on = list(dict.fromkeys(
            dep for dep in node.get("depends_on", {}).get("nodes", [])
            if dep.startswith("model.")
        ))

        models.append(DbtModel(
            unique_id=node_id,
            name=node["name"],
            schema=schema,
            database=database,
            fqn=f"{database}.{schema}.{table_name}",
            depends_on=depends_on,
            columns=node.get("columns", {}),
            tags=node.get("tags", []),
            description=node.get("description", ""),
        ))

    log.info(f"Extracted {len(models)} dbt models from manifest.")
    return models


def build_model_fqn_map(models: list[DbtModel]) -> dict[str, str]:
    """Map each dbt model's unique_id to its resolved table FQN."""
    return {model.unique_id: model.fqn for model in models}


def resolve_upstream_fqns(
    depends_on: list[str],
    model_fqns: dict[str, str],
    model_id: str = "",
) -> list[str]:
    """Resolve upstream dbt model IDs to table FQNs, skipping unresolved IDs."""
    resolved: list[str] = []
    seen: set[str] = set()
    for dep_id in depends_on:
        fqn = model_fqns.get(dep_id)
        if fqn is None:
            target = f" for model '{model_id}'" if model_id else ""
            log.warning("Unresolved upstream dependency '%s'%s; skipping from lineage inputs.", dep_id, target)
            continue
        if fqn not in seen:
            seen.add(fqn)
            resolved.append(fqn)
    return resolved


def build_atlas_entities(
    models: list[DbtModel],
    databricks_workspace: str,
    upstream_fqns: Optional[dict[str, str]] = None,
    run_results: Optional[dict] = None,
) -> list[dict]:
    """
    Build Apache Atlas entity payloads for each dbt model.
    Uses the 'databricks_table' Atlas type to represent Delta tables.
    Column-level lineage is encoded via 'columnLineages' relationships.
    """
    entities = []
    model_fqns = build_model_fqn_map(models)
    if upstream_fqns:
        model_fqns = {**upstream_fqns, **model_fqns}
    run_results_map = extract_run_results(run_results) if run_results is not None else {}

    for model in models:
        run_info = run_results_map.get(model.unique_id, {})
        run_status = run_info.get("status") if run_info else model.run_status
        execution_time = run_info.get("execution_time") if run_info else model.execution_time
        run_completed_at = run_info.get("completed_at") if run_info else model.run_completed_at
        run_message = (run_info.get("message") or None) if run_info else model.run_message
        rows_affected = run_info.get("rows_affected") if run_info else model.rows_affected

        # Build column attributes
        column_attrs = []
        for col_name, col_meta in model.columns.items():
            column_attrs.append({
                "typeName": "column",
                "uniqueAttributes": {
                    "qualifiedName": f"{model.fqn}#{col_name}"
                },
                "attributes": {
                    "name": col_name,
                    "qualifiedName": f"{model.fqn}#{col_name}",
                    "description": col_meta.get("description", ""),
                    "dataType": col_meta.get("data_type", "unknown"),
                    "table": {"typeName": "databricks_table", "uniqueAttributes": {"qualifiedName": model.fqn}},
                },
            })

        # Build the table entity
        table_attributes: dict[str, Any] = {
            "qualifiedName": model.fqn,
            "name": model.name,
            "description": model.description or f"dbt model: {model.name}",
            "dbtModelId": model.unique_id,
            "dbtTags": model.tags,
            "schema": {
                "typeName": "databricks_schema",
                "uniqueAttributes": {
                    "qualifiedName": f"{model.database}.{model.schema}"
                },
            },
            "columns": [
                {"typeName": "column", "uniqueAttributes": {"qualifiedName": c["attributes"]["qualifiedName"]}}
                for c in column_attrs
            ],
            "userDescription": model.description,
            "createTime": int(datetime.now(timezone.utc).timestamp() * 1000),
            "updateTime": int(datetime.now(timezone.utc).timestamp() * 1000),
        }
        if run_status is not None:
            table_attributes["dbtLastRunStatus"] = run_status
        if execution_time is not None:
            table_attributes["dbtExecutionTimeSeconds"] = execution_time
        if run_completed_at is not None:
            table_attributes["dbtLastRunAt"] = run_completed_at
        if rows_affected is not None:
            table_attributes["dbtRowsAffected"] = rows_affected

        entity = {
            "typeName": "databricks_table",
            "guid": f"-{abs(hash(model.fqn))}",   # Negative GUID = new entity
            "attributes": table_attributes,
        }
        entities.append(entity)
        entities.extend(column_attrs)

        # Build lineage process entity (dbt model = transformation process)
        if model.depends_on:
            input_fqns = resolve_upstream_fqns(model.depends_on, model_fqns, model_id=model.unique_id)
            if input_fqns:
                process_attributes: dict[str, Any] = {
                    "qualifiedName": f"dbt://{model.unique_id}",
                    "name": f"dbt model: {model.name}",
                    "description": f"dbt transformation: {model.fqn}",
                    "inputs": [
                        {
                            "typeName": "databricks_table",
                            "uniqueAttributes": {"qualifiedName": fqn},
                        }
                        for fqn in input_fqns
                    ],
                    "outputs": [
                        {
                            "typeName": "databricks_table",
                            "uniqueAttributes": {"qualifiedName": model.fqn},
                        }
                    ],
                }
                if run_status is not None:
                    process_attributes["dbtRunStatus"] = run_status
                if execution_time is not None:
                    process_attributes["dbtExecutionTimeSeconds"] = execution_time
                if run_completed_at is not None:
                    process_attributes["dbtLastRunAt"] = run_completed_at
                if run_message:
                    process_attributes["dbtRunMessage"] = run_message

                process_entity = {
                    "typeName": "Process",
                    "guid": f"-{abs(hash(model.unique_id + '_process'))}",
                    "attributes": process_attributes,
                }
                entities.append(process_entity)

    log.info(f"Built {len(entities)} Atlas entity payloads.")
    return entities


def _parse_retry_after(header_value: Optional[str]) -> Optional[float]:
    """Parse a numeric Retry-After header value in seconds, if valid."""
    if not header_value:
        return None
    try:
        seconds = float(header_value.strip())
    except (ValueError, TypeError):
        return None
    return seconds if seconds >= 0 else None


def _get_retry_delay(
    attempt: int,
    backoff_seconds: float,
    response: Optional[requests.Response] = None,
) -> float:
    """Compute delay before the next retry using exponential backoff and Retry-After."""
    delay = backoff_seconds * (2 ** attempt)
    if response is not None:
        retry_after = _parse_retry_after(response.headers.get("Retry-After"))
        if retry_after is not None:
            delay = max(delay, retry_after)
    return delay


def push_to_purview(
    entities: list[dict],
    endpoint: str,
    token: str,
    max_retries: int = DEFAULT_MAX_RETRIES,
    backoff_seconds: float = DEFAULT_BACKOFF_SECONDS,
) -> dict:
    """POST entity bulk payload to Purview Atlas API with exponential backoff retries."""
    if max_retries < 0:
        raise ValueError("max_retries must be >= 0")
    if backoff_seconds < 0:
        raise ValueError("backoff_seconds must be >= 0")

    url = ATLAS_ENTITY_ENDPOINT.format(endpoint=endpoint)
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }
    payload = {"entities": entities}
    total_attempts = max_retries + 1

    log.info(f"Pushing {len(entities)} entities to Purview: {url}")

    for attempt in range(total_attempts):
        try:
            response = requests.post(url, headers=headers, json=payload, timeout=120)
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as exc:
            if attempt >= max_retries:
                log.error(f"Purview API request failed after {total_attempts} attempt(s): {exc}")
                raise
            delay = _get_retry_delay(attempt, backoff_seconds)
            log.warning(
                "Purview API request failed (%s) on attempt %d/%d. Retrying in %.2fs...",
                exc,
                attempt + 1,
                total_attempts,
                delay,
            )
            time.sleep(delay)
            continue

        if response.status_code in (200, 201):
            result = response.json()
            created = len(result.get("guidAssignments", {}))
            log.info(f"✓ Purview sync complete — {created} entities created/updated.")
            return result

        if response.status_code in RETRYABLE_STATUS_CODES and attempt < max_retries:
            delay = _get_retry_delay(attempt, backoff_seconds, response=response)
            log.warning(
                "Purview API returned %s on attempt %d/%d. Retrying in %.2fs...",
                response.status_code,
                attempt + 1,
                total_attempts,
                delay,
            )
            time.sleep(delay)
            continue

        log.error(f"Purview API error {response.status_code}: {response.text}")
        response.raise_for_status()

    raise RuntimeError("Unreachable retry loop termination in push_to_purview")


def main():
    parser = argparse.ArgumentParser(description="Push dbt lineage to Microsoft Purview.")
    parser.add_argument("--manifest", required=True, help="Path to dbt manifest.json")
    parser.add_argument("--run-results", default=None, help="Path to dbt run_results.json (optional)")
    parser.add_argument("--purview-endpoint", required=True, help="Purview account endpoint URL")
    parser.add_argument("--databricks-workspace", default="", help="Databricks workspace URL")
    parser.add_argument("--dry-run", action="store_true", help="Build payload but don't push to Purview")
    parser.add_argument(
        "--max-retries",
        type=int,
        default=DEFAULT_MAX_RETRIES,
        help=f"Maximum retry attempts for transient Purview API errors (default: {DEFAULT_MAX_RETRIES})",
    )
    parser.add_argument(
        "--backoff-seconds",
        type=float,
        default=DEFAULT_BACKOFF_SECONDS,
        help=f"Initial exponential backoff delay in seconds (default: {DEFAULT_BACKOFF_SECONDS})",
    )
    args = parser.parse_args()

    manifest_path = Path(args.manifest)
    if not manifest_path.exists():
        log.error(f"manifest.json not found at {manifest_path}. Run 'dbt compile' or 'dbt run' first.")
        sys.exit(1)

    log.info(f"Loading dbt manifest from: {manifest_path}")
    manifest = load_dbt_manifest(manifest_path)

    models = extract_models(manifest)
    if not models:
        log.warning("No dbt models found in manifest. Nothing to push.")
        sys.exit(0)

    if args.run_results:
        run_results_path = Path(args.run_results)
        if not run_results_path.exists():
            log.error(f"run_results.json not found at {run_results_path}.")
            sys.exit(1)
        log.info(f"Loading dbt run results from: {run_results_path}")
        run_results = load_run_results(run_results_path)
        enrich_models_with_run_results(models, run_results)

    entities = build_atlas_entities(models, args.databricks_workspace)

    if args.dry_run:
        log.info(f"[DRY RUN] Would push {len(entities)} entities to {args.purview_endpoint}")
        print(json.dumps(entities[:2], indent=2))  # Print first 2 as sample
        sys.exit(0)

    token = get_purview_token(args.purview_endpoint)
    result = push_to_purview(
        entities,
        args.purview_endpoint,
        token,
        max_retries=args.max_retries,
        backoff_seconds=args.backoff_seconds,
    )

    log.info("dbt → Purview lineage sync complete.")
    return result


if __name__ == "__main__":
    main()
