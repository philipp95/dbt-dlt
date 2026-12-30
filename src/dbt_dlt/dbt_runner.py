"""Runs dbt and reads back what it did.

dbt runs in its own process. That keeps its global state apart from dlt's and
makes sure the DuckDB file is opened by one process at a time. The artifacts dbt
writes (`run_results.json`, `sources.json`, `manifest.json`) are then turned
into rows for the audit tables.
"""

from __future__ import annotations

import json
import logging
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from dbt_dlt.settings import Settings

logger = logging.getLogger(__name__)

# dbt reports an exposure as "no-op": there is nothing to build, and nothing went wrong.
SUCCESS_STATUSES = {"success", "pass", "no-op"}
WARN_STATUSES = {"warn"}
SKIP_STATUSES = {"skipped"}


@dataclass
class DbtInvocation:
    command: str
    returncode: int
    started_at: datetime
    finished_at: datetime
    invocation_id: str | None = None
    dbt_version: str | None = None
    elapsed_seconds: float | None = None
    node_results: list[dict[str, Any]] = field(default_factory=list)

    @property
    def succeeded(self) -> bool:
        return self.returncode == 0


def _utc_now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def _parse_time(value: str | None) -> datetime | None:
    if not value:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.astimezone(UTC).replace(tzinfo=None) if parsed.tzinfo else parsed


def dbt_executable() -> list[str]:
    """The dbt installed next to the running interpreter, so the locked version is used."""
    candidate = Path(sys.executable).parent / "dbt"
    if candidate.exists():
        return [str(candidate)]
    return [sys.executable, "-m", "dbt.cli.main"]


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _fresh(artifact: dict[str, Any] | None, started_at: datetime) -> bool:
    """True when the artifact was written by the command that just ran, not an earlier one."""
    if not artifact:
        return False
    generated_at = _parse_time(artifact.get("metadata", {}).get("generated_at"))
    return generated_at is not None and generated_at >= started_at.replace(microsecond=0)


def _node_rows(
    results: Sequence[dict[str, Any]], manifest: dict[str, Any] | None
) -> list[dict[str, Any]]:
    nodes: dict[str, Any] = {}
    if manifest:
        nodes.update(manifest.get("nodes", {}))
        nodes.update(manifest.get("sources", {}))
        nodes.update(manifest.get("exposures", {}))
    rows = []
    for result in results:
        unique_id = result["unique_id"]
        node = nodes.get(unique_id, {})
        timing = {t["name"]: t for t in result.get("timing", [])}
        phase = timing.get("execute") or timing.get("compile") or {}
        response = result.get("adapter_response") or {}
        rows_affected = response.get("rows_affected")
        message = result.get("message")
        if message is None and "max_loaded_at" in result:
            message = f"max_loaded_at {result['max_loaded_at']}"
        rows.append(
            {
                "unique_id": unique_id,
                "node_name": node.get("name", unique_id.split(".")[-1]),
                "resource_type": node.get("resource_type", unique_id.split(".")[0]),
                "materialization": (node.get("config") or {}).get("materialized"),
                "schema_name": node.get("schema"),
                "relation_name": node.get("relation_name"),
                "status": str(result.get("status", "unknown")),
                "started_at": _parse_time(phase.get("started_at")),
                "finished_at": _parse_time(phase.get("completed_at")),
                "execution_seconds": result.get("execution_time"),
                "rows_affected": rows_affected if isinstance(rows_affected, int) else None,
                "failures": result.get("failures"),
                "message": (str(message)[:4000] if message is not None else None),
            }
        )
    return rows


def run_dbt(settings: Settings, command: Sequence[str]) -> DbtInvocation:
    """Run one dbt command against the configured target and collect its results."""
    target_dir = settings.dbt_dir / "target"
    args = [
        *dbt_executable(),
        *command,
        "--project-dir",
        str(settings.dbt_dir),
        "--profiles-dir",
        str(settings.dbt_dir),
        "--target",
        settings.destination,
    ]
    label = " ".join(command)
    logger.info("dbt %s", label)
    started_at = _utc_now()
    completed = subprocess.run(args, cwd=settings.dbt_dir, check=False)
    invocation = DbtInvocation(
        command=label,
        returncode=completed.returncode,
        started_at=started_at,
        finished_at=_utc_now(),
    )

    artifact_name = "sources.json" if tuple(command[:2]) == ("source", "freshness") else None
    if artifact_name is None and command[0] in {"build", "run", "test", "seed", "snapshot"}:
        artifact_name = "run_results.json"
    artifact = _read_json(target_dir / artifact_name) if artifact_name else None
    if _fresh(artifact, started_at):
        metadata = artifact["metadata"]
        invocation.invocation_id = metadata.get("invocation_id")
        invocation.dbt_version = metadata.get("dbt_version")
        invocation.elapsed_seconds = artifact.get("elapsed_time")
        invocation.node_results = _node_rows(
            artifact.get("results", []), _read_json(target_dir / "manifest.json")
        )
    return invocation


def invocation_row(invocation: DbtInvocation, *, run_id: str, target: str) -> dict[str, Any] | None:
    if invocation.invocation_id is None:
        return None
    statuses = [row["status"] for row in invocation.node_results]
    succeeded = sum(status in SUCCESS_STATUSES for status in statuses)
    warned = sum(status in WARN_STATUSES for status in statuses)
    skipped = sum(status in SKIP_STATUSES for status in statuses)
    return {
        "invocation_id": invocation.invocation_id,
        "run_id": run_id,
        "command": invocation.command,
        "target": target,
        "dbt_version": invocation.dbt_version,
        "status": "succeeded" if invocation.succeeded else "failed",
        "started_at": invocation.started_at,
        "finished_at": invocation.finished_at,
        "elapsed_seconds": invocation.elapsed_seconds,
        "nodes_total": len(statuses),
        "nodes_succeeded": succeeded,
        "nodes_warned": warned,
        "nodes_failed": len(statuses) - succeeded - warned - skipped,
        "nodes_skipped": skipped,
    }


def node_result_rows(invocation: DbtInvocation, *, run_id: str) -> list[dict[str, Any]]:
    if invocation.invocation_id is None:
        return []
    return [
        {"invocation_id": invocation.invocation_id, "run_id": run_id, **row}
        for row in invocation.node_results
    ]
