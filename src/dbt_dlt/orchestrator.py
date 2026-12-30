"""One framework run, end to end.

    ingest       dlt loads the raw tables (idempotent merge)
    reconcile    rows and a control total are compared with what the API returned
    transform    dbt checks source freshness, then builds and tests every model
    audit        the run, its steps and every dbt node result are written to `meta`

The scheduled run and a backfill are the same code path: a backfill only passes
an explicit start and end date.
"""

from __future__ import annotations

import logging
import os
import subprocess
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Any

import dlt

from dbt_dlt import __version__
from dbt_dlt.dbt_runner import DbtInvocation, invocation_row, node_result_rows, run_dbt
from dbt_dlt.destinations import build_pipeline
from dbt_dlt.reconciliation import Reconciliation, raise_on_mismatch, reconcile_load
from dbt_dlt.runlog import RunLog
from dbt_dlt.settings import Settings
from dbt_dlt.sources import REGISTRY, ExtractionStats, SourceSpec

logger = logging.getLogger(__name__)


# Raw tables are frozen: a run never adds a column on its own. A source contract that
# was changed on purpose is rolled out with one run under this relaxed contract.
SCHEMA_CHANGE_CONTRACT = {"tables": "evolve", "columns": "evolve", "data_type": "freeze"}


class RunFailed(RuntimeError):
    """A step of the run failed. The audit tables hold the details."""


def _utc_now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


@dataclass(frozen=True)
class RunOptions:
    command: str
    ingest: bool = True
    transform: bool = True
    # Empty means every registered source, and every raw table of a source.
    sources: tuple[str, ...] = ()
    resources: tuple[str, ...] = ()
    start_date: date | None = None
    end_date: date | None = None
    # Let this run add new columns to existing raw tables (a deliberate contract change).
    allow_schema_change: bool = False
    full_refresh: bool = False
    check_freshness: bool = True
    dbt_args: tuple[str, ...] = ()


@dataclass
class Step:
    step: str
    status: str = "running"
    started_at: datetime = field(default_factory=_utc_now)
    finished_at: datetime | None = None
    detail: str | None = None

    def finish(self, status: str, detail: str | None = None) -> None:
        self.status = status
        self.finished_at = _utc_now()
        if detail is not None:
            self.detail = detail[:4000]


@dataclass
class RunSummary:
    run_id: str
    status: str = "running"
    error: str | None = None
    steps: list[Step] = field(default_factory=list)
    reconciliations: list[Reconciliation] = field(default_factory=list)
    invocations: list[DbtInvocation] = field(default_factory=list)


def _git_sha(settings: Settings) -> str | None:
    try:
        completed = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=settings.project_dir,
            capture_output=True,
            text=True,
            check=False,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return completed.stdout.strip() or None


def _notify_failure(settings: Settings, summary: RunSummary) -> None:
    """Post the failure to a Slack-compatible webhook, when one is configured."""
    webhook = os.environ.get("DBT_DLT_ALERT_WEBHOOK")
    if not webhook:
        return
    try:
        from dlt.sources.helpers import requests

        requests.post(
            webhook,
            json={
                "text": (
                    f"dbt-dlt run failed ({settings.environment}, {settings.destination}). "
                    f"Run {summary.run_id}: {summary.error}"
                )
            },
            timeout=10,
        )
    except Exception as exc:  # an alert must never mask the original failure
        logger.warning("Could not deliver the failure alert: %s", exc)


def select_sources(
    registry: Mapping[str, SourceSpec], sources: Sequence[str], resources: Sequence[str]
) -> list[tuple[SourceSpec, tuple[str, ...]]]:
    """Resolve the requested sources and raw tables against the registry."""
    unknown = sorted(set(sources) - set(registry))
    if unknown:
        raise ValueError(f"Unknown source(s) {unknown}. Registered: {sorted(registry)}.")
    specs = [registry[name] for name in (sources or registry)]
    known_resources = {table for spec in specs for table in spec.resources}
    unknown = sorted(set(resources) - known_resources)
    if unknown:
        raise ValueError(f"Unknown resource(s) {unknown}. Choose from: {sorted(known_resources)}.")
    selection = []
    for spec in specs:
        tables = tuple(t for t in spec.resources if not resources or t in resources)
        if tables:
            selection.append((spec, tables))
    return selection


def _ingest(
    settings: Settings,
    options: RunOptions,
    summary: RunSummary,
    spec: SourceSpec,
    tables: tuple[str, ...],
) -> None:
    step = Step(f"ingest:{spec.name}")
    summary.steps.append(step)
    try:
        pipeline: dlt.Pipeline = build_pipeline(
            settings, pipeline_name=spec.name, dataset_name=spec.dataset_name
        )
        # A load is always re-extracted, never resumed: a package left behind by a
        # failed run would otherwise block every run after it.
        pipeline.abort_packages()
        stats = ExtractionStats(spec.control_columns)
        source = spec.build(
            watermarks=spec.read_watermarks(pipeline),
            start_override=options.start_date,
            end_override=options.end_date,
            stats=stats,
        )
        if tables != spec.resources:
            source = source.with_resources(*tables)
        load_info = pipeline.run(
            source,
            schema_contract=SCHEMA_CHANGE_CONTRACT if options.allow_schema_change else None,
        )
        load_info.raise_on_failed_jobs()
        rows = sum(table.rows for table in stats.tables.values())
        step.finish("succeeded", f"{rows} rows extracted; load ids {load_info.loads_ids}")
    except Exception as exc:
        step.finish("failed", f"{type(exc).__name__}: {exc}")
        raise

    step = Step(f"reconcile:{spec.name}")
    summary.steps.append(step)
    try:
        normalize_info = pipeline.last_trace.last_normalize_info if pipeline.last_trace else None
        results = reconcile_load(
            pipeline,
            source_name=spec.name,
            tables=tables,
            load_ids=load_info.loads_ids,
            extracted=stats.tables,
            control_columns=spec.control_columns,
            normalized_counts=normalize_info.row_counts if normalize_info else {},
        )
        summary.reconciliations.extend(results)
        raise_on_mismatch(results)
        step.finish("succeeded", f"{len(results)} tables reconciled")
    except Exception as exc:
        step.finish("failed", f"{type(exc).__name__}: {exc}")
        raise


def _dbt_step(
    settings: Settings, summary: RunSummary, command: Sequence[str], *, must_check: bool = False
) -> None:
    step = Step("dbt:" + " ".join(command[:2] if command[0] == "source" else command[:1]))
    summary.steps.append(step)
    invocation = run_dbt(settings, command)
    summary.invocations.append(invocation)
    detail = f"dbt {invocation.command}; invocation {invocation.invocation_id}"
    if not invocation.succeeded:
        step.finish("failed", f"{detail}; exit code {invocation.returncode}")
        raise RunFailed(f"dbt {invocation.command} failed with exit code {invocation.returncode}.")
    if must_check and not invocation.node_results:
        # dbt exits with 0 when a selection matches nothing. A check that looked
        # at nothing must not count as a check that passed.
        step.finish("failed", f"{detail}; no node was checked")
        raise RunFailed(f"dbt {invocation.command} checked nothing; see dbt/selectors.yml.")
    step.finish("succeeded", f"{detail}; {len(invocation.node_results)} nodes")


def _transform(settings: Settings, options: RunOptions, summary: RunSummary) -> None:
    has_packages = (settings.dbt_dir / "packages.yml").is_file()
    if has_packages and not (settings.dbt_dir / "dbt_packages").is_dir():
        _dbt_step(settings, summary, ["deps"])
    if options.check_freshness:
        _dbt_step(settings, summary, ["source", "freshness"], must_check=True)
    build = ["build", *options.dbt_args]
    if options.full_refresh:
        build.append("--full-refresh")
    _dbt_step(settings, summary, build)


def execute(
    settings: Settings,
    options: RunOptions,
    *,
    registry: Mapping[str, SourceSpec] = REGISTRY,
) -> RunSummary:
    """Run the requested steps and always leave an audit trail, also on failure."""
    selection = select_sources(registry, options.sources, options.resources)
    summary = RunSummary(run_id=str(uuid.uuid4()))
    runlog = RunLog(settings)
    run_row: dict[str, Any] = {
        "run_id": summary.run_id,
        "command": options.command,
        "environment": settings.environment,
        "destination": settings.destination,
        "status": "running",
        "started_at": _utc_now(),
        "finished_at": None,
        "error": None,
        "git_sha": _git_sha(settings),
        "framework_version": __version__,
    }
    runlog.write({"pipeline_runs": [run_row]})
    logger.info("Run %s started (%s, %s)", summary.run_id, options.command, settings.destination)

    failure: Exception | None = None
    try:
        if options.ingest:
            for spec, tables in selection:
                _ingest(settings, options, summary, spec, tables)
        if options.transform:
            _transform(settings, options, summary)
        summary.status = "succeeded"
    except Exception as exc:
        failure = exc
        summary.status = "failed"
        summary.error = f"{type(exc).__name__}: {exc}"[:4000]
        logger.error("Run %s failed: %s", summary.run_id, summary.error)

    run_row.update(status=summary.status, finished_at=_utc_now(), error=summary.error)
    runlog.write(
        {
            "pipeline_runs": [run_row],
            "pipeline_run_steps": [
                {
                    "run_id": summary.run_id,
                    "step": step.step,
                    "status": step.status,
                    "started_at": step.started_at,
                    "finished_at": step.finished_at,
                    "detail": step.detail,
                }
                for step in summary.steps
            ],
            "load_reconciliation": [
                {"run_id": summary.run_id, **result.as_row()} for result in summary.reconciliations
            ],
            "dbt_invocations": [
                row
                for invocation in summary.invocations
                if (
                    row := invocation_row(
                        invocation, run_id=summary.run_id, target=settings.destination
                    )
                )
            ],
            "dbt_node_results": [
                row
                for invocation in summary.invocations
                for row in node_result_rows(invocation, run_id=summary.run_id)
            ],
        }
    )

    if failure is not None:
        _notify_failure(settings, summary)
        raise RunFailed(summary.error or "run failed") from failure
    logger.info("Run %s succeeded", summary.run_id)
    return summary
