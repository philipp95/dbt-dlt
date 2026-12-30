"""The audit tables in the `meta` dataset.

Rows in the warehouse carry a single audit column, `dbt_invocation_id`. Anything
else about how a row got there is found by joining that id to the tables written
here:

    meta.dbt_invocations      one row per dbt command the framework ran
    meta.dbt_node_results     one row per model, test, seed or snapshot per invocation
    meta.pipeline_runs        one row per framework run (ingestion plus transformation)
    meta.pipeline_run_steps   one row per step of a run
    meta.load_reconciliation  one row per raw table per run: extracted versus loaded

They are loaded with dlt, so they exist on every destination the framework supports.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import dlt

from dbt_dlt.destinations import build_pipeline
from dbt_dlt.settings import META_DATASET, Settings

META_PIPELINE_NAME = "dbt_dlt_meta"


def _text(nullable: bool = True) -> dict[str, Any]:
    return {"data_type": "text", "nullable": nullable}


def _timestamp(nullable: bool = True) -> dict[str, Any]:
    return {"data_type": "timestamp", "timezone": False, "nullable": nullable}


def _bigint(nullable: bool = True) -> dict[str, Any]:
    return {"data_type": "bigint", "nullable": nullable}


def _double(nullable: bool = True) -> dict[str, Any]:
    return {"data_type": "double", "nullable": nullable}


TABLES: dict[str, dict[str, Any]] = {
    "pipeline_runs": {
        "primary_key": "run_id",
        "columns": {
            "run_id": _text(False),
            "command": _text(False),
            "environment": _text(False),
            "destination": _text(False),
            "status": _text(False),
            "started_at": _timestamp(False),
            "finished_at": _timestamp(),
            "error": _text(),
            "git_sha": _text(),
            "framework_version": _text(),
        },
    },
    "pipeline_run_steps": {
        "primary_key": ("run_id", "step"),
        "columns": {
            "run_id": _text(False),
            "step": _text(False),
            "status": _text(False),
            "started_at": _timestamp(False),
            "finished_at": _timestamp(),
            "detail": _text(),
        },
    },
    "load_reconciliation": {
        "primary_key": ("run_id", "source_name", "table_name"),
        "columns": {
            "run_id": _text(False),
            "source_name": _text(False),
            "table_name": _text(False),
            "load_id": _text(),
            "rows_extracted": _bigint(False),
            "rows_normalized": _bigint(False),
            "rows_loaded": _bigint(False),
            "control_column": _text(False),
            "control_total_extracted": _double(False),
            "control_total_loaded": _double(False),
            "status": _text(False),
        },
    },
    "dbt_invocations": {
        "primary_key": "invocation_id",
        "columns": {
            "invocation_id": _text(False),
            "run_id": _text(False),
            "command": _text(False),
            "target": _text(False),
            "dbt_version": _text(),
            "status": _text(False),
            "started_at": _timestamp(False),
            "finished_at": _timestamp(False),
            "elapsed_seconds": _double(),
            "nodes_total": _bigint(False),
            "nodes_succeeded": _bigint(False),
            "nodes_warned": _bigint(False),
            "nodes_failed": _bigint(False),
            "nodes_skipped": _bigint(False),
        },
    },
    "dbt_node_results": {
        "primary_key": ("invocation_id", "unique_id"),
        "columns": {
            "invocation_id": _text(False),
            "unique_id": _text(False),
            "run_id": _text(False),
            "node_name": _text(False),
            "resource_type": _text(False),
            "materialization": _text(),
            "schema_name": _text(),
            "relation_name": _text(),
            "status": _text(False),
            "started_at": _timestamp(),
            "finished_at": _timestamp(),
            "execution_seconds": _double(),
            "rows_affected": _bigint(),
            "failures": _bigint(),
            "message": _text(),
        },
    },
}


class RunLog:
    def __init__(self, settings: Settings) -> None:
        self._pipeline = build_pipeline(
            settings, pipeline_name=META_PIPELINE_NAME, dataset_name=META_DATASET
        )

    def write(self, rows_by_table: Mapping[str, Sequence[Mapping[str, Any]]]) -> None:
        """Upsert rows into the audit tables. Tables without rows are left alone."""
        resources = []
        for table, rows in rows_by_table.items():
            if not rows:
                continue
            definition = TABLES[table]
            resources.append(
                dlt.resource(
                    [dict(row) for row in rows],
                    name=table,
                    primary_key=definition["primary_key"],
                    write_disposition="merge",
                    columns=definition["columns"],
                )
            )
        if not resources:
            return
        # A package left behind by a crashed run must not block the audit trail.
        self._pipeline.abort_packages()
        self._pipeline.run(resources).raise_on_failed_jobs()
