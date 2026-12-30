"""Builds the dlt destination for the configured target.

DuckDB is the default: one local file, no infrastructure. Microsoft Fabric
Warehouse is the second target; it reads the same environment variables as the
dbt profile, so a workspace is configured once for both tools.
"""

from __future__ import annotations

import os
from typing import Any

import dlt

from dbt_dlt.settings import Settings, SettingsError

FABRIC_ENV_VARS = (
    "DBT_FABRIC_HOST",
    "DBT_FABRIC_DATABASE",
    "DBT_SP_TENANT_ID",
    "DBT_SP_CLIENT_ID",
    "DBT_SP_CLIENT_SECRET",
)


def fabric_credentials() -> dict[str, str]:
    missing = [name for name in FABRIC_ENV_VARS if not os.environ.get(name)]
    if missing:
        raise SettingsError(
            "The fabric destination needs these environment variables: " + ", ".join(missing)
        )
    return {
        "host": os.environ["DBT_FABRIC_HOST"],
        "database": os.environ["DBT_FABRIC_DATABASE"],
        "azure_tenant_id": os.environ["DBT_SP_TENANT_ID"],
        "azure_client_id": os.environ["DBT_SP_CLIENT_ID"],
        "azure_client_secret": os.environ["DBT_SP_CLIENT_SECRET"],
    }


def build_destination(settings: Settings) -> Any:
    if settings.destination == "duckdb":
        return dlt.destinations.duckdb(str(settings.duckdb_path))
    try:
        from dlt.destinations import fabric
    except ImportError as exc:  # pragma: no cover - depends on the optional extra
        raise SettingsError(
            "The fabric destination needs the optional dependencies: uv sync --extra fabric"
        ) from exc
    return fabric(credentials=fabric_credentials())


def build_pipeline(settings: Settings, *, pipeline_name: str, dataset_name: str) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name=pipeline_name,
        destination=build_destination(settings),
        dataset_name=dataset_name,
        pipelines_dir=str(settings.pipelines_dir),
    )
