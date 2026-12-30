"""dlt sources shipped with the framework: one sub-package per source system.

`REGISTRY` is the list the orchestrator and the command line work from.
"""

from dbt_dlt.sources.base import ExtractionStats, SourceSpec, TableStats, Watermarks
from dbt_dlt.sources.openmeteo import SPEC as OPENMETEO

REGISTRY: dict[str, SourceSpec] = {spec.name: spec for spec in (OPENMETEO,)}

__all__ = [
    "OPENMETEO",
    "REGISTRY",
    "ExtractionStats",
    "SourceSpec",
    "TableStats",
    "Watermarks",
]
