"""What the framework needs to know about a source.

A source is a dlt source plus a small description of it, a `SourceSpec`. The
orchestrator works from the specs in `dbt_dlt.sources.REGISTRY` and knows
nothing about any particular API, so adding a source never means changing the
orchestrator. See docs/ADDING_A_SOURCE.md.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import date
from typing import Any

import dlt

from dbt_dlt.settings import RAW_DATASET_PREFIX

# Newest loaded day per table and per key (for example per location).
Watermarks = Mapping[str, Mapping[Any, date]]


@dataclass
class TableStats:
    rows: int = 0
    control_total: float = 0.0


@dataclass
class ExtractionStats:
    """What was read from the source, per table.

    A resource calls `record` for every row it yields. After the load, the
    counts and control totals are compared with what the destination holds.
    """

    control_columns: Mapping[str, str]
    tables: dict[str, TableStats] = field(default_factory=dict)

    def record(self, table: str, row: Mapping[str, Any]) -> None:
        stats = self.tables.setdefault(table, TableStats())
        stats.rows += 1
        value = row.get(self.control_columns[table])
        if value is not None:
            stats.control_total += float(value)


def _no_watermarks(pipeline: dlt.Pipeline) -> Watermarks:
    return {}


@dataclass(frozen=True)
class SourceSpec:
    """One registered source.

    name             short name: the dlt pipeline is called this, the raw dataset `raw_<name>`
    description      one line for `dbt-dlt sources`
    resources        names of the raw tables the source loads
    control_columns  per raw table, the numeric column summed to reconcile a load
    build            creates the dlt source. Called with keyword arguments
                     `watermarks`, `start_override`, `end_override` and `stats`.
    read_watermarks  reads the newest loaded day per table from the destination
    """

    name: str
    description: str
    resources: tuple[str, ...]
    control_columns: Mapping[str, str]
    build: Callable[..., Any]
    read_watermarks: Callable[[dlt.Pipeline], Watermarks] = _no_watermarks

    def __post_init__(self) -> None:
        missing = [table for table in self.resources if table not in self.control_columns]
        if missing:
            raise ValueError(f"Source {self.name!r} has no control column for: {missing}")

    @property
    def dataset_name(self) -> str:
        return f"{RAW_DATASET_PREFIX}{self.name}"
