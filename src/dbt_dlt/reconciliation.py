"""Reconciles a load against its source.

After every load, the rows and one control total read from the API are compared
with what the destination holds for that load. A difference means data was
dropped or duplicated on the way in; the run fails rather than letting it flow
into the models.
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from typing import Any

import dlt
from dlt.destinations.exceptions import DatabaseUndefinedRelation

_LOAD_ID = re.compile(r"^[0-9]+(\.[0-9]+)?$")


class ReconciliationError(RuntimeError):
    """The destination does not hold what was read from the source."""


@dataclass(frozen=True)
class Reconciliation:
    source_name: str
    table_name: str
    load_id: str | None
    rows_extracted: int
    rows_normalized: int
    rows_loaded: int
    control_column: str
    control_total_extracted: float
    control_total_loaded: float
    status: str

    def as_row(self) -> dict[str, Any]:
        return asdict(self)


def _loaded(
    pipeline: dlt.Pipeline, table: str, control_column: str, load_ids: Sequence[str]
) -> tuple[int, float]:
    if not load_ids:
        return 0, 0.0
    for load_id in load_ids:
        if not _LOAD_ID.match(load_id):
            raise ReconciliationError(f"Unexpected load id {load_id!r}.")
    id_list = ", ".join(f"'{load_id}'" for load_id in load_ids)
    try:
        with pipeline.sql_client() as client:
            escape = client.capabilities.escape_identifier
            rows = client.execute_sql(
                f"select count(*), sum({escape(control_column)}) "
                f"from {client.make_qualified_table_name(table)} "
                f"where {escape('_dlt_load_id')} in ({id_list})"
            )
    except DatabaseUndefinedRelation:
        return 0, 0.0
    count, total = rows[0]
    return int(count), float(total or 0.0)


def reconcile_load(
    pipeline: dlt.Pipeline,
    *,
    source_name: str,
    tables: Sequence[str],
    load_ids: Sequence[str],
    extracted: Mapping[str, Any],
    control_columns: Mapping[str, str],
    normalized_counts: Mapping[str, int],
) -> list[Reconciliation]:
    """Compare what was extracted with what was loaded, one result per table.

    `extracted` maps a table name to an object with `rows` and `control_total`.
    Row counts must match exactly. Control totals are sums of floating point
    values computed in a different order on each side, so they are compared
    with a tight tolerance.
    """
    results = []
    for table in tables:
        stats = extracted.get(table)
        rows_extracted = stats.rows if stats else 0
        total_extracted = stats.control_total if stats else 0.0
        rows_loaded, total_loaded = _loaded(pipeline, table, control_columns[table], load_ids)
        matches = rows_extracted == rows_loaded and math.isclose(
            total_extracted, total_loaded, rel_tol=1e-9, abs_tol=1e-6
        )
        results.append(
            Reconciliation(
                source_name=source_name,
                table_name=table,
                load_id=",".join(load_ids) or None,
                rows_extracted=rows_extracted,
                rows_normalized=int(normalized_counts.get(table, 0)),
                rows_loaded=rows_loaded,
                control_column=control_columns[table],
                control_total_extracted=round(total_extracted, 6),
                control_total_loaded=round(total_loaded, 6),
                status="ok" if matches else "mismatch",
            )
        )
    return results


def raise_on_mismatch(results: Sequence[Reconciliation]) -> None:
    mismatches = [r for r in results if r.status != "ok"]
    if mismatches:
        details = "; ".join(
            f"{r.source_name}.{r.table_name}: extracted {r.rows_extracted} rows / "
            f"{r.control_total_extracted}, "
            f"loaded {r.rows_loaded} rows / {r.control_total_loaded}"
            for r in mismatches
        )
        raise ReconciliationError(f"Load does not reconcile with the source. {details}")
