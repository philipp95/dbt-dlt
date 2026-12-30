"""Turns Open-Meteo responses into rows, strictly.

Open-Meteo returns time series column-wise: one array per variable plus a
`time` array. The functions here pivot that into one dict per time step and
check the response against the contract in `variables.py`. Parsing and typing
happen here; anything that is a business rule belongs in dbt.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import date, datetime
from typing import Any

from dbt_dlt.sources.openmeteo.client import OpenMeteoError
from dbt_dlt.sources.openmeteo.variables import (
    ISO8601,
    LOCATION_OPTIONAL_FIELDS,
    LOCATION_REQUIRED_FIELDS,
    Variable,
)


class SchemaDriftError(OpenMeteoError):
    """The API response no longer matches the source contract."""


def _coerce(variable: Variable, value: Any) -> Any:
    if value is None:
        return None
    if variable.data_type == "timestamp":
        return datetime.fromisoformat(value)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise SchemaDriftError(
            f"Variable {variable.name!r} holds {value!r}, expected a number or null."
        )
    if variable.data_type == "bigint":
        if float(value) != int(value):
            raise SchemaDriftError(
                f"Variable {variable.name!r} holds {value!r}, expected a whole number."
            )
        return int(value)
    return float(value)


def parse_series(
    payload: dict[str, Any], block: str, variables: Sequence[Variable]
) -> Iterator[tuple[str, dict[str, Any]]]:
    """Yield `(time, values)` for every time step of the `daily` or `hourly` block.

    `time` is the API's ISO 8601 string. Steps where every variable is null are
    skipped: the API has no data for them yet, and a later run picks them up.
    """
    series = payload.get(block)
    units = payload.get(f"{block}_units")
    if not isinstance(series, dict) or not isinstance(units, dict):
        raise SchemaDriftError(f"The response has no {block!r} block with units.")

    expected = {v.name for v in variables} | {"time"}
    if set(series) != expected:
        missing, extra = sorted(expected - set(series)), sorted(set(series) - expected)
        raise SchemaDriftError(
            f"The {block!r} block does not match the contract. "
            f"Missing: {missing or 'none'}. Unexpected: {extra or 'none'}."
        )

    expected_units = {v.name: v.unit for v in variables} | {"time": ISO8601}
    wrong_units = {
        name: (units.get(name), unit)
        for name, unit in expected_units.items()
        if units.get(name) != unit
    }
    if wrong_units:
        details = ", ".join(
            f"{name}: got {got!r}, expected {want!r}" for name, (got, want) in wrong_units.items()
        )
        raise SchemaDriftError(f"Units changed in the {block!r} block. {details}.")

    times = series["time"]
    for variable in variables:
        if len(series[variable.name]) != len(times):
            raise SchemaDriftError(
                f"Variable {variable.name!r} has {len(series[variable.name])} values "
                f"for {len(times)} time steps."
            )

    for index, time_value in enumerate(times):
        values = {v.name: _coerce(v, series[v.name][index]) for v in variables}
        if all(value is None for value in values.values()):
            continue
        yield time_value, values


def parse_date(value: str) -> date:
    return date.fromisoformat(value)


def parse_timestamp(value: str) -> datetime:
    """Parse the API's `YYYY-MM-DDTHH:MM` into a naive datetime on the requested clock."""
    return datetime.fromisoformat(value)


def parse_location(payload: dict[str, Any], extracted_at: datetime) -> dict[str, Any]:
    missing = [field for field in LOCATION_REQUIRED_FIELDS if payload.get(field) is None]
    if missing:
        raise SchemaDriftError(f"The geocoding response lacks required fields: {missing}.")
    row: dict[str, Any] = {
        "location_id": int(payload["id"]),
        "name": str(payload["name"]),
        "country_code": str(payload["country_code"]),
        "latitude": float(payload["latitude"]),
        "longitude": float(payload["longitude"]),
        "timezone": str(payload["timezone"]),
    }
    for field in LOCATION_OPTIONAL_FIELDS:
        row[field] = payload.get(field)
    if row["elevation"] is not None:
        row["elevation"] = float(row["elevation"])
    if row["population"] is not None:
        row["population"] = int(row["population"])
    row["extracted_at"] = extracted_at
    return row
