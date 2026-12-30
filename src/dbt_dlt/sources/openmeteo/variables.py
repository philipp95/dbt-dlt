"""The Open-Meteo source contract: what we request and what the API must return.

Each tuple below defines one raw table: its variables, the unit the API must
report for every one of them, and the dlt data type of the raw column. The
parser fails the run when a response deviates (missing or extra variable, a
different unit), and dlt freezes the raw tables' columns. Changing a list here
is therefore a deliberate schema change, never a side effect of an API update.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

GEOCODING_URL = "https://geocoding-api.open-meteo.com/v1"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
AIR_QUALITY_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"

ISO8601 = "iso8601"


@dataclass(frozen=True)
class Variable:
    name: str
    unit: str
    data_type: str = "double"


WEATHER_DAILY = (
    Variable("weather_code", "wmo code", "bigint"),
    Variable("temperature_2m_max", "°C"),
    Variable("temperature_2m_min", "°C"),
    Variable("temperature_2m_mean", "°C"),
    Variable("apparent_temperature_max", "°C"),
    Variable("apparent_temperature_min", "°C"),
    Variable("sunrise", ISO8601, "timestamp"),
    Variable("sunset", ISO8601, "timestamp"),
    Variable("daylight_duration", "s"),
    Variable("sunshine_duration", "s"),
    Variable("precipitation_sum", "mm"),
    Variable("rain_sum", "mm"),
    Variable("snowfall_sum", "cm"),
    Variable("precipitation_hours", "h"),
    Variable("wind_speed_10m_max", "km/h"),
    Variable("wind_gusts_10m_max", "km/h"),
    Variable("wind_direction_10m_dominant", "°", "bigint"),
)

WEATHER_HOURLY = (
    Variable("temperature_2m", "°C"),
    Variable("relative_humidity_2m", "%", "bigint"),
    Variable("apparent_temperature", "°C"),
    Variable("precipitation", "mm"),
    Variable("weather_code", "wmo code", "bigint"),
    Variable("pressure_msl", "hPa"),
    Variable("cloud_cover", "%", "bigint"),
    Variable("wind_speed_10m", "km/h"),
    Variable("wind_direction_10m", "°", "bigint"),
    Variable("wind_gusts_10m", "km/h"),
)

WEATHER_FORECAST_DAILY = (
    Variable("weather_code", "wmo code", "bigint"),
    Variable("temperature_2m_max", "°C"),
    Variable("temperature_2m_min", "°C"),
    Variable("precipitation_sum", "mm"),
    Variable("precipitation_probability_max", "%", "bigint"),
    Variable("wind_speed_10m_max", "km/h"),
    Variable("wind_gusts_10m_max", "km/h"),
    Variable("wind_direction_10m_dominant", "°", "bigint"),
    Variable("sunshine_duration", "s"),
    Variable("uv_index_max", ""),
)

AIR_QUALITY_HOURLY = (
    Variable("pm10", "μg/m³"),
    Variable("pm2_5", "μg/m³"),
    Variable("carbon_monoxide", "μg/m³"),
    Variable("nitrogen_dioxide", "μg/m³"),
    Variable("sulphur_dioxide", "μg/m³"),
    Variable("ozone", "μg/m³"),
    Variable("european_aqi", "EAQI", "bigint"),
)

# Fields kept from the geocoding API. The first group must be present.
LOCATION_REQUIRED_FIELDS = ("id", "name", "latitude", "longitude", "timezone", "country_code")
LOCATION_OPTIONAL_FIELDS = (
    "country",
    "admin1",
    "admin2",
    "elevation",
    "population",
    "feature_code",
)

# The column summed on both sides when a load is reconciled against the API.
CONTROL_COLUMNS = {
    "locations": "location_id",
    "weather_daily": "temperature_2m_max",
    "weather_hourly": "temperature_2m",
    "weather_forecast_daily": "temperature_2m_max",
    "air_quality_hourly": "pm10",
}

_NAIVE_TIMESTAMP = {"data_type": "timestamp", "timezone": False}


def _column(data_type: str, *, nullable: bool = True) -> dict[str, Any]:
    hint: dict[str, Any] = {"data_type": data_type, "nullable": nullable}
    if data_type == "timestamp":
        # Stored without a time zone on every destination, so DuckDB and Fabric
        # hold identical values. The documentation of each column says which
        # clock it is on (UTC, or the location's wall clock for sunrise/sunset).
        hint.update(_NAIVE_TIMESTAMP)
    return hint


def series_columns(
    keys: dict[str, str], variables: tuple[Variable, ...]
) -> dict[str, dict[str, Any]]:
    """dlt column hints for a time-series table: keys, variables, extraction time."""
    columns = {name: _column(data_type, nullable=False) for name, data_type in keys.items()}
    columns.update({v.name: _column(v.data_type) for v in variables})
    columns["extracted_at"] = _column("timestamp", nullable=False)
    return columns


LOCATION_COLUMNS: dict[str, dict[str, Any]] = {
    "location_id": _column("bigint", nullable=False),
    "name": _column("text", nullable=False),
    "country_code": _column("text", nullable=False),
    "country": _column("text"),
    "admin1": _column("text"),
    "admin2": _column("text"),
    "latitude": _column("double", nullable=False),
    "longitude": _column("double", nullable=False),
    "elevation": _column("double"),
    "timezone": _column("text", nullable=False),
    "population": _column("bigint"),
    "feature_code": _column("text"),
    "extracted_at": _column("timestamp", nullable=False),
}
