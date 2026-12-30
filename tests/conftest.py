"""Shared fixtures: a deterministic stand-in for the Open-Meteo APIs and an isolated warehouse."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import duckdb
import pytest

from dbt_dlt.settings import Settings, load_settings
from dbt_dlt.sources import OPENMETEO, SourceSpec
from dbt_dlt.sources.openmeteo import OpenMeteoClient, openmeteo
from dbt_dlt.sources.openmeteo.variables import (
    AIR_QUALITY_HOURLY,
    WEATHER_DAILY,
    WEATHER_FORECAST_DAILY,
    WEATHER_HOURLY,
    Variable,
)

BRUSSELS = 2800866
AMSTERDAM = 2759794

# Codes the fake API serves; all of them exist in the WMO seed.
WEATHER_CODES = (0, 1, 2, 3, 45, 51, 61, 63, 71, 80, 95)


class FakeResponse:
    def __init__(self, status_code: int, payload: Any) -> None:
        self.status_code = status_code
        self._payload = payload

    def json(self) -> Any:
        return self._payload


class FakeOpenMeteo:
    """Answers the four Open-Meteo APIs with values computed from the request.

    The same request always gives the same answer, so tests can assert on exact
    row counts and totals. Attributes switch on the situations a real API
    produces: revised values, missing data, a changed contract.
    """

    def __init__(self, now: datetime) -> None:
        self.now = now
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.locations: dict[int, dict[str, Any]] = {
            BRUSSELS: {
                "id": BRUSSELS,
                "name": "Brussels",
                "latitude": 50.85045,
                "longitude": 4.34878,
                "elevation": 28.0,
                "feature_code": "PPLC",
                "country_code": "BE",
                "timezone": "Europe/Brussels",
                "population": 1019022,
                "country": "Belgium",
                "admin1": "Brussels Capital",
                "admin2": "Bruxelles-Capitale",
                "postcodes": ["1000"],
            },
            AMSTERDAM: {
                "id": AMSTERDAM,
                "name": "Amsterdam",
                "latitude": 52.37403,
                "longitude": 4.88969,
                "elevation": 13.0,
                "feature_code": "PPLC",
                "country_code": "NL",
                "timezone": "Europe/Amsterdam",
                "population": 741636,
                "country": "The Netherlands",
                "admin1": "North Holland",
                "admin2": "Gemeente Amsterdam",
            },
        }
        # Added to every value served from `revised_from` on: the source revising recent days.
        self.revision = 0.0
        self.revised_from: date | None = None
        # Days for which the API has no data yet (all variables null).
        self.missing_days: set[date] = set()
        # A weather code the reference data does not know, served for every step when set.
        self.unknown_weather_code: int | None = None
        # Contract changes.
        self.dropped_variable: str | None = None
        self.extra_variable: str | None = None
        self.unit_overrides: dict[str, str] = {}

    # -- requests ---------------------------------------------------------------

    def get(self, url: str, params: dict[str, Any] | None = None, **_: Any) -> FakeResponse:
        params = dict(params or {})
        self.calls.append((url, params))
        if "geocoding-api" in url:
            location = self.locations.get(int(params["id"]))
            if location is None:
                return FakeResponse(400, {"error": True, "reason": "Location ID not found."})
            return FakeResponse(200, dict(location))
        if "air-quality-api" in url:
            return FakeResponse(200, self._series(params, "hourly", AIR_QUALITY_HOURLY))
        if "archive-api" in url:
            if "daily" in params:
                return FakeResponse(200, self._series(params, "daily", WEATHER_DAILY))
            return FakeResponse(200, self._series(params, "hourly", WEATHER_HOURLY))
        if "api.open-meteo.com" in url:
            return FakeResponse(200, self._series(params, "daily", WEATHER_FORECAST_DAILY))
        return FakeResponse(404, {"error": True, "reason": f"unknown url {url}"})

    def calls_to(self, fragment: str, block: str | None = None) -> list[dict[str, Any]]:
        return [
            params
            for url, params in self.calls
            if fragment in url and (block is None or block in params)
        ]

    # -- data -------------------------------------------------------------------

    def _days(self, params: dict[str, Any]) -> list[date]:
        if "forecast_days" in params:
            today = self.now.astimezone(ZoneInfo(params["timezone"])).date()
            return [
                today + timedelta(days=offset) for offset in range(int(params["forecast_days"]))
            ]
        start, end = (
            date.fromisoformat(params["start_date"]),
            date.fromisoformat(params["end_date"]),
        )
        return [start + timedelta(days=offset) for offset in range((end - start).days + 1)]

    def _value(self, variable: Variable, day: date, hour: int, position: int, place: int) -> Any:
        if day in self.missing_days:
            return None
        if variable.data_type == "timestamp":
            return f"{day.isoformat()}T{7 + position % 2 * 10:02d}:30"
        if variable.name == "weather_code":
            if self.unknown_weather_code is not None:
                return self.unknown_weather_code
            return WEATHER_CODES[(day.toordinal() + hour + place) % len(WEATHER_CODES)]
        base = day.toordinal() % 10 + hour / 10 + position + place
        if "_min" in variable.name:
            base -= 10  # a daily minimum stays below its maximum, as in real weather
        if self.revised_from is not None and day >= self.revised_from:
            base += self.revision
        return int(base) if variable.data_type == "bigint" else round(base, 1)

    def _series(
        self, params: dict[str, Any], block: str, variables: tuple[Variable, ...]
    ) -> dict[str, Any]:
        requested = params[block].split(",")
        assert requested == [v.name for v in variables], "the source requests the whole contract"
        place = round(float(params["latitude"])) % 7
        hours = range(24) if block == "hourly" else [0]
        steps = [(day, hour) for day in self._days(params) for hour in hours]
        times = [
            f"{day.isoformat()}T{hour:02d}:00" if block == "hourly" else day.isoformat()
            for day, hour in steps
        ]
        series: dict[str, Any] = {"time": times}
        units: dict[str, str] = {"time": "iso8601"}
        for position, variable in enumerate(variables):
            if variable.name == self.dropped_variable:
                continue
            series[variable.name] = [
                self._value(variable, day, hour, position, place) for day, hour in steps
            ]
            units[variable.name] = self.unit_overrides.get(variable.name, variable.unit)
        if self.extra_variable:
            series[self.extra_variable] = [1.0] * len(times)
            units[self.extra_variable] = "?"
        return {
            "latitude": params["latitude"],
            "longitude": params["longitude"],
            "timezone": params.get("timezone", "GMT"),
            f"{block}_units": units,
            block: series,
        }


@pytest.fixture
def now() -> datetime:
    """Noon UTC of the current day: the clock every test starts from.

    The date is the real one, because dbt compares the data with the warehouse
    clock (source freshness, the validity of snapshot versions). The time of day
    is fixed, so a test that moves the clock forward by minutes or an hour never
    crosses midnight by accident, in UTC or on the clock of the test places. A
    test about midnight sets the time itself.
    """
    return datetime.now(UTC).replace(hour=12, minute=0, second=0, microsecond=0)


@pytest.fixture
def fake_api(now: datetime) -> FakeOpenMeteo:
    return FakeOpenMeteo(now)


@pytest.fixture
def settings(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> Settings:
    """Settings for a warehouse that lives in the test's temporary directory."""
    monkeypatch.setenv("DBT_DLT_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("DBT_DLT_DESTINATION", "duckdb")
    monkeypatch.setenv("DBT_DLT_ENV", "test")
    monkeypatch.delenv("DBT_DLT_DUCKDB_PATH", raising=False)
    monkeypatch.delenv("DBT_DLT_ALERT_WEBHOOK", raising=False)
    resolved = load_settings()
    # load_settings exports the path for dbt; let monkeypatch undo that after the test.
    monkeypatch.setenv("DBT_DLT_DUCKDB_PATH", str(resolved.duckdb_path))
    return resolved


@pytest.fixture
def registry(fake_api: FakeOpenMeteo) -> Callable[..., dict[str, SourceSpec]]:
    """Build a source registry whose Open-Meteo source talks to the fake API."""

    def make(**config: Any) -> dict[str, SourceSpec]:
        options = {
            "location_ids": [BRUSSELS, AMSTERDAM],
            "start_date": (fake_api.now.date() - timedelta(days=20)).isoformat(),
            "lookback_days": 3,
            "forecast_days": 4,
            "max_days_per_request": 366,
            **config,
        }

        def build(**runtime: Any) -> Any:
            return openmeteo(
                **options,
                **runtime,
                client=OpenMeteoClient(session=fake_api, calls_per_minute=None),
                now=fake_api.now,
            )

        return {OPENMETEO.name: replace(OPENMETEO, build=build)}

    return make


@pytest.fixture
def query(settings: Settings) -> Callable[[str], list[tuple[Any, ...]]]:
    def run(sql: str) -> list[tuple[Any, ...]]:
        with duckdb.connect(str(settings.duckdb_path), read_only=True) as connection:
            return connection.sql(sql).fetchall()

    return run
