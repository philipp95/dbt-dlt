"""Open-Meteo dlt source.

Five raw tables, all loaded with an idempotent merge on their natural key:

    locations                one row per configured place (geocoding API)
    weather_daily            one row per place and local calendar day (archive API)
    weather_hourly           one row per place and UTC hour (archive API)
    weather_forecast_daily   one row per place, forecast issue day and target day (forecast API)
    air_quality_hourly       one row per place and UTC hour (air quality API)

The source extracts and types the data as received. It applies no business
rules; those live in the dbt project.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import UTC, date, datetime
from typing import Any

import dlt
from dlt.destinations.exceptions import DatabaseUndefinedRelation

from dbt_dlt.sources.base import ExtractionStats, SourceSpec, Watermarks
from dbt_dlt.sources.openmeteo.client import OpenMeteoClient, OpenMeteoError, request_weight
from dbt_dlt.sources.openmeteo.parsing import (
    SchemaDriftError,
    parse_date,
    parse_location,
    parse_series,
    parse_timestamp,
)
from dbt_dlt.sources.openmeteo.variables import (
    AIR_QUALITY_HOURLY,
    AIR_QUALITY_URL,
    ARCHIVE_URL,
    CONTROL_COLUMNS,
    FORECAST_URL,
    GEOCODING_URL,
    LOCATION_COLUMNS,
    WEATHER_DAILY,
    WEATHER_FORECAST_DAILY,
    WEATHER_HOURLY,
    Variable,
    series_columns,
)
from dbt_dlt.sources.openmeteo.windows import chunk_window, last_complete_day, resolve_window

__all__ = [
    "RESOURCE_NAMES",
    "SOURCE_NAME",
    "SPEC",
    "OpenMeteoClient",
    "OpenMeteoError",
    "SchemaDriftError",
    "openmeteo",
    "read_watermarks",
    "search_locations",
]

SOURCE_NAME = "openmeteo"
RESOURCE_NAMES = (
    "locations",
    "weather_daily",
    "weather_hourly",
    "weather_forecast_daily",
    "air_quality_hourly",
)

# Tables that grow by date, and the column holding that date.
WATERMARK_COLUMNS = {
    "weather_daily": "date",
    "weather_hourly": "time",
    "air_quality_hourly": "time",
}


def read_watermarks(pipeline: dlt.Pipeline) -> dict[str, dict[int, date]]:
    """Newest loaded day per table and location, read from the destination itself.

    The watermark is derived from committed data rather than stored separately,
    so it cannot run ahead of a load that failed or a warehouse that was reset.
    """
    watermarks: dict[str, dict[int, date]] = {}
    for table, column in WATERMARK_COLUMNS.items():
        try:
            with pipeline.sql_client() as client:
                rows = client.execute_sql(
                    f"select location_id, max({client.capabilities.escape_identifier(column)}) "
                    f"from {client.make_qualified_table_name(table)} group by location_id"
                )
        except DatabaseUndefinedRelation:
            continue
        watermarks[table] = {
            int(location_id): newest.date() if isinstance(newest, datetime) else newest
            for location_id, newest in rows
            if newest is not None
        }
    return watermarks


def search_locations(
    name: str, country_code: str | None = None, count: int = 5
) -> list[dict[str, Any]]:
    """Look up candidate places by name. Used by `dbt-dlt geocode` to find GeoNames ids."""
    params: dict[str, Any] = {"name": name, "count": count, "language": "en", "format": "json"}
    if country_code:
        params["countryCode"] = country_code.upper()
    return OpenMeteoClient().get_json(f"{GEOCODING_URL}/search", params).get("results", [])


@dlt.source(
    name=SOURCE_NAME,
    section=SOURCE_NAME,
    # New tables may be created; an existing table never gains a column or changes a
    # type silently. A deviating response fails the run instead.
    schema_contract={"tables": "evolve", "columns": "freeze", "data_type": "freeze"},
)
def openmeteo(
    location_ids: list[int] = dlt.config.value,
    start_date: str = dlt.config.value,
    lookback_days: int = 7,
    forecast_days: int = 7,
    max_days_per_request: int = 366,
    calls_per_minute: float = 400.0,
    watermarks: Any = None,
    start_override: Any = None,
    end_override: Any = None,
    stats: Any = None,
    client: Any = None,
    now: Any = None,
) -> Sequence[Any]:
    """Build the Open-Meteo resources.

    The first six arguments come from `.dlt/config.toml` (section
    `sources.openmeteo`) or environment variables. The rest are runtime objects
    passed by the orchestrator:

    watermarks      newest loaded day per table and location, from `read_watermarks`
    start_override  load from this date instead of the incremental start (backfill)
    end_override    load up to this date instead of the newest complete day (backfill)
    stats           an `ExtractionStats` that receives row counts and control totals
    client          an `OpenMeteoClient`; tests inject one with a fake session
    now             the current time as an aware datetime; tests freeze it
    """
    if not location_ids:
        raise OpenMeteoError("No location ids configured in sources.openmeteo.location_ids.")
    if not 1 <= forecast_days <= 16:
        raise OpenMeteoError("forecast_days must be between 1 and 16.")
    if lookback_days < 0:
        raise OpenMeteoError("lookback_days cannot be negative.")

    configured_start = date.fromisoformat(start_date)
    now_utc: datetime = now or datetime.now(UTC)
    # One timestamp for the whole run, stored as naive UTC.
    extracted_at = now_utc.astimezone(UTC).replace(tzinfo=None)
    api: OpenMeteoClient = client or OpenMeteoClient(calls_per_minute=calls_per_minute)
    collected: ExtractionStats = stats if stats is not None else ExtractionStats(CONTROL_COLUMNS)
    loaded_until: Watermarks = watermarks or {}

    cached_locations: list[dict[str, Any]] = []

    def load_locations() -> list[dict[str, Any]]:
        if not cached_locations:
            for location_id in dict.fromkeys(location_ids):
                payload = api.get_json(f"{GEOCODING_URL}/get", {"id": location_id})
                cached_locations.append(parse_location(payload, extracted_at))
        return cached_locations

    def window_for(table: str, location: dict[str, Any], timezone: str) -> tuple[date, date] | None:
        return resolve_window(
            configured_start=configured_start,
            newest_allowed=last_complete_day(now_utc, timezone),
            watermark=loaded_until.get(table, {}).get(location["location_id"]),
            lookback_days=lookback_days,
            start_override=start_override,
            end_override=end_override,
        )

    def fetch_series(
        location: dict[str, Any],
        url: str,
        block: str,
        variables: tuple[Variable, ...],
        params: dict[str, Any],
        days: int,
    ) -> tuple[dict[str, Any], list[tuple[str, dict[str, Any]]]]:
        request = {
            "latitude": location["latitude"],
            "longitude": location["longitude"],
            block: ",".join(v.name for v in variables),
            **params,
        }
        payload = api.get_json(url, request, weight=request_weight(len(variables), days))
        return payload, list(parse_series(payload, block, variables))

    def emit(table: str, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        for row in rows:
            collected.record(table, row)
        return rows

    @dlt.resource(
        name="locations",
        primary_key="location_id",
        write_disposition="merge",
        columns=LOCATION_COLUMNS,
    )
    def locations() -> Iterator[list[dict[str, Any]]]:
        yield emit("locations", [dict(row) for row in load_locations()])

    @dlt.resource(
        name="weather_daily",
        primary_key=("location_id", "date"),
        write_disposition="merge",
        columns=series_columns({"location_id": "bigint", "date": "date"}, WEATHER_DAILY),
    )
    def weather_daily() -> Iterator[list[dict[str, Any]]]:
        for location in load_locations():
            # Requested on the location's own clock, so a row is a local calendar day.
            window = window_for("weather_daily", location, location["timezone"])
            if window is None:
                continue
            for chunk_start, chunk_end in chunk_window(*window, max_days_per_request):
                _, series = fetch_series(
                    location,
                    ARCHIVE_URL,
                    "daily",
                    WEATHER_DAILY,
                    {
                        "start_date": chunk_start.isoformat(),
                        "end_date": chunk_end.isoformat(),
                        "timezone": location["timezone"],
                    },
                    days=(chunk_end - chunk_start).days + 1,
                )
                yield emit(
                    "weather_daily",
                    [
                        {
                            "location_id": location["location_id"],
                            "date": parse_date(day),
                            **values,
                            "extracted_at": extracted_at,
                        }
                        for day, values in series
                    ],
                )

    def hourly_rows(
        table: str, url: str, variables: tuple[Variable, ...]
    ) -> Iterator[list[dict[str, Any]]]:
        for location in load_locations():
            # Hourly data is requested in UTC: an hour is unambiguous all year round.
            window = window_for(table, location, "UTC")
            if window is None:
                continue
            for chunk_start, chunk_end in chunk_window(*window, max_days_per_request):
                _, series = fetch_series(
                    location,
                    url,
                    "hourly",
                    variables,
                    {
                        "start_date": chunk_start.isoformat(),
                        "end_date": chunk_end.isoformat(),
                        "timezone": "GMT",
                    },
                    days=(chunk_end - chunk_start).days + 1,
                )
                yield emit(
                    table,
                    [
                        {
                            "location_id": location["location_id"],
                            "time": parse_timestamp(hour),
                            **values,
                            "extracted_at": extracted_at,
                        }
                        for hour, values in series
                    ],
                )

    @dlt.resource(
        name="weather_hourly",
        primary_key=("location_id", "time"),
        write_disposition="merge",
        columns=series_columns({"location_id": "bigint", "time": "timestamp"}, WEATHER_HOURLY),
    )
    def weather_hourly() -> Iterator[list[dict[str, Any]]]:
        yield from hourly_rows("weather_hourly", ARCHIVE_URL, WEATHER_HOURLY)

    @dlt.resource(
        name="weather_forecast_daily",
        primary_key=("location_id", "forecast_date", "date"),
        write_disposition="merge",
        columns=series_columns(
            {"location_id": "bigint", "forecast_date": "date", "date": "date"},
            WEATHER_FORECAST_DAILY,
        ),
    )
    def weather_forecast_daily() -> Iterator[list[dict[str, Any]]]:
        # A snapshot: today's forecast for the coming days. Running twice on one day
        # overwrites that day's snapshot; history builds up one snapshot per day.
        for location in load_locations():
            payload, series = fetch_series(
                location,
                FORECAST_URL,
                "daily",
                WEATHER_FORECAST_DAILY,
                {"forecast_days": forecast_days, "timezone": location["timezone"]},
                days=forecast_days,
            )
            # The first day of the response is "today" on the location's clock.
            forecast_date = parse_date(payload["daily"]["time"][0])
            yield emit(
                "weather_forecast_daily",
                [
                    {
                        "location_id": location["location_id"],
                        "forecast_date": forecast_date,
                        "date": parse_date(day),
                        **values,
                        "extracted_at": extracted_at,
                    }
                    for day, values in series
                ],
            )

    @dlt.resource(
        name="air_quality_hourly",
        primary_key=("location_id", "time"),
        write_disposition="merge",
        columns=series_columns({"location_id": "bigint", "time": "timestamp"}, AIR_QUALITY_HOURLY),
    )
    def air_quality_hourly() -> Iterator[list[dict[str, Any]]]:
        yield from hourly_rows("air_quality_hourly", AIR_QUALITY_URL, AIR_QUALITY_HOURLY)

    return locations, weather_daily, weather_hourly, weather_forecast_daily, air_quality_hourly


SPEC = SourceSpec(
    name=SOURCE_NAME,
    description="Open-Meteo: places, weather history, daily forecast snapshots and air quality.",
    resources=RESOURCE_NAMES,
    control_columns=CONTROL_COLUMNS,
    build=openmeteo,
    read_watermarks=read_watermarks,
)
