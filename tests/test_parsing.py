from datetime import datetime

import pytest

from dbt_dlt.sources.openmeteo.parsing import SchemaDriftError, parse_location, parse_series
from dbt_dlt.sources.openmeteo.variables import Variable

VARIABLES = (
    Variable("temperature_2m_max", "°C"),
    Variable("weather_code", "wmo code", "bigint"),
    Variable("sunrise", "iso8601", "timestamp"),
)


def payload(**changes):
    daily = {
        "time": ["2026-06-01", "2026-06-02"],
        "temperature_2m_max": [21.4, 19],
        "weather_code": [3, 61.0],
        "sunrise": ["2026-06-01T05:31", "2026-06-02T05:30"],
    }
    units = {
        "time": "iso8601",
        "temperature_2m_max": "°C",
        "weather_code": "wmo code",
        "sunrise": "iso8601",
    }
    daily.update(changes.get("daily", {}))
    units.update(changes.get("units", {}))
    for name in changes.get("drop", []):
        daily.pop(name)
        units.pop(name)
    return {"daily": daily, "daily_units": units}


def test_columns_become_typed_rows():
    rows = list(parse_series(payload(), "daily", VARIABLES))
    assert rows == [
        (
            "2026-06-01",
            {
                "temperature_2m_max": 21.4,
                "weather_code": 3,
                "sunrise": datetime(2026, 6, 1, 5, 31),
            },
        ),
        (
            "2026-06-02",
            {
                "temperature_2m_max": 19.0,
                "weather_code": 61,
                "sunrise": datetime(2026, 6, 2, 5, 30),
            },
        ),
    ]
    assert isinstance(rows[1][1]["temperature_2m_max"], float)
    assert isinstance(rows[1][1]["weather_code"], int)


def test_steps_without_any_data_are_skipped():
    changed = payload(
        daily={
            "temperature_2m_max": [21.4, None],
            "weather_code": [3, None],
            "sunrise": ["2026-06-01T05:31", None],
        }
    )
    assert [day for day, _ in parse_series(changed, "daily", VARIABLES)] == ["2026-06-01"]


def test_a_partly_filled_step_is_kept():
    changed = payload(daily={"temperature_2m_max": [21.4, None]})
    rows = dict(parse_series(changed, "daily", VARIABLES))
    assert rows["2026-06-02"]["temperature_2m_max"] is None
    assert rows["2026-06-02"]["weather_code"] == 61


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"drop": ["weather_code"]}, "Missing: ['weather_code']"),
        ({"daily": {"surprise": [1, 2]}, "units": {"surprise": "x"}}, "Unexpected: ['surprise']"),
        ({"units": {"temperature_2m_max": "°F"}}, "Units changed"),
        ({"daily": {"weather_code": [3, 61.5]}}, "expected a whole number"),
        ({"daily": {"temperature_2m_max": [21.4, "warm"]}}, "expected a number"),
        ({"daily": {"temperature_2m_max": [21.4]}}, "1 values for 2 time steps"),
    ],
)
def test_a_response_off_contract_stops_the_run(changes, message):
    with pytest.raises(SchemaDriftError) as error:
        list(parse_series(payload(**changes), "daily", VARIABLES))
    assert message in str(error.value)


def test_a_response_without_the_block_stops_the_run():
    with pytest.raises(SchemaDriftError):
        list(parse_series({"hourly": {}}, "daily", VARIABLES))


def test_location_keeps_the_contract_fields_only():
    extracted_at = datetime(2026, 6, 1, 4, 0)
    row = parse_location(
        {
            "id": 2800866,
            "name": "Brussels",
            "latitude": 50.85,
            "longitude": 4.35,
            "timezone": "Europe/Brussels",
            "country_code": "BE",
            "population": 1019022,
            "postcodes": ["1000"],
        },
        extracted_at,
    )
    assert row == {
        "location_id": 2800866,
        "name": "Brussels",
        "country_code": "BE",
        "latitude": 50.85,
        "longitude": 4.35,
        "timezone": "Europe/Brussels",
        "country": None,
        "admin1": None,
        "admin2": None,
        "elevation": None,
        "population": 1019022,
        "feature_code": None,
        "extracted_at": extracted_at,
    }


def test_location_without_a_required_field_stops_the_run():
    with pytest.raises(SchemaDriftError, match="timezone"):
        parse_location(
            {"id": 1, "name": "x", "latitude": 1, "longitude": 1, "country_code": "BE"},
            datetime.now(),
        )
