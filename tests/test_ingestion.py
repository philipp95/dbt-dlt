"""The dlt side on its own: what lands in the raw tables, run after run."""

from __future__ import annotations

from datetime import UTC, datetime, time, timedelta
from zoneinfo import ZoneInfo

import pytest

from dbt_dlt.orchestrator import RunFailed, RunOptions, execute
from dbt_dlt.sources.openmeteo.windows import last_complete_day
from tests.conftest import AMSTERDAM, BRUSSELS

INGEST = RunOptions(command="ingest", transform=False)
HISTORY_DAYS = 20


def counts(query):
    return {
        table: query(f"select count(*) from raw_openmeteo.{table}")[0][0]
        for table in (
            "locations",
            "weather_daily",
            "weather_hourly",
            "weather_forecast_daily",
            "air_quality_hourly",
        )
    }


def expected_days(fake_api, timezone="UTC"):
    start = fake_api.now.date() - timedelta(days=HISTORY_DAYS)
    return (last_complete_day(fake_api.now, timezone) - start).days + 1


def test_first_run_loads_the_history_from_the_configured_start(settings, fake_api, registry, query):
    summary = execute(settings, INGEST, registry=registry())

    assert summary.status == "succeeded"
    assert counts(query) == {
        "locations": 2,
        "weather_daily": 2 * expected_days(fake_api, "Europe/Brussels"),
        "weather_hourly": 2 * 24 * expected_days(fake_api),
        "weather_forecast_daily": 2 * 4,
        "air_quality_hourly": 2 * 24 * expected_days(fake_api),
    }
    assert {r.table_name: r.status for r in summary.reconciliations} == {
        "locations": "ok",
        "weather_daily": "ok",
        "weather_hourly": "ok",
        "weather_forecast_daily": "ok",
        "air_quality_hourly": "ok",
    }
    assert all(r.rows_extracted == r.rows_loaded for r in summary.reconciliations)


def test_a_rerun_adds_no_rows_and_rereads_only_the_lookback_window(
    settings, fake_api, registry, query
):
    execute(settings, INGEST, registry=registry())
    before = counts(query)
    fake_api.calls.clear()

    execute(settings, INGEST, registry=registry())

    assert counts(query) == before
    newest = last_complete_day(fake_api.now, "Europe/Brussels")
    daily_requests = fake_api.calls_to("archive-api", "daily")
    assert {call["start_date"] for call in daily_requests} == {
        (newest - timedelta(days=3)).isoformat()
    }
    assert {call["end_date"] for call in daily_requests} == {newest.isoformat()}


def test_values_revised_by_the_source_are_merged_inside_the_lookback_window(
    settings, fake_api, registry, query
):
    execute(settings, INGEST, registry=registry())
    sql = (
        "select date, temperature_2m_max from raw_openmeteo.weather_daily "
        f"where location_id = {BRUSSELS} order by date"
    )
    before = dict(query(sql))

    # The source revises its whole history; only the lookback window is read again.
    fake_api.revision = 5.0
    fake_api.revised_from = min(before)
    execute(settings, INGEST, registry=registry())
    after = dict(query(sql))

    newest = max(before)
    assert after.keys() == before.keys()
    for day, value in after.items():
        if day >= newest - timedelta(days=3):
            assert value == pytest.approx(before[day] + 5.0)
        else:
            assert value == before[day]


def test_a_backfill_is_the_same_run_with_an_explicit_window(settings, fake_api, registry, query):
    execute(settings, INGEST, registry=registry())
    before = counts(query)
    backfill_start = fake_api.now.date() - timedelta(days=60)
    backfill_end = fake_api.now.date() - timedelta(days=51)

    execute(
        settings,
        RunOptions(
            command="ingest", transform=False, start_date=backfill_start, end_date=backfill_end
        ),
        registry=registry(),
    )

    after = counts(query)
    assert after["weather_daily"] == before["weather_daily"] + 2 * 10
    assert after["weather_hourly"] == before["weather_hourly"] + 2 * 24 * 10
    assert query("select min(date) from raw_openmeteo.weather_daily")[0][0] == backfill_start


def test_a_day_without_data_is_loaded_once_the_source_has_it(settings, fake_api, registry, query):
    yesterday = last_complete_day(fake_api.now, "Europe/Brussels")
    fake_api.missing_days = {yesterday}
    execute(settings, INGEST, registry=registry())
    newest = "select max(date) from raw_openmeteo.weather_daily"
    assert query(newest)[0][0] == yesterday - timedelta(days=1)

    fake_api.missing_days = set()
    execute(settings, INGEST, registry=registry())
    assert query(newest)[0][0] == yesterday


def test_a_day_is_loaded_once_it_is_over_on_the_clock_of_its_table(
    settings, fake_api, registry, query
):
    # Daily rows are calendar days of the place; hourly rows follow UTC. Half an hour
    # before and half an hour after midnight in Brussels fall on the same UTC day.
    today = fake_api.now.date()
    brussels = ZoneInfo("Europe/Brussels")
    fake_api.now = datetime.combine(today, time(23, 30), brussels).astimezone(UTC)
    newest_daily = "select max(date) from raw_openmeteo.weather_daily"
    newest_hourly = "select max(cast(time as date)) from raw_openmeteo.weather_hourly"

    execute(settings, INGEST, registry=registry())
    assert query(newest_daily)[0][0] == today - timedelta(days=1)
    newest_utc_day = query(newest_hourly)[0][0]
    fake_api.calls.clear()

    fake_api.now += timedelta(hours=1)
    execute(settings, INGEST, registry=registry())

    # The place's day has ended, so it is loaded. The UTC day has not, so nothing new there.
    assert query(newest_daily)[0][0] == today
    assert query(newest_hourly)[0][0] == newest_utc_day
    assert {call["end_date"] for call in fake_api.calls_to("archive-api", "daily")} == {
        today.isoformat()
    }
    assert {call["end_date"] for call in fake_api.calls_to("archive-api", "hourly")} == {
        newest_utc_day.isoformat()
    }


def test_one_forecast_snapshot_per_day(settings, fake_api, registry, query):
    snapshots = (
        "select count(*), count(distinct forecast_date) from raw_openmeteo.weather_forecast_daily "
        f"where location_id = {BRUSSELS}"
    )
    execute(settings, INGEST, registry=registry())
    execute(settings, INGEST, registry=registry())
    assert query(snapshots) == [(4, 1)]

    fake_api.now += timedelta(days=1)
    execute(settings, INGEST, registry=registry())
    assert query(snapshots) == [(8, 2)]
    lead_times = query(
        "select distinct date - forecast_date from raw_openmeteo.weather_forecast_daily order by 1"
    )
    assert [row[0] for row in lead_times] == [0, 1, 2, 3]


def test_a_place_removed_from_the_configuration_keeps_its_data(settings, fake_api, registry, query):
    execute(settings, INGEST, registry=registry())
    before = counts(query)

    fake_api.now += timedelta(days=1)
    execute(settings, INGEST, registry=registry(location_ids=[BRUSSELS]))

    refreshed = dict(query("select location_id, extracted_at from raw_openmeteo.locations"))
    assert set(refreshed) == {BRUSSELS, AMSTERDAM}
    assert refreshed[BRUSSELS] > refreshed[AMSTERDAM]
    assert counts(query)["weather_daily"] == before["weather_daily"] + 1


def test_selected_resources_only(settings, registry, query):
    execute(
        settings,
        RunOptions(command="ingest", transform=False, resources=("weather_daily",)),
        registry=registry(),
    )
    tables = query(
        "select table_name from information_schema.tables "
        "where table_schema = 'raw_openmeteo' and table_name not like '\\_dlt%' escape '\\'"
    )
    assert tables == [("weather_daily",)]


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"dropped_variable": "temperature_2m_max"}, "Missing: ['temperature_2m_max']"),
        ({"extra_variable": "soil_moisture"}, "Unexpected: ['soil_moisture']"),
        ({"unit_overrides": {"wind_speed_10m_max": "m/s"}}, "Units changed"),
    ],
)
def test_a_changed_contract_stops_the_run_and_loads_nothing(
    settings, fake_api, registry, query, change, message
):
    execute(settings, INGEST, registry=registry())
    before = counts(query)
    newest_extraction = "select max(extracted_at) from raw_openmeteo.weather_hourly"
    loaded_at = query(newest_extraction)

    for attribute, value in change.items():
        setattr(fake_api, attribute, value)
    fake_api.now += timedelta(days=1)
    with pytest.raises(RunFailed) as failure:
        execute(settings, INGEST, registry=registry())

    assert message in str(failure.value)
    assert counts(query) == before
    assert query(newest_extraction) == loaded_at
    failed_run = query(
        "select status, error from meta.pipeline_runs order by started_at desc limit 1"
    )[0]
    assert failed_run[0] == "failed"
    assert message in failed_run[1]
    steps = dict(
        query(
            "select step, status from meta.pipeline_run_steps where run_id = "
            "(select run_id from meta.pipeline_runs order by started_at desc limit 1)"
        )
    )
    assert steps == {"ingest:openmeteo": "failed"}

    # Once the contract holds again, the next run catches up on its own.
    fake_api.dropped_variable = fake_api.extra_variable = None
    fake_api.unit_overrides = {}
    summary = execute(settings, INGEST, registry=registry())
    assert summary.status == "succeeded"
    assert counts(query)["weather_daily"] == before["weather_daily"] + 2


def test_an_unknown_place_stops_the_run_with_the_reason_from_the_api(settings, registry, query):
    with pytest.raises(RunFailed, match="Location ID not found"):
        execute(settings, INGEST, registry=registry(location_ids=[BRUSSELS, 999]))
    assert query("select status from meta.pipeline_runs") == [("failed",)]
