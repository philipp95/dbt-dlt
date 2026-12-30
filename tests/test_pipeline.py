"""The whole framework: dlt ingestion, dbt build and tests, and the audit trail."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from dbt_dlt.orchestrator import RunFailed, RunOptions, execute
from tests.conftest import AMSTERDAM, BRUSSELS

RUN = RunOptions(command="run")
FLOOR = datetime(1900, 1, 1)

FACTS_AND_THEIR_ADS = {
    "fact_weather_daily": "ads_weather_daily",
    "fact_weather_hourly": "ads_weather_hourly",
    "fact_air_quality_hourly": "ads_air_quality_hourly",
    "fact_weather_forecast_daily": "ads_weather_forecast_daily",
}


def scalar(query, sql):
    return query(sql)[0][0]


def test_a_run_builds_the_star_schema_and_leaves_an_audit_trail(settings, registry, query):
    summary = execute(settings, RUN, registry=registry())

    assert summary.status == "succeeded"
    assert [step.step for step in summary.steps] == [
        "ingest:openmeteo",
        "reconcile:openmeteo",
        "dbt:source freshness",
        "dbt:build",
    ]
    assert all(step.status == "succeeded" for step in summary.steps)

    # Every fact holds exactly the rows of the model it is built from, with all keys resolved.
    for fact, ads in FACTS_AND_THEIR_ADS.items():
        rows = scalar(query, f"select count(*) from gold.{fact}")
        assert rows > 0
        assert rows == scalar(query, f"select count(*) from silver.{ads}")
        assert scalar(query, f"select count(*) from gold.{fact} where location_key < 0") == 0

    # Every dimension has its two special members.
    for dimension, key in {
        "dim_location": "location_key",
        "dim_date": "date_key",
        "dim_time": "time_key",
        "dim_weather_code": "weather_code_key",
    }.items():
        members = query(f"select {key} from gold.{dimension} where {key} < 0 order by 1")
        assert members == [(-2,), (-1,)]

    # The one audit column on a row leads to the invocation, the run and the load behind it.
    trail = query(
        """
        select invocation.command, invocation.status, run.status, run.environment,
               count(distinct reconciliation.table_name)
        from gold.fact_weather_daily as fact
        inner join meta.dbt_invocations as invocation
            on fact.dbt_invocation_id = invocation.invocation_id
        inner join meta.pipeline_runs as run on invocation.run_id = run.run_id
        inner join meta.load_reconciliation as reconciliation on run.run_id = reconciliation.run_id
        group by all
        """
    )
    assert trail == [("build", "succeeded", "succeeded", "test", 5)]
    assert scalar(query, "select count(*) from meta.pipeline_runs") == 1
    assert scalar(query, "select run_id from meta.pipeline_runs") == summary.run_id

    # The freshness check really looked at every source table.
    assert query(
        "select status, count(*) from meta.dbt_node_results "
        "where resource_type = 'source' group by status"
    ) == [("pass", 5)]

    results = dict(
        query(
            "select status, count(*) from meta.dbt_node_results "
            "where resource_type <> 'source' group by status"
        )
    )
    assert set(results) == {"success", "pass", "no-op"}
    assert results["success"] == 23  # 21 models, the seed and the snapshot
    assert results["no-op"] == 2  # the exposures: documented consumers, nothing to build
    assert results["pass"] > 100  # the data tests


def test_a_second_run_processes_only_what_was_extracted_again(settings, fake_api, registry, query):
    first = execute(settings, RUN, registry=registry())
    rows_before = scalar(query, "select count(*) from silver.ads_weather_daily")
    first_build = first.invocations[-1].invocation_id

    fake_api.now += timedelta(hours=1)
    second = execute(settings, RUN, registry=registry())
    second_build = second.invocations[-1].invocation_id

    # Two places, a lookback of three days plus the newest day.
    merged = scalar(
        query,
        "select rows_affected from meta.dbt_node_results "
        f"where invocation_id = '{second_build}' and node_name = 'ads_weather_daily'",
    )
    assert merged == 2 * 4
    assert scalar(query, "select count(*) from silver.ads_weather_daily") == rows_before

    # Rows outside the window still carry the invocation that wrote them.
    written_by = dict(
        query("select dbt_invocation_id, count(*) from gold.fact_weather_daily group by 1")
    )
    assert written_by == {first_build: rows_before - 8, second_build: 8}
    assert scalar(query, "select count(*) from meta.pipeline_runs") == 2


def test_a_place_keeps_its_history(settings, fake_api, registry, query):
    execute(settings, RUN, registry=registry())

    # Brussels grows and is renamed. Only the population is history-tracked.
    fake_api.locations[BRUSSELS]["population"] = 1_100_000
    fake_api.locations[BRUSSELS]["name"] = "Brussel"
    fake_api.now += timedelta(minutes=5)
    execute(settings, RUN, registry=registry())

    # Three days later there are facts from after the change.
    fake_api.now += timedelta(days=3)
    execute(settings, RUN, registry=registry())

    versions = query(
        "select location_key, location_name, population, valid_from, valid_to, is_current "
        f"from gold.dim_location where location_id = {BRUSSELS} order by valid_from"
    )
    assert len(versions) == 2
    (old_key, old_name, old_population, old_from, old_to, old_current) = versions[0]
    (new_key, new_name, new_population, new_from, new_to, new_current) = versions[1]
    assert (old_name, new_name) == ("Brussel", "Brussel")  # overwritten on every version
    assert (old_population, new_population) == (1019022, 1_100_000)  # versioned
    assert old_from == FLOOR  # the first version reaches back before the first load
    assert old_to == new_from  # half-open intervals: no gap, no overlap
    assert (new_to, old_current, new_current) == (None, False, True)
    assert old_key != new_key

    # Each fact points at the version that was valid on its own day.
    keys_by_period = query(
        f"""
        select cast(date.calendar_date as timestamp) >= timestamp '{new_from}' as after_change,
               fact.location_key, count(*)
        from gold.fact_weather_daily as fact
        inner join gold.dim_date as date on fact.date_key = date.date_key
        where fact.location_id = {BRUSSELS}
        group by all order by 1
        """
    )
    assert [(after, key) for after, key, _ in keys_by_period] == [(False, old_key), (True, new_key)]
    assert all(rows > 0 for _, _, rows in keys_by_period)

    # A place without tracked changes has a single version, renamed or not.
    fake_api.locations[AMSTERDAM]["name"] = "Amsterdam (NL)"
    fake_api.now += timedelta(minutes=5)
    execute(settings, RUN, registry=registry())
    assert query(
        f"select location_name, is_current from gold.dim_location where location_id = {AMSTERDAM}"
    ) == [("Amsterdam (NL)", True)]


def test_a_place_no_longer_configured_is_flagged_inactive(settings, fake_api, registry, query):
    execute(settings, RUN, registry=registry())
    fake_api.now += timedelta(hours=1)
    execute(settings, RUN, registry=registry(location_ids=[BRUSSELS]))

    active = dict(
        query("select location_id, is_active from gold.dim_location where location_id > 0")
    )
    assert active == {BRUSSELS: True, AMSTERDAM: False}
    # Its facts are still there and still resolve to the place.
    assert (
        scalar(
            query,
            "select count(*) from gold.fact_weather_daily as fact "
            "inner join gold.dim_location as location on fact.location_key = location.location_key "
            f"where location.location_id = {AMSTERDAM}",
        )
        > 0
    )


def test_a_forecast_is_verified_when_the_observation_arrives(settings, fake_api, registry, query):
    execute(settings, RUN, registry=registry())
    verified = (
        "select is_verified, count(*), count(actual_temperature_max_c), "
        "count(temperature_max_error_c) from gold.fact_weather_forecast_daily group by 1 order by 1"
    )
    # Four days ahead for two places, none of them observed yet.
    assert query(verified) == [(False, 8, 0, 0)]

    fake_api.now += timedelta(days=2)
    execute(settings, RUN, registry=registry())

    # Two snapshots now. The first one's day 0 and day 1 have been observed.
    assert query(verified) == [(False, 12, 0, 0), (True, 4, 4, 4)]
    errors = query(
        "select forecast_temperature_max_c - actual_temperature_max_c - temperature_max_error_c "
        "from gold.fact_weather_forecast_daily where is_verified"
    )
    assert all(difference == 0 for (difference,) in errors)


def test_an_unknown_weather_code_warns_and_lands_on_the_unknown_member(
    settings, fake_api, registry, query
):
    fake_api.unknown_weather_code = 42  # not a WMO code in the reference data

    summary = execute(settings, RUN, registry=registry())

    assert summary.status == "succeeded"
    assert query("select distinct weather_code_key from gold.fact_weather_daily") == [(-2,)]
    assert scalar(query, "select count(*) from gold.fact_weather_daily where weather_code = 42") > 0
    warned = query(
        "select node_name, failures from meta.dbt_node_results where status = 'warn' order by 1"
    )
    assert len(warned) == 3  # daily, hourly and forecast weather codes
    assert all("weather_code" in name and failures > 0 for name, failures in warned)
    assert (
        scalar(query, "select nodes_warned from meta.dbt_invocations where command = 'build'") == 3
    )


def test_bad_data_fails_the_run_before_it_reaches_gold(settings, fake_api, registry, query):
    execute(settings, RUN, registry=registry())
    humidity = "select max(relative_humidity_pct) from gold.fact_weather_hourly"
    gold_rows = "select count(*) from gold.fact_weather_hourly"
    good_maximum, good_rows = scalar(query, humidity), scalar(query, gold_rows)
    assert good_maximum <= 100

    # The source starts sending a relative humidity far above 100 percent.
    fake_api.revision = 1000
    fake_api.revised_from = fake_api.now.date() - timedelta(days=2)
    fake_api.now += timedelta(hours=1)
    with pytest.raises(RunFailed, match="dbt build failed"):
        execute(settings, RUN, registry=registry())

    # The raw layer holds what the source sent; the test on staging stopped it there.
    assert (
        scalar(query, "select max(relative_humidity_2m) from raw_openmeteo.weather_hourly") > 1000
    )
    assert scalar(query, humidity) == good_maximum
    assert scalar(query, gold_rows) == good_rows

    run_id, status, error = query(
        "select run_id, status, error from meta.pipeline_runs order by started_at desc limit 1"
    )[0]
    assert (status, error) == ("failed", "RunFailed: dbt build failed with exit code 1.")
    steps = dict(
        query(f"select step, status from meta.pipeline_run_steps where run_id = '{run_id}'")
    )
    assert steps == {
        "ingest:openmeteo": "succeeded",
        "reconcile:openmeteo": "succeeded",
        "dbt:source freshness": "succeeded",
        "dbt:build": "failed",
    }
    build_status, failed, skipped = query(
        "select status, nodes_failed, nodes_skipped from meta.dbt_invocations "
        f"where run_id = '{run_id}' and command = 'build'"
    )[0]
    assert build_status == "failed"
    assert failed >= 1
    assert skipped >= 1  # everything downstream of the failing test
    failing = query(
        "select node_name from meta.dbt_node_results "
        f"where run_id = '{run_id}' and status = 'fail' "
        "and node_name like '%relative_humidity_pct%'"
    )
    assert len(failing) == 1

    # The source corrects itself; the next run repairs the warehouse without help.
    fake_api.revision = 0
    fake_api.now += timedelta(hours=1)
    summary = execute(settings, RUN, registry=registry())
    assert summary.status == "succeeded"
    assert scalar(query, humidity) == good_maximum


def test_a_freshness_check_that_checks_nothing_fails_the_run(settings, registry, monkeypatch):
    from dbt_dlt import orchestrator
    from dbt_dlt.dbt_runner import DbtInvocation

    def dbt_that_selects_nothing(_settings, command):
        moment = datetime(2026, 6, 1, 4, 0)
        return DbtInvocation(
            command=" ".join(command),
            returncode=0,
            started_at=moment,
            finished_at=moment,
            invocation_id="inv-empty",
        )

    monkeypatch.setattr(orchestrator, "run_dbt", dbt_that_selects_nothing)

    with pytest.raises(RunFailed, match="source freshness checked nothing"):
        execute(settings, RunOptions(command="transform", ingest=False), registry=registry())
