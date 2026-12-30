"""The framework side of ingestion: sources are plugged in through the registry."""

from __future__ import annotations

from typing import Any

import dlt
import pytest

from dbt_dlt.orchestrator import RunFailed, RunOptions, execute, select_sources
from dbt_dlt.sources import REGISTRY, SourceSpec

INGEST = RunOptions(command="ingest", transform=False)

READINGS = [
    {"sensor_id": 1, "reading": 20.5},
    {"sensor_id": 2, "reading": 21.0},
    {"sensor_id": 3, "reading": 19.5},
]


FROZEN = {"tables": "evolve", "columns": "freeze", "data_type": "freeze"}


def sensors_spec(extra_column: bool = False) -> SourceSpec:
    """A second, minimal source: everything a new source has to provide."""
    columns = {
        "sensor_id": {"data_type": "bigint", "nullable": False},
        "reading": {"data_type": "double"},
    }
    if extra_column:
        columns["battery_pct"] = {"data_type": "bigint"}

    def build(*, stats: Any, **_: Any) -> Any:
        @dlt.resource(
            name="readings", primary_key="sensor_id", write_disposition="merge", columns=columns
        )
        def readings() -> Any:
            for row in READINGS:
                stats.record("readings", row)
                yield {**row, "battery_pct": 80} if extra_column else row

        return dlt.source(lambda: readings, name="sensors", schema_contract=FROZEN)()

    return SourceSpec(
        name="sensors",
        description="Test source.",
        resources=("readings",),
        control_columns={"readings": "reading"},
        build=build,
    )


def test_the_shipped_registry_holds_the_open_meteo_source():
    assert list(REGISTRY) == ["openmeteo"]
    spec = REGISTRY["openmeteo"]
    assert spec.dataset_name == "raw_openmeteo"
    assert set(spec.control_columns) == set(spec.resources)


def test_a_source_must_name_a_control_column_for_every_table():
    with pytest.raises(ValueError, match="no control column for: \\['readings'\\]"):
        SourceSpec(
            name="broken",
            description="",
            resources=("readings",),
            control_columns={},
            build=lambda **_: None,
        )


def test_selection_defaults_to_every_source_and_table():
    registry = {**REGISTRY, "sensors": sensors_spec()}
    selection = select_sources(registry, (), ())
    assert [(spec.name, tables) for spec, tables in selection] == [
        ("openmeteo", REGISTRY["openmeteo"].resources),
        ("sensors", ("readings",)),
    ]


def test_selection_by_source_and_by_table():
    registry = {**REGISTRY, "sensors": sensors_spec()}
    assert [spec.name for spec, _ in select_sources(registry, ("sensors",), ())] == ["sensors"]
    # A table name picks the source that owns it; sources without a match are left out.
    selection = select_sources(registry, (), ("weather_daily", "readings"))
    assert [(spec.name, tables) for spec, tables in selection] == [
        ("openmeteo", ("weather_daily",)),
        ("sensors", ("readings",)),
    ]


def test_unknown_names_are_refused():
    with pytest.raises(ValueError, match="Unknown source"):
        select_sources(REGISTRY, ("salesforce",), ())
    with pytest.raises(ValueError, match="Unknown resource"):
        select_sources(REGISTRY, (), ("weather_weekly",))
    with pytest.raises(ValueError, match="Unknown resource"):
        select_sources(REGISTRY, ("openmeteo",), ("readings",))


def test_a_second_source_is_loaded_and_reconciled_like_the_first(settings, registry, query):
    sources = {**registry(), "sensors": sensors_spec()}

    summary = execute(settings, INGEST, registry=sources)

    assert [step.step for step in summary.steps] == [
        "ingest:openmeteo",
        "reconcile:openmeteo",
        "ingest:sensors",
        "reconcile:sensors",
    ]
    assert query("select count(*), sum(reading) from raw_sensors.readings") == [(3, 61.0)]
    reconciled = query(
        "select source_name, table_name, rows_extracted, rows_loaded, control_total_loaded, status "
        "from meta.load_reconciliation where source_name = 'sensors'"
    )
    assert reconciled == [("sensors", "readings", 3, 3, 61.0, "ok")]
    assert query("select count(distinct source_name) from meta.load_reconciliation") == [(2,)]


def test_one_source_can_run_on_its_own(settings, registry, query):
    sources = {**registry(), "sensors": sensors_spec()}

    summary = execute(
        settings,
        RunOptions(command="ingest", transform=False, sources=("sensors",)),
        registry=sources,
    )

    assert [step.step for step in summary.steps] == ["ingest:sensors", "reconcile:sensors"]
    schemas = query("select schema_name from information_schema.schemata")
    assert ("raw_sensors",) in schemas
    assert ("raw_openmeteo",) not in schemas


def test_a_changed_source_contract_needs_an_explicit_go_ahead(settings, query):
    sensors_only = RunOptions(command="ingest", transform=False, sources=("sensors",))
    execute(settings, sensors_only, registry={"sensors": sensors_spec()})

    # The source now declares and sends an extra column. The raw table is frozen.
    changed = {"sensors": sensors_spec(extra_column=True)}
    with pytest.raises(RunFailed, match="battery_pct"):
        execute(settings, sensors_only, registry=changed)
    columns = "select column_name from information_schema.columns where table_name = 'readings'"
    assert ("battery_pct",) not in query(columns)

    # One run with the go-ahead adds the column; after that the table is frozen again.
    execute(
        settings,
        RunOptions(
            command="ingest", transform=False, sources=("sensors",), allow_schema_change=True
        ),
        registry=changed,
    )
    assert query("select sensor_id, battery_pct from raw_sensors.readings order by 1") == [
        (1, 80),
        (2, 80),
        (3, 80),
    ]
    execute(settings, sensors_only, registry=changed)
