from datetime import datetime

from dbt_dlt.dbt_runner import (
    DbtInvocation,
    _fresh,
    _node_rows,
    invocation_row,
    node_result_rows,
)

STARTED = datetime(2026, 6, 1, 4, 0, 0)

MANIFEST = {
    "nodes": {
        "model.dbt_dlt.fact_weather_daily": {
            "name": "fact_weather_daily",
            "resource_type": "model",
            "config": {"materialized": "table"},
            "schema": "gold",
            "relation_name": '"warehouse"."gold"."fact_weather_daily"',
        },
        "test.dbt_dlt.not_null_x": {"name": "not_null_x", "resource_type": "test", "config": {}},
    },
    "sources": {},
    "exposures": {},
}

RESULTS = [
    {
        "unique_id": "model.dbt_dlt.fact_weather_daily",
        "status": "success",
        "execution_time": 0.07,
        "adapter_response": {"rows_affected": 40},
        "message": "OK 40",
        "failures": None,
        "timing": [
            {
                "name": "execute",
                "started_at": "2026-06-01T04:00:02.500000Z",
                "completed_at": "2026-06-01T04:00:02.570000Z",
            }
        ],
    },
    {"unique_id": "test.dbt_dlt.not_null_x", "status": "fail", "failures": 3, "timing": []},
    {"unique_id": "test.dbt_dlt.unknown_in_manifest", "status": "warn", "failures": 1},
    {"unique_id": "model.dbt_dlt.downstream", "status": "skipped"},
    {"unique_id": "exposure.dbt_dlt.weather_semantic_model", "status": "no-op"},
]


def invocation(**changes):
    values = {
        "command": "build",
        "returncode": 1,
        "started_at": STARTED,
        "finished_at": datetime(2026, 6, 1, 4, 0, 5),
        "invocation_id": "inv-1",
        "dbt_version": "1.12.8",
        "elapsed_seconds": 3.2,
        "node_results": _node_rows(RESULTS, MANIFEST),
    }
    return DbtInvocation(**{**values, **changes})


def test_node_results_are_enriched_from_the_manifest():
    rows = {row["unique_id"]: row for row in _node_rows(RESULTS, MANIFEST)}
    model = rows["model.dbt_dlt.fact_weather_daily"]
    assert model["node_name"] == "fact_weather_daily"
    assert model["materialization"] == "table"
    assert model["schema_name"] == "gold"
    assert model["rows_affected"] == 40
    assert model["started_at"] == datetime(2026, 6, 1, 4, 0, 2, 500000)
    assert rows["test.dbt_dlt.not_null_x"]["failures"] == 3
    # A node the manifest does not know still gets a usable name and type.
    unknown = rows["test.dbt_dlt.unknown_in_manifest"]
    assert (unknown["node_name"], unknown["resource_type"]) == ("unknown_in_manifest", "test")


def test_an_invocation_is_summarised_by_status():
    row = invocation_row(invocation(), run_id="run-1", target="duckdb")
    assert row["status"] == "failed"
    # The exposure counts as succeeded: nothing to build, nothing wrong.
    assert (row["nodes_total"], row["nodes_succeeded"]) == (5, 2)
    assert (row["nodes_warned"], row["nodes_failed"], row["nodes_skipped"]) == (1, 1, 1)
    assert (row["invocation_id"], row["run_id"], row["target"]) == ("inv-1", "run-1", "duckdb")


def test_node_rows_carry_the_invocation_and_run():
    rows = node_result_rows(invocation(), run_id="run-1")
    assert len(rows) == 5
    assert {(row["invocation_id"], row["run_id"]) for row in rows} == {("inv-1", "run-1")}


def test_an_invocation_without_artifacts_writes_no_audit_rows():
    crashed = invocation(invocation_id=None, node_results=[])
    assert invocation_row(crashed, run_id="run-1", target="duckdb") is None
    assert node_result_rows(crashed, run_id="run-1") == []


def test_only_artifacts_of_the_command_that_just_ran_are_read():
    assert _fresh({"metadata": {"generated_at": "2026-06-01T04:00:03.000000Z"}}, STARTED)
    assert not _fresh({"metadata": {"generated_at": "2026-05-31T04:00:03.000000Z"}}, STARTED)
    assert not _fresh(None, STARTED)
    assert not _fresh({"metadata": {}}, STARTED)
