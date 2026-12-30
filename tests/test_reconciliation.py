from types import SimpleNamespace

import dlt
import pytest

from dbt_dlt.destinations import build_pipeline
from dbt_dlt.reconciliation import ReconciliationError, raise_on_mismatch, reconcile_load

ROWS = [
    {"location_id": 1, "temperature": 10.5},
    {"location_id": 2, "temperature": 11.25},
    {"location_id": 3, "temperature": None},
]


@pytest.fixture
def loaded(settings):
    pipeline = build_pipeline(
        settings, pipeline_name="reconciliation_test", dataset_name="raw_test"
    )
    load_info = pipeline.run(dlt.resource(ROWS, name="measurements"))
    return pipeline, load_info.loads_ids


def reconcile(loaded, rows, control_total):
    pipeline, load_ids = loaded
    return reconcile_load(
        pipeline,
        source_name="test",
        tables=["measurements"],
        load_ids=load_ids,
        extracted={"measurements": SimpleNamespace(rows=rows, control_total=control_total)},
        control_columns={"measurements": "temperature"},
        normalized_counts={"measurements": 3},
    )


def test_a_load_that_matches_its_source_reconciles(loaded):
    (result,) = reconcile(loaded, rows=3, control_total=21.75)
    assert (result.status, result.rows_loaded, result.control_total_loaded) == ("ok", 3, 21.75)
    raise_on_mismatch([result])


def test_a_lost_row_is_a_mismatch(loaded):
    results = reconcile(loaded, rows=4, control_total=21.75)
    assert results[0].status == "mismatch"
    with pytest.raises(ReconciliationError, match=r"test\.measurements: extracted 4 rows"):
        raise_on_mismatch(results)


def test_an_altered_value_is_a_mismatch(loaded):
    results = reconcile(loaded, rows=3, control_total=21.76)
    assert results[0].status == "mismatch"


def test_summation_order_noise_is_not_a_mismatch(loaded):
    assert reconcile(loaded, rows=3, control_total=21.75 + 1e-12)[0].status == "ok"


def test_a_table_that_was_not_loaded_reconciles_against_nothing(loaded):
    pipeline, load_ids = loaded
    (result,) = reconcile_load(
        pipeline,
        source_name="test",
        tables=["never_loaded"],
        load_ids=load_ids,
        extracted={},
        control_columns={"never_loaded": "temperature"},
        normalized_counts={},
    )
    assert (result.status, result.rows_extracted, result.rows_loaded) == ("ok", 0, 0)


def test_a_run_without_a_load_package_reconciles_against_nothing(loaded):
    pipeline, _ = loaded
    (result,) = reconcile_load(
        pipeline,
        source_name="test",
        tables=["measurements"],
        load_ids=[],
        extracted={},
        control_columns={"measurements": "temperature"},
        normalized_counts={},
    )
    assert (result.status, result.load_id, result.rows_loaded) == ("ok", None, 0)
