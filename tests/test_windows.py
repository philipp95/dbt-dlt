from datetime import UTC, date, datetime

import pytest

from dbt_dlt.sources.openmeteo.windows import chunk_window, last_complete_day, resolve_window

START = date(2026, 1, 1)
YESTERDAY = date(2026, 6, 14)


def window(**overrides):
    arguments = {
        "configured_start": START,
        "newest_allowed": YESTERDAY,
        "watermark": None,
        "lookback_days": 7,
    }
    return resolve_window(**{**arguments, **overrides})


def test_first_run_loads_everything_from_the_configured_start():
    assert window() == (START, YESTERDAY)


def test_incremental_run_rereads_the_lookback_window():
    assert window(watermark=date(2026, 6, 13)) == (date(2026, 6, 6), YESTERDAY)


def test_lookback_never_reaches_before_the_configured_start():
    assert window(watermark=date(2026, 1, 3)) == (START, YESTERDAY)


def test_zero_lookback_restarts_at_the_watermark():
    assert window(watermark=YESTERDAY, lookback_days=0) == (YESTERDAY, YESTERDAY)


def test_backfill_overrides_replace_the_incremental_window():
    backfill = window(
        watermark=date(2026, 6, 13),
        start_override=date(2024, 3, 1),
        end_override=date(2024, 3, 31),
    )
    assert backfill == (date(2024, 3, 1), date(2024, 3, 31))


def test_end_override_cannot_pass_the_newest_complete_day():
    assert window(end_override=date(2030, 1, 1)) == (START, YESTERDAY)


def test_nothing_is_due_when_the_start_is_after_the_end():
    assert window(configured_start=date(2026, 6, 15)) is None
    assert window(start_override=date(2026, 7, 1)) is None


def test_last_complete_day_follows_the_location_clock():
    # 23:30 UTC on 14 June is already 15 June in Brussels and still 14 June in New York.
    moment = datetime(2026, 6, 14, 23, 30, tzinfo=UTC)
    assert last_complete_day(moment) == date(2026, 6, 13)
    assert last_complete_day(moment, "Europe/Brussels") == date(2026, 6, 14)
    assert last_complete_day(moment, "America/New_York") == date(2026, 6, 13)


def test_chunks_cover_the_window_without_gaps_or_overlap():
    chunks = list(chunk_window(date(2026, 1, 1), date(2026, 1, 10), 4))
    assert chunks == [
        (date(2026, 1, 1), date(2026, 1, 4)),
        (date(2026, 1, 5), date(2026, 1, 8)),
        (date(2026, 1, 9), date(2026, 1, 10)),
    ]


def test_chunk_size_must_be_positive():
    with pytest.raises(ValueError, match="at least 1"):
        list(chunk_window(START, YESTERDAY, 0))
