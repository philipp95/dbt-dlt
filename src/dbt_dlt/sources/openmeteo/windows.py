"""Which dates to request from the API on a given run.

The scheduled load and a backfill share this code: a backfill is the same run
with an explicit start and end date.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo


def last_complete_day(now_utc: datetime, timezone: str = "UTC") -> date:
    """Yesterday on the given clock: the newest day that has fully passed."""
    return now_utc.astimezone(ZoneInfo(timezone)).date() - timedelta(days=1)


def resolve_window(
    *,
    configured_start: date,
    newest_allowed: date,
    watermark: date | None,
    lookback_days: int,
    start_override: date | None = None,
    end_override: date | None = None,
) -> tuple[date, date] | None:
    """Return the inclusive `(start, end)` to request, or None when nothing is due.

    Without overrides the window starts `lookback_days` before the newest day
    already loaded (the watermark), so late revisions are merged again, and it
    never reaches back before the configured start. The first run has no
    watermark and loads everything from the configured start.
    """
    end = min(end_override, newest_allowed) if end_override else newest_allowed
    if start_override is not None:
        start = start_override
    elif watermark is None:
        start = configured_start
    else:
        start = max(configured_start, watermark - timedelta(days=lookback_days))
    if start > end:
        return None
    return start, end


def chunk_window(start: date, end: date, max_days: int) -> Iterator[tuple[date, date]]:
    """Split an inclusive window into consecutive pieces of at most `max_days` days."""
    if max_days < 1:
        raise ValueError("max_days must be at least 1")
    chunk_start = start
    while chunk_start <= end:
        chunk_end = min(end, chunk_start + timedelta(days=max_days - 1))
        yield chunk_start, chunk_end
        chunk_start = chunk_end + timedelta(days=1)
