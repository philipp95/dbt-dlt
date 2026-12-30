"""A thin HTTP client for the Open-Meteo APIs.

It does three things on top of a plain GET:

- Retries with backoff on timeouts and HTTP 5xx, through dlt's requests helper.
- Paces requests. The free tier allows 600 calls a minute, and a request for
  more than 10 variables or more than two weeks counts as several calls. Each
  request is followed by a pause in proportion to its weight, so even a large
  backfill stays under the limit. A rate-limit response (HTTP 429) is waited
  out for a minute and tried again.
- Reads the API's own error text. Open-Meteo answers a bad request with HTTP
  400 and a JSON body holding the reason.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any, Protocol

from dlt.sources.helpers import requests as dlt_requests

logger = logging.getLogger(__name__)

REQUEST_TIMEOUT_SECONDS = 60
RETRIED_STATUS_CODES = (500, 502, 503, 504)

DEFAULT_CALLS_PER_MINUTE = 400.0
RATE_LIMIT_WAIT_SECONDS = 61.0
RATE_LIMIT_ATTEMPTS = 3


class OpenMeteoError(RuntimeError):
    """The API refused a request or returned something we cannot use."""


class SessionLike(Protocol):
    def get(self, url: str, **kwargs: Any) -> Any: ...


def request_weight(variables: int = 1, days: int = 1) -> float:
    """How many calls Open-Meteo counts one request as."""
    return max(1.0, variables / 10) * max(1.0, days / 14)


class OpenMeteoClient:
    def __init__(
        self,
        session: SessionLike | None = None,
        calls_per_minute: float | None = DEFAULT_CALLS_PER_MINUTE,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if session is None:
            # raise_for_status is off so that the API's own error text can be read,
            # and 429 is left out of the retried codes: it is handled below.
            session = dlt_requests.Client(
                request_timeout=REQUEST_TIMEOUT_SECONDS,
                raise_for_status=False,
                status_codes=RETRIED_STATUS_CODES,
            ).session
        self._session = session
        self._calls_per_minute = calls_per_minute
        self._sleep = sleep
        self._owed_pause = 0.0
        self.request_count = 0
        self.weighted_calls = 0.0

    def get_json(self, url: str, params: dict[str, Any], weight: float = 1.0) -> dict[str, Any]:
        """GET a JSON object. `weight` is the number of calls the API counts this request as."""
        if self._owed_pause:
            self._sleep(self._owed_pause)
            self._owed_pause = 0.0

        for attempt in range(1, RATE_LIMIT_ATTEMPTS + 1):
            self.request_count += 1
            response = self._session.get(url, params=params)
            if response.status_code != 429 or attempt == RATE_LIMIT_ATTEMPTS:
                break
            logger.warning(
                "Open-Meteo rate limit reached; waiting %.0f seconds (attempt %d of %d).",
                RATE_LIMIT_WAIT_SECONDS,
                attempt,
                RATE_LIMIT_ATTEMPTS,
            )
            self._sleep(RATE_LIMIT_WAIT_SECONDS)

        self.weighted_calls += weight
        if self._calls_per_minute:
            self._owed_pause = weight * 60.0 / self._calls_per_minute

        try:
            payload = response.json()
        except ValueError as exc:
            raise OpenMeteoError(
                f"{url} returned HTTP {response.status_code} with a non-JSON body"
            ) from exc
        if response.status_code != 200 or (isinstance(payload, dict) and payload.get("error")):
            reason = payload.get("reason") if isinstance(payload, dict) else None
            raise OpenMeteoError(
                f"{url} returned HTTP {response.status_code}: {reason or 'no reason given'} "
                f"(params: {params})"
            )
        if not isinstance(payload, dict):
            raise OpenMeteoError(
                f"{url} returned a JSON {type(payload).__name__}, expected an object"
            )
        return payload
