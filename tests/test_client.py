import pytest

from dbt_dlt.sources.openmeteo.client import (
    RATE_LIMIT_WAIT_SECONDS,
    OpenMeteoClient,
    OpenMeteoError,
    request_weight,
)


class Response:
    def __init__(self, status_code, payload):
        self.status_code = status_code
        self._payload = payload

    def json(self):
        if isinstance(self._payload, Exception):
            raise self._payload
        return self._payload


class Session:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.requests = []

    def get(self, url, **kwargs):
        self.requests.append((url, kwargs))
        return self.responses.pop(0)


def client(session, **options):
    pauses = []
    return OpenMeteoClient(session=session, sleep=pauses.append, **options), pauses


def test_a_request_counts_for_more_when_it_asks_for_more():
    assert request_weight() == 1.0
    assert request_weight(variables=10, days=14) == 1.0
    assert request_weight(variables=20, days=14) == 2.0
    assert request_weight(variables=10, days=28) == 2.0
    assert request_weight(variables=17, days=366) == pytest.approx(1.7 * 366 / 14)


def test_requests_are_spaced_in_proportion_to_their_weight():
    api, pauses = client(
        Session(Response(200, {}), Response(200, {}), Response(200, {})), calls_per_minute=60
    )

    api.get_json("u", {}, weight=3.0)
    assert pauses == []  # nothing to wait for before the first request, or after the last
    api.get_json("u", {})
    api.get_json("u", {})

    assert pauses == [3.0, 1.0]
    assert (api.request_count, api.weighted_calls) == (3, 5.0)


def test_pacing_can_be_switched_off():
    api, pauses = client(Session(Response(200, {}), Response(200, {})), calls_per_minute=None)
    api.get_json("u", {}, weight=50)
    api.get_json("u", {}, weight=50)
    assert pauses == []


def test_a_rate_limit_is_waited_out_and_tried_again():
    session = Session(
        Response(429, {"error": True, "reason": "Minutely limit"}), Response(200, {"ok": 1})
    )
    api, pauses = client(session, calls_per_minute=None)

    assert api.get_json("u", {}) == {"ok": 1}
    assert pauses == [RATE_LIMIT_WAIT_SECONDS]
    assert len(session.requests) == 2


def test_a_rate_limit_that_does_not_lift_fails_with_the_reason():
    limited = Response(429, {"error": True, "reason": "Daily API request limit exceeded."})
    api, pauses = client(Session(limited, limited, limited), calls_per_minute=None)

    with pytest.raises(OpenMeteoError, match="HTTP 429: Daily API request limit exceeded"):
        api.get_json("u", {})
    assert pauses == [RATE_LIMIT_WAIT_SECONDS] * 2


def test_the_reason_given_by_the_api_is_in_the_error():
    bad_request = Response(400, {"error": True, "reason": "Invalid value for daily"})
    api, _ = client(Session(bad_request), calls_per_minute=None)
    with pytest.raises(OpenMeteoError, match="HTTP 400: Invalid value for daily"):
        api.get_json("https://api.example/v1/forecast", {"daily": "x"})


@pytest.mark.parametrize(
    ("response", "message"),
    [
        (Response(200, ValueError("no json")), "non-JSON body"),
        (Response(200, [1, 2]), "expected an object"),
        (Response(200, {"error": True}), "no reason given"),
    ],
)
def test_an_unusable_answer_is_an_error(response, message):
    api, _ = client(Session(response), calls_per_minute=None)
    with pytest.raises(OpenMeteoError, match=message):
        api.get_json("u", {})
