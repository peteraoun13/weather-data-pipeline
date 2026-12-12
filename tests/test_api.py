import pytest

from weather_pipeline import common


class FakeResponse:
    def __init__(self, status, result=None):
        self.status_code = status
        self.headers = {"Retry-After": "2"} if status == 429 else {}
        self.result = result

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self):
        return self.result


@pytest.mark.parametrize("retry_status,expected_delay", [(429, 2), (503, 1)])
def test_api_retries_transient_errors(monkeypatch, retry_status, expected_delay):
    responses = iter([FakeResponse(retry_status), FakeResponse(200, {"ok": True})])
    calls = []
    delays = []
    monkeypatch.setattr(common.requests, "get", lambda url, params, timeout:
                        calls.append((url, params, timeout)) or next(responses))
    monkeypatch.setattr(common.time, "sleep", delays.append)

    assert common.get_json("https://example.test/api", {"city": "paris"}) == {"ok": True}
    assert len(calls) == 2
    assert calls[0][2] == (5, 20)
    assert delays == [expected_delay]
