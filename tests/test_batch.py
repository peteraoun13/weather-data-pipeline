import json
from datetime import datetime, timezone

import pytest

from weather_pipeline import batch


class FakeCursor:
    def __init__(self, last):
        self.last = last

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, query, parameters):
        assert "source='archive'" in query
        assert parameters == ("paris",)

    def fetchone(self):
        return (self.last,)


class FakeConnection:
    def __init__(self, last=None):
        self.last = last

    def cursor(self):
        return FakeCursor(self.last)


@pytest.mark.parametrize("last,expected_start,expected_saved", [
    (None, "2026-11-07", ["2026-12-10T00:00:00Z", "2026-12-10T01:00:00Z"]),
    (datetime(2026, 12, 10, 0, tzinfo=timezone.utc), "2026-12-10",
     ["2026-12-10T01:00:00Z"]),
])
def test_historical_import_keeps_raw_data_and_skips_loaded_hours(
    monkeypatch, tmp_path, last, expected_start, expected_saved
):
    response = {"hourly": {
        "time": ["2026-12-10T00:00", "2026-12-10T01:00"],
        "temperature_2m": [10, 11],
        "relative_humidity_2m": [60, 61],
        "wind_speed_10m": [5, 6],
    }}
    requests = []
    saved = []
    monkeypatch.setattr(batch, "utc_now", lambda: datetime(2026, 12, 12, tzinfo=timezone.utc))
    monkeypatch.setattr(batch, "get_json", lambda url, params: requests.append(params) or response)
    monkeypatch.setattr(batch, "save_measurement", lambda conn, row: saved.append(row))
    monkeypatch.setattr(batch, "save_reject", lambda *args: pytest.fail("valid row rejected"))

    batch.import_station(FakeConnection(last), "paris", 48.8566, 2.3522, tmp_path)

    assert requests[0]["start_date"] == expected_start
    assert requests[0]["end_date"] == "2026-12-11"
    assert [row["observed_at"] for row in saved] == expected_saved
    assert json.loads((tmp_path / "paris.jsonl").read_text(encoding="utf-8")) == response


def test_invalid_historical_measurement_is_rejected(monkeypatch, tmp_path):
    response = {"hourly": {
        "time": ["2026-12-10T00:00"],
        "temperature_2m": [None],
        "relative_humidity_2m": [60],
        "wind_speed_10m": [5],
    }}
    rejected = []
    monkeypatch.setattr(batch, "utc_now", lambda: datetime(2026, 12, 12, tzinfo=timezone.utc))
    monkeypatch.setattr(batch, "get_json", lambda url, params: response)
    monkeypatch.setattr(batch, "save_measurement", lambda *args: pytest.fail("invalid row saved"))
    monkeypatch.setattr(batch, "save_reject", lambda *args: rejected.append(args))

    batch.import_station(FakeConnection(), "paris", 48.8566, 2.3522, tmp_path)

    assert len(rejected) == 1
    assert rejected[0][1] == "archive"
    assert "temperature_c" in rejected[0][2]
