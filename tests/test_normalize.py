import pytest

from weather_pipeline.common import normalize


def test_timezone_is_converted_to_utc():
    row = {"station_id": "paris", "observed_at": "2026-12-12T13:00:00+01:00",
           "temperature_c": "11.5", "humidity_pct": 70, "wind_kmh": None,
           "source": "current"}
    result = normalize(row)
    assert result["observed_at"] == "2026-12-12T12:00:00Z"
    assert result["temperature_c"] == 11.5


@pytest.mark.parametrize("bad", [
    [],
    {"station_id": "paris", "observed_at": "bad"},
    {"station_id": "other", "observed_at": "2026-12-12T12:00:00Z"},
    {"station_id": "paris", "observed_at": "2026-12-12T12:00:00Z",
     "temperature_c": 10, "humidity_pct": 110, "source": "current"},
])
def test_invalid_payloads_are_rejected(bad):
    with pytest.raises(ValueError):
        normalize(bad)
