import json
import math
import os
import time
from datetime import datetime, timezone

import requests
from confluent_kafka.admin import AdminClient, NewTopic


STATIONS = {
    "paris": (48.8566, 2.3522),
    "lyon": (45.7640, 4.8357),
    "marseille": (43.2965, 5.3698),
}
TOPIC = "weather.measurements"
REJECT_TOPIC = "weather.rejected"


def db_dsn():
    return os.getenv("DATABASE_URL", "postgresql://weather@postgres:5432/weather")


def kafka_host():
    return os.getenv("KAFKA_BOOTSTRAP", "kafka:19092")


def redis_url():
    return os.getenv("REDIS_URL", "redis://redis:6379/0")


def utc_now():
    return datetime.now(timezone.utc)


def normalize(row):
    if not isinstance(row, dict):
        raise ValueError("measurement must be a JSON object")
    station = row.get("station_id")
    if station not in STATIONS:
        raise ValueError("unknown station_id")
    try:
        timestamp = datetime.fromisoformat(row["observed_at"].replace("Z", "+00:00"))
    except (KeyError, AttributeError, ValueError) as exc:
        raise ValueError("invalid observed_at") from exc
    if timestamp.tzinfo is None:
        raise ValueError("observed_at must include UTC offset")
    timestamp = timestamp.astimezone(timezone.utc)

    def number(name, required=False):
        value = row.get(name)
        if value is None and not required:
            return None
        try:
            result = float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"invalid {name}") from exc
        if not math.isfinite(result):
            raise ValueError(f"invalid {name}")
        return result

    temperature = number("temperature_c", required=True)
    humidity = number("humidity_pct")
    wind = number("wind_kmh")
    if humidity is not None and not 0 <= humidity <= 100:
        raise ValueError("humidity_pct outside 0..100")
    if wind is not None and wind < 0:
        raise ValueError("wind_kmh negative")
    source = row.get("source")
    if source not in {"archive", "current", "simulation"}:
        raise ValueError("invalid source")
    return {
        "station_id": station,
        "observed_at": timestamp.isoformat().replace("+00:00", "Z"),
        "temperature_c": temperature,
        "humidity_pct": humidity,
        "wind_kmh": wind,
        "source": source,
    }


def get_json(url, params):
    for attempt in range(5):
        try:
            response = requests.get(url, params=params, timeout=(5, 20))
            if response.status_code == 429 or 500 <= response.status_code < 600:
                if attempt < 4:
                    retry_after = response.headers.get("Retry-After", "")
                    delay = int(retry_after) if retry_after.isdigit() else min(2 ** attempt, 16)
                    time.sleep(min(delay, 30))
                    continue
            response.raise_for_status()
            return response.json()
        except (requests.Timeout, requests.ConnectionError):
            if attempt == 4:
                raise
            time.sleep(min(2 ** attempt, 16))
    raise RuntimeError("API retry limit reached")


def ensure_topics():
    while True:
        try:
            admin = AdminClient({"bootstrap.servers": kafka_host()})
            existing = admin.list_topics(timeout=5).topics
            missing = [NewTopic(name, num_partitions=3, replication_factor=1)
                       for name in (TOPIC, REJECT_TOPIC) if name not in existing]
            if missing:
                for future in admin.create_topics(missing).values():
                    future.result(10)
            return
        except Exception as exc:
            print(f"Waiting for Kafka: {exc}", flush=True)
            time.sleep(3)


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
