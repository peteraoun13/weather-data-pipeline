import argparse
import json
import os
import time
from pathlib import Path

from confluent_kafka import Producer

from weather_pipeline.common import STATIONS, TOPIC, encode, ensure_topics, get_json, kafka_host, normalize, utc_now


def publish(producer, row):
    normalized = normalize(row)
    errors = []
    producer.produce(TOPIC, key=normalized["station_id"], value=encode(normalized),
                     on_delivery=lambda err, msg: errors.append(err) if err else None)
    if producer.flush(10) != 0:
        raise RuntimeError("Kafka delivery timeout")
    if errors:
        raise RuntimeError(f"Kafka delivery failed: {errors[0]}")
    print(f"published {normalized['station_id']} {normalized['observed_at']}", flush=True)


def current_row(station_id, latitude, longitude):
    result = get_json(
        "https://api.open-meteo.com/v1/forecast",
        {"latitude": latitude, "longitude": longitude,
         "current": "temperature_2m,relative_humidity_2m,wind_speed_10m",
         "timezone": "GMT"},
    )
    current = result["current"]
    return {"station_id": station_id, "observed_at": current["time"] + "+00:00",
            "temperature_c": current["temperature_2m"],
            "humidity_pct": current.get("relative_humidity_2m"),
            "wind_kmh": current.get("wind_speed_10m"), "source": "current"}


def simulation_rows():
    path = Path("/app/fixtures/simulation.jsonl")
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--simulation", action="store_true")
    args = parser.parse_args()
    simulation = args.simulation or os.getenv("SIMULATION", "0") == "1"
    ensure_topics()
    producer = Producer({"bootstrap.servers": kafka_host(), "enable.idempotence": True})
    interval = 1 if simulation else max(60, int(os.getenv("POLL_SECONDS", "900")))
    fixtures = simulation_rows() if simulation else None
    index = 0
    while True:
        if simulation:
            row = dict(fixtures[index % len(fixtures)])
            # Each event has a fresh timestamp so offline replay makes visible progress.
            row["observed_at"] = utc_now().isoformat()
            row["source"] = "simulation"
            try:
                publish(producer, row)
            except Exception as exc:
                print(f"simulation publish failed: {exc}", flush=True)
            index += 1
        else:
            for station_id, (latitude, longitude) in STATIONS.items():
                try:
                    publish(producer, current_row(station_id, latitude, longitude))
                except Exception as exc:
                    print(f"{station_id}: current fetch/publish failed: {exc}", flush=True)
        time.sleep(interval)


if __name__ == "__main__":
    main()
