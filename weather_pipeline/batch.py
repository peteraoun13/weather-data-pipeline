"""Incremental historical import; raw responses are retained before transformation."""
import argparse
import json
import os
from datetime import timedelta
from pathlib import Path

from weather_pipeline.common import STATIONS, get_json, normalize, utc_now
from weather_pipeline.database import connect_forever, save_measurement, save_reject


def import_station(conn, station_id, latitude, longitude, raw_dir):
    with conn.cursor() as cursor:
        cursor.execute(
            "SELECT max(observed_at) FROM measurements WHERE station_id=%s AND source='archive'",
            (station_id,),
        )
        last = cursor.fetchone()[0]
    today = utc_now().date()
    start = (last + timedelta(hours=1)).date() if last else today - timedelta(days=35)
    end = today - timedelta(days=1)
    if start > end:
        print(f"{station_id}: already current", flush=True)
        return
    response = get_json(
        "https://archive-api.open-meteo.com/v1/archive",
        {"latitude": latitude, "longitude": longitude, "start_date": start.isoformat(),
         "end_date": end.isoformat(), "hourly": "temperature_2m,relative_humidity_2m,wind_speed_10m",
         "timezone": "GMT", "models": "ecmwf_ifs"},
    )
    raw_dir.mkdir(parents=True, exist_ok=True)
    with (raw_dir / f"{station_id}.jsonl").open("a", encoding="utf-8") as file:
        file.write(json.dumps(response, ensure_ascii=False) + "\n")
    hourly = response.get("hourly") or {}
    times = hourly.get("time") or []
    if not times:
        raise ValueError(f"{station_id}: empty hourly response")
    for index, timestamp in enumerate(times):
        row = {"station_id": station_id, "observed_at": timestamp + "+00:00",
               "temperature_c": None, "humidity_pct": None, "wind_kmh": None,
               "source": "archive"}
        try:
            row["temperature_c"] = hourly["temperature_2m"][index]
            row["humidity_pct"] = hourly["relative_humidity_2m"][index]
            row["wind_kmh"] = hourly["wind_speed_10m"][index]
            normalized = normalize(row)
            if last and normalized["observed_at"] <= last.isoformat().replace("+00:00", "Z"):
                continue
            save_measurement(conn, normalized)
        except (ValueError, IndexError, TypeError, KeyError) as exc:
            save_reject(conn, "archive", str(exc), row)
    print(f"{station_id}: imported {len(times)} hourly records", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-dir", default=os.getenv("RAW_DIR", "/app/raw"))
    args = parser.parse_args()
    with connect_forever() as conn:
        for station_id, (latitude, longitude) in STATIONS.items():
            try:
                import_station(conn, station_id, latitude, longitude, Path(args.raw_dir))
            except Exception as exc:
                print(f"{station_id}: import failed: {exc}", flush=True)


if __name__ == "__main__":
    main()
