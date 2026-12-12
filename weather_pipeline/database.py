import json
import time

import psycopg
from psycopg.types.json import Jsonb

from weather_pipeline.common import db_dsn


UPSERT = """
INSERT INTO measurements
    (station_id, observed_at, temperature_c, humidity_pct, wind_kmh, source)
VALUES (%(station_id)s, %(observed_at)s, %(temperature_c)s,
        %(humidity_pct)s, %(wind_kmh)s, %(source)s)
ON CONFLICT (station_id, observed_at) DO UPDATE SET
    temperature_c = EXCLUDED.temperature_c,
    humidity_pct = EXCLUDED.humidity_pct,
    wind_kmh = EXCLUDED.wind_kmh,
    source = EXCLUDED.source
"""


def connect_forever():
    while True:
        try:
            return psycopg.connect(db_dsn())
        except psycopg.OperationalError as exc:
            print(f"Waiting for PostgreSQL: {exc}", flush=True)
            time.sleep(3)


def save_measurement(conn, row):
    with conn.transaction():
        conn.execute(UPSERT, row)


def save_reject(conn, source, reason, payload):
    with conn.transaction():
        conn.execute(
            "INSERT INTO rejected_measurements (source, reason, payload) VALUES (%s, %s, %s)",
            (source, reason, Jsonb(payload)),
        )
