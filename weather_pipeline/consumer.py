import json
import time

import redis
from confluent_kafka import Consumer, Producer, TopicPartition

from weather_pipeline.common import REJECT_TOPIC, TOPIC, encode, ensure_topics, kafka_host, normalize, redis_url
from weather_pipeline.database import connect_forever, save_measurement


LATEST_LUA = """
local old = redis.call('GET', KEYS[1])
if old then
  local previous = cjson.decode(old)
  if previous['observed_at'] > ARGV[1] then return 0 end
end
redis.call('SET', KEYS[1], ARGV[2])
redis.call('ZADD', KEYS[2], ARGV[3], ARGV[4])
return 1
"""


def update_latest(cache, row):
    cache.eval(LATEST_LUA, 2, f"weather:latest:{row['station_id']}",
               "weather:temperature_rank", row["observed_at"],
               json.dumps(row), row["temperature_c"], row["station_id"])


def restore_cache(conn, cache):
    with conn.cursor() as cursor:
        cursor.execute(
            "SELECT DISTINCT ON (station_id) station_id, observed_at, temperature_c, "
            "humidity_pct, wind_kmh, source FROM measurements "
            "ORDER BY station_id, observed_at DESC"
        )
        for station_id, observed_at, temperature, humidity, wind, source in cursor:
            update_latest(cache, {"station_id": station_id,
                                  "observed_at": observed_at.isoformat().replace("+00:00", "Z"),
                                  "temperature_c": temperature, "humidity_pct": humidity,
                                  "wind_kmh": wind, "source": source})
    conn.commit()


def main():
    ensure_topics()
    consumer = Consumer({"bootstrap.servers": kafka_host(), "group.id": "weather-writer-v1",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    rejects = Producer({"bootstrap.servers": kafka_host(), "enable.idempotence": True})
    cache = redis.Redis.from_url(redis_url(), decode_responses=True)
    conn = connect_forever()
    restore_cache(conn, cache)
    consumer.subscribe([TOPIC])
    try:
        while True:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                print(f"Kafka error: {message.error()}", flush=True)
                continue
            raw = message.value().decode("utf-8", errors="replace")
            try:
                data = json.loads(raw)
                row = normalize(data)
            except (ValueError, TypeError) as exc:
                rejected = {"reason": str(exc), "payload": raw}
                errors = []
                rejects.produce(REJECT_TOPIC, key=message.key(), value=encode(rejected),
                                on_delivery=lambda err, msg: errors.append(err) if err else None)
                if rejects.flush(10) != 0:
                    raise RuntimeError("rejection was not delivered")
                if errors:
                    raise RuntimeError(f"rejection delivery failed: {errors[0]}")
                consumer.commit(message=message, asynchronous=False)
                print(f"rejected: {exc}", flush=True)
                continue
            try:
                save_measurement(conn, row)
                update_latest(cache, row)
                consumer.commit(message=message, asynchronous=False)
            except Exception as exc:
                print(f"write failed, retrying: {exc}", flush=True)
                try:
                    conn.close()
                except Exception:
                    pass
                conn = connect_forever()
                time.sleep(2)
                consumer.seek(TopicPartition(message.topic(), message.partition(), message.offset()))
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
