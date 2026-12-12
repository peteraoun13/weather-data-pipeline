from datetime import date, timedelta

import pandas as pd
import psycopg
import redis
import streamlit as st

from weather_pipeline.common import STATIONS, db_dsn, redis_url


st.set_page_config(page_title="Meteo en direct", layout="wide")
st.title("Météo : historique et dernières mesures")
view = st.sidebar.radio("Vue", ["Historique", "Valeurs du moment"])

if view == "Historique":
    station = st.selectbox("Ville", list(STATIONS))
    start = st.date_input("Du", date.today() - timedelta(days=30))
    end = st.date_input("Au", date.today())
    if start > end:
        st.error("La date de début doit précéder la date de fin.")
        st.stop()
    try:
        with psycopg.connect(db_dsn()) as conn:
            rows = conn.execute(
                "SELECT observed_at, temperature_c, humidity_pct, wind_kmh FROM measurements "
                "WHERE station_id=%s AND observed_at >= %s AND observed_at < %s ORDER BY observed_at",
                (station, start, end + timedelta(days=1)),
            ).fetchall()
        data = pd.DataFrame(rows, columns=["Heure UTC", "Température °C", "Humidité %", "Vent km/h"])
        if data.empty:
            st.info("Pas encore de données pour cette période.")
        else:
            st.line_chart(data.set_index("Heure UTC")["Température °C"])
            st.dataframe(data, use_container_width=True)
    except psycopg.Error as exc:
        st.error(f"PostgreSQL indisponible : {exc}")
else:
    try:
        cache = redis.Redis.from_url(redis_url(), decode_responses=True)
        ranking = cache.zrevrange("weather:temperature_rank", 0, -1, withscores=True)
        if not ranking:
            st.info("En attente des premières mesures du producteur.")
        for station, temperature in ranking:
            import json
            latest = json.loads(cache.get(f"weather:latest:{station}"))
            st.metric(station.title(), f"{temperature:.1f} °C")
            st.caption(f"{latest['observed_at']} UTC · humidité {latest['humidity_pct']} % · vent {latest['wind_kmh']} km/h")
    except redis.RedisError as exc:
        st.error(f"Redis indisponible : {exc}")
