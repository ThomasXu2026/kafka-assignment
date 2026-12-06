import os
from contextlib import closing
from datetime import datetime, timedelta, timezone

import pandas as pd
import streamlit as st

from database import connect, initialize
from settings import DATABASE_PATH, HOT_THRESHOLD

st.set_page_config(page_title="Building Temperature Monitor", layout="wide")
st.title("Building Temperature Monitor")


@st.cache_resource
def start_hosted_pipeline():
    from cloud_pipeline import CloudPipeline

    return CloudPipeline(DATABASE_PATH)


# Compose supplies its own broker and consumers. Cloud runs the same code locally.
pipeline = None if os.getenv("KAFKA_BOOTSTRAP") else start_hosted_pipeline()


@st.fragment(run_every="2s")
def show_readings():
    # Refresh the last 15 minutes of data and the all-time reading count every two seconds.
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(minutes=15)
    with closing(connect()) as db:
        readings = pd.read_sql_query("""
            SELECT event_time, zone, temperature_c, humidity_pct
            FROM readings WHERE event_time >= ? ORDER BY event_time
        """, db, params=(cutoff.isoformat(timespec="milliseconds"),),
            parse_dates=["event_time"])
        count = db.execute("SELECT COUNT(*) FROM readings").fetchone()[0]
        stats = pd.read_sql_query("""
            SELECT minute_utc, hot_count FROM minute_stats
            WHERE minute_utc >= ? ORDER BY minute_utc
        """, db, params=(cutoff.replace(second=0, microsecond=0).isoformat(),),
            parse_dates=["minute_utc"])

    if readings.empty:
        st.info(pipeline.status if pipeline else "Waiting for new sensor readings.")
        return

    latest = readings.iloc[-1]
    received_at = latest["event_time"]
    st.caption(f"Latest reading at {received_at:%H:%M:%S} UTC · Charts show the last 15 minutes")
    if (now - received_at).total_seconds() > 10:
        st.warning("The stream has not recorded a new reading in the last 10 seconds.")

    left, middle, right = st.columns(3)
    left.metric("Readings stored", f"{count:,}")
    middle.metric("Latest temperature", f"{latest['temperature_c']:.1f} °C")
    right.metric("Reporting zones", readings["zone"].nunique())

    temperature, humidity = st.columns(2)
    with temperature:
        st.subheader("Temperature by zone (°C)")
        st.line_chart(readings, x="event_time", y="temperature_c", color="zone")
    with humidity:
        st.subheader("Latest humidity by zone (%)")
        st.bar_chart(readings.drop_duplicates("zone", keep="last"),
                     x="zone", y="humidity_pct")

    st.subheader(f"Readings at or above {HOT_THRESHOLD:g} °C per minute")
    st.bar_chart(stats, x="minute_utc", y="hot_count")


initialize()
show_readings()
