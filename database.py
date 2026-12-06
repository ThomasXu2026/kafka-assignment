import sqlite3
from contextlib import closing

from settings import DATABASE_PATH, HOT_THRESHOLD

SCHEMA = """
CREATE TABLE IF NOT EXISTS readings (
    event_id TEXT PRIMARY KEY,
    event_time TEXT NOT NULL,
    zone TEXT NOT NULL,
    sensor_id TEXT NOT NULL,
    temperature_c REAL NOT NULL,
    humidity_pct REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS readings_time ON readings (event_time);
CREATE TABLE IF NOT EXISTS analytics_seen (
    event_id TEXT PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS minute_stats (
    minute_utc TEXT PRIMARY KEY,
    reading_count INTEGER NOT NULL,
    hot_count INTEGER NOT NULL
);
"""


def connect():
    return sqlite3.connect(DATABASE_PATH, timeout=15)


def initialize():
    with closing(connect()) as db:
        # WAL lets the consumers write while the dashboard reads.
        db.execute("PRAGMA journal_mode = WAL")
        db.executescript(SCHEMA)


def store_reading(db, event):
    db.execute("""
        INSERT INTO readings VALUES
        (:event_id, :event_time, :zone, :sensor_id, :temperature_c, :humidity_pct)
        ON CONFLICT(event_id) DO NOTHING
    """, event)


def update_minute_stats(db, event):
    # Deduplicate and update the totals in one transaction so replays do not inflate the counts.
    seen = db.execute(
        "INSERT INTO analytics_seen VALUES (?) ON CONFLICT(event_id) DO NOTHING",
        (event["event_id"],),
    )
    if not seen.rowcount:
        return

    minute = event["event_time"][:16] + ":00+00:00"
    hot = int(event["temperature_c"] >= HOT_THRESHOLD)
    db.execute("""
        INSERT INTO minute_stats VALUES (?, 1, ?)
        ON CONFLICT(minute_utc) DO UPDATE SET
            reading_count = reading_count + 1,
            hot_count = hot_count + excluded.hot_count
    """, (minute, hot))
