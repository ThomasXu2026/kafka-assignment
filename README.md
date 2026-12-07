# Building Temperature Stream

[Live dashboard on Streamlit Community Cloud](https://kafka-assignment-9zms7ysuhcs6yerzps7dja.streamlit.app/)

This project simulates temperature and humidity sensors in a lobby, meeting room, and server room. The server room occasionally warms up for several consecutive readings so the dashboard can show how long a hot period lasts.

## Architecture

```mermaid
flowchart LR
  P[Sensor generator and producer] --> K[Kafka topic building-temperature]
  K --> S[Storage consumer]
  K --> A[Analytics consumer]
  S --> R[(SQLite readings)]
  A --> M[(SQLite minute_stats)]
  R --> D[Streamlit dashboard]
  M --> D
```

The producer emits one event per second and keeps running until stopped. Each event carries an ID, UTC timestamp, zone, sensor ID, temperature, and humidity. The Kafka message key is the zone so readings from the same zone stay ordered within one partition.

The two consumer groups independently read the topic. The storage group writes each event to SQLite. The analytics group counts readings at or above 26 °C by UTC minute and updates the result as events arrive. Both commit offsets after the database write. Event IDs prevent duplicate inserts and double counting on replay.

## Run locally

Start Docker and run this from the project directory.

```sh
docker compose up -d --build
docker compose ps
```

Open http://localhost:8501. Streamlit refreshes every two seconds and shows the current reading count, latest temperature, active zones, and three charts. Let the stack run for at least five minutes. The reading count should rise throughout the demo, and the chart for hot readings should show bars when the server room warms up.

```sh
docker compose logs -f producer storage analytics dashboard
docker compose down
```

The database and Kafka logs persist across restarts in Docker volumes.

## Streamlit Community Cloud

Deploy the `main` branch with `dashboard.py` as the entry point and Python 3.14. Community Cloud installs Java from `packages.txt`. The app starts a single-node Apache Kafka broker and the same producer and consumer scripts used by Compose. The dashboard reads their records from SQLite. Allow time for the Kafka download and startup on a cold launch. The hosted demo uses the app instance's local storage and generates fresh data after a restart.

## Observed results

On December 7, 2026, the hosted dashboard showed about 15 minutes of temperature readings across all three zones. The stored reading count rose from 1,336 to 1,340 in about four seconds without a manual refresh. The chart of readings at or above 26 °C showed up to 14 qualifying readings in one minute.

## References

- [Apache Kafka Docker quickstart](https://kafka.apache.org/39/getting-started/docker/)
- [Streamlit fragment API](https://docs.streamlit.io/develop/api-reference/execution-flow/st.fragment)
