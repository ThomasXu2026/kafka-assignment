# Building Temperature Stream

[Live dashboard](https://accordingly-motor-communist-karaoke.trycloudflare.com/)

The live demo uses a temporary HTTPS tunnel to the running Docker Compose stack. The URL works while the host, Docker, and tunnel stay online.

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

## Deploy for submission

Run the same Compose stack on a Linux host with Docker and a public HTTPS endpoint. Keep the dashboard bound to loopback and configure the reverse proxy to forward HTTP and WebSocket requests from the public hostname to port 8501. Keep Kafka and the database inside the stack. Leave the stack running during grading, test the public link from another network, then replace the local dashboard link at the top of this README with the public URL.

## References

- [Apache Kafka Docker quickstart](https://kafka.apache.org/39/getting-started/docker/)
- [Streamlit fragment API](https://docs.streamlit.io/develop/api-reference/execution-flow/st.fragment)
