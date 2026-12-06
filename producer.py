import json
import random
import time
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Producer

from settings import BOOTSTRAP, TOPIC

# Each zone has its own temperature and humidity baseline. The server room sometimes heats up for several readings.
ZONES = {
    "Lobby": (21.5, 47),
    "Meeting Room": (23.5, 51),
    "Server Room": (24.5, 40),
}


def generate_events():
    offsets = dict.fromkeys(ZONES, 0.0)
    cooling_delay = 4
    while True:
        for zone, (base_temp, base_humidity) in ZONES.items():
            offsets[zone] = 0.75 * offsets[zone] + random.gauss(0, 0.3)
            if zone == "Server Room":
                if cooling_delay == 0 and random.random() < 0.10:
                    cooling_delay = random.randint(3, 6)
                extra_heat = 3.5 if cooling_delay else 0
                cooling_delay = max(0, cooling_delay - 1)
            else:
                extra_heat = 0

            yield {
                "event_id": str(uuid4()),
                "event_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                "zone": zone,
                "sensor_id": f"sensor-{zone.lower().replace(' ', '-')}",
                "temperature_c": round(base_temp + offsets[zone] + extra_heat, 2),
                "humidity_pct": round(base_humidity + random.gauss(0, 1.3), 1),
            }


def check_delivery(error, message):
    if error is not None:
        raise RuntimeError(f"Kafka delivery failed: {error}")


def main():
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "enable.idempotence": True,
        "message.timeout.ms": 30000,
    })
    for event in generate_events():
        # Use the zone as the key to keep its events in the same Kafka partition.
        producer.produce(TOPIC, key=event["zone"], value=json.dumps(event),
                         on_delivery=check_delivery)
        producer.poll(0)
        time.sleep(1)


if __name__ == "__main__":
    main()
