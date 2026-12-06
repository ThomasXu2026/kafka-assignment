import argparse
import json
from contextlib import closing

from confluent_kafka import Consumer, KafkaException

from database import connect, initialize, store_reading, update_minute_stats
from settings import BOOTSTRAP, TOPIC

HANDLERS = {"storage": store_reading, "analytics": update_minute_stats}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=HANDLERS)
    mode = parser.parse_args().mode
    handle = HANDLERS[mode]
    initialize()

    # Each consumer group receives the full stream independently.
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"building-{mode}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    print(f"Consuming {TOPIC} as building-{mode}")

    try:
        with closing(connect()) as db:
            while True:
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())

                with db:
                    handle(db, json.loads(message.value()))
                # Commit the Kafka offset after the database transaction succeeds.
                consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
