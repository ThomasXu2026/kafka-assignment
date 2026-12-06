import os

TOPIC = "building-temperature"
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
DATABASE_PATH = os.getenv("DATABASE_PATH", "building.db")
HOT_THRESHOLD = 26.0
