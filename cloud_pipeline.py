"""Run the demo pipeline on Streamlit Community Cloud."""

import atexit
import base64
import hashlib
import logging
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from pathlib import Path
from urllib.request import urlopen
from uuid import uuid4

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from settings import TOPIC

KAFKA_NAME = "kafka_2.13-3.9.1"
KAFKA_URL = f"https://archive.apache.org/dist/kafka/3.9.1/{KAFKA_NAME}.tgz"
KAFKA_SHA512 = (
    "1ea204ba73411737a275429ca976d440f007ff0957b90b19be41dc5a4bae5261"
    "7267769be9f0b5791714d0b3c4c760605bd426faea39edd90763585523fa2cfe"
)
BOOTSTRAP = "127.0.0.1:9092"
PROJECT_DIR = Path(__file__).resolve().parent
LOGGER = logging.getLogger(__name__)


class CloudPipeline:
    def __init__(self, database_path):
        self.root = Path(tempfile.mkdtemp(prefix="building-kafka-"))
        self.database_path = Path(database_path).resolve()
        self.status = "Starting the Kafka pipeline."
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)
        atexit.register(self.close)
        self.thread.start()

    def install_kafka(self, home):
        if home.exists():
            return
        self.status = "Downloading Apache Kafka for the live demo."
        # Verify the official archive before extracting it into a private directory.
        with tempfile.TemporaryDirectory(dir=self.root) as staging:
            archive = Path(staging) / "kafka.tgz"
            with urlopen(KAFKA_URL, timeout=30) as response, archive.open("wb") as target:
                shutil.copyfileobj(response, target)
            with archive.open("rb") as source:
                digest = hashlib.file_digest(source, "sha512").hexdigest()
            if digest != KAFKA_SHA512:
                raise RuntimeError("Apache Kafka archive checksum did not match.")
            with tarfile.open(archive) as bundle:
                bundle.extractall(staging, filter="data")
            (Path(staging) / KAFKA_NAME).rename(home)

    def start_broker(self):
        home = self.root / KAFKA_NAME
        self.install_kafka(home)
        self.status = "Starting the Kafka broker."
        logs = self.root / "logs"
        config = self.root / "server.properties"
        config.write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9093
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093
advertised.listeners=PLAINTEXT://127.0.0.1:9092
log.dirs={logs}
offsets.topic.replication.factor=1
offsets.topic.num.partitions=3
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
log.retention.hours=24
""", encoding="utf-8")
        env = dict(os.environ, KAFKA_HEAP_OPTS="-Xms128m -Xmx256m",
                   KAFKA_OPTS="-XX:ActiveProcessorCount=2")
        if not (logs / "meta.properties").exists():
            cluster_id = base64.urlsafe_b64encode(uuid4().bytes).decode().rstrip("=")
            subprocess.run(
                [str(home / "bin/kafka-storage.sh"), "format", "-t", cluster_id,
                 "-c", str(config)],
                env=env, check=True, timeout=45,
            )
        return subprocess.Popen(
            [str(home / "bin/kafka-server-start.sh"), str(config)], env=env,
        )

    def create_topic(self, broker):
        admin = AdminClient({"bootstrap.servers": BOOTSTRAP, "log_level": 0})
        # Wait for the broker to answer before starting the Python clients.
        for _ in range(45):
            if self.stop.is_set():
                return
            if broker.poll() is not None:
                raise RuntimeError(f"Kafka exited with status {broker.returncode}.")
            try:
                metadata = admin.list_topics(timeout=1)
                if TOPIC not in metadata.topics:
                    topic = NewTopic(TOPIC, num_partitions=3, replication_factor=1)
                    admin.create_topics([topic], request_timeout=5)[TOPIC].result()
                return
            except KafkaException:
                self.stop.wait(1)
        raise RuntimeError("Kafka did not become ready.")

    def run(self):
        env = dict(os.environ, KAFKA_BOOTSTRAP=BOOTSTRAP,
                   DATABASE_PATH=str(self.database_path), PYTHONUNBUFFERED="1")
        commands = [
            ["producer.py"],
            ["consumer.py", "storage"],
            ["consumer.py", "analytics"],
        ]
        while not self.stop.is_set():
            processes = []
            try:
                broker = self.start_broker()
                processes.append(broker)
                self.create_topic(broker)
                if self.stop.is_set():
                    return
                for command in commands:
                    processes.append(subprocess.Popen(
                        [sys.executable, *command], cwd=PROJECT_DIR, env=env,
                    ))
                self.status = "Kafka is running. Waiting for the first sensor readings."
                while not self.stop.wait(1):
                    if any(process.poll() is not None for process in processes):
                        raise RuntimeError("A Kafka pipeline process exited.")
            except Exception:
                LOGGER.exception("The hosted Kafka pipeline failed")
                self.status = "The Kafka pipeline stopped. Retrying shortly."
            finally:
                for process in reversed(processes):
                    if process.poll() is None:
                        process.terminate()
                for process in reversed(processes):
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
            self.stop.wait(15)

    def close(self):
        self.stop.set()
        self.thread.join(timeout=10)
        if not self.thread.is_alive():
            shutil.rmtree(self.root, ignore_errors=True)
