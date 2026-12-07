# Write your kafka producer code here
import csv
import json
import random
import time
from pathlib import Path

from kafka import KafkaProducer


class CSVProducer:
    def __init__(
        self,
        csv_path=None,
        topic="transactions",
        bootstrap_servers="localhost:9092",
        delay=1.0,
    ):
        self.csv_path = (
            Path(csv_path)
            if csv_path
            else Path(__file__).resolve().parents[1] / "data" / "transactions.csv"
        )
        self.topic = topic
        self.bootstrap_servers = bootstrap_servers
        self.delay = delay

    def start(self):
        producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            key_serializer=lambda key: key.encode("utf-8") if key is not None else None,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        )

        try:
            with self.csv_path.open(newline="", encoding="utf-8") as csv_file:
                for row in csv.DictReader(csv_file):
                    transaction_id = row.get("transaction_id")
                    key = transaction_id or None
                    print(f"Sending to {self.topic}: {row}")
                    producer.send(self.topic, key=key, value=row).get(timeout=10)
                    time.sleep(self.delay + random.uniform(0, 0.5))
        finally:
            producer.close()


if __name__ == "__main__":
    CSVProducer().start()