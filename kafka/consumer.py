# Write your kafka consumer debugger code here 

import json
import math
import time
from datetime import datetime

from kafka import KafkaConsumer

AMOUNT_WORDS = {
    "one": 1,
    "two": 2,
    "three": 3,
    "four": 4,
    "five": 5,
    "six": 6,
    "seven": 7,
    "eight": 8,
    "nine": 9,
    "ten": 10,
}


class Consumer:
    def __init__(
        self,
        topic="transactions",
        bootstrap_servers="localhost:9092",
        group_id="csv-consumer-group",
        delay=0.5,
    ):
        self.topic = topic
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self.delay = delay
        self.running_total = 0
        self.seen_transaction_ids = set()
        self.previous_timestamp = None

    def start(self):
        consumer = KafkaConsumer(
            self.topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=self.group_id,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            value_deserializer=lambda payload: json.loads(payload.decode("utf-8")),
        )

        try:
            for message in consumer:
                print(
                    f"Received {self.topic} offset {message.offset}: "
                    f"{message.value}"
                )
                self.process(message.value)
                consumer.commit()
        finally:
            consumer.close()

    def process(self, event):
        time.sleep(self.delay)

        transaction_id = event.get("transaction_id")
        transaction_key = (
            str(transaction_id).strip() if transaction_id is not None else ""
        )
        if transaction_key and transaction_key in self.seen_transaction_ids:
            print(f"Skipping duplicate transaction_id: {transaction_key}")
            return None

        raw_amount = event.get("amount")
        if raw_amount is None:
            print(f"Skipping event with missing amount: {event}")
            return None

        if isinstance(raw_amount, str):
            raw_amount = raw_amount.strip()
            if not raw_amount:
                print(f"Skipping event with missing amount: {event}")
                return None
            raw_amount = AMOUNT_WORDS.get(raw_amount.lower(), raw_amount)

        try:
            amount = float(raw_amount)
        except (TypeError, ValueError):
            print(f"Skipping event with invalid amount: {event}")
            return None
        if not math.isfinite(amount):
            print(f"Skipping event with invalid amount: {event}")
            return None

        raw_timestamp = event.get("timestamp")
        timestamp = None
        if isinstance(raw_timestamp, str):
            raw_timestamp = raw_timestamp.strip()
            for timestamp_format in ("%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M:%S"):
                try:
                    timestamp = datetime.strptime(raw_timestamp, timestamp_format)
                    break
                except ValueError:
                    continue

        if timestamp is None:
            if self.previous_timestamp is None:
                print(f"Skipping event without a usable timestamp: {event}")
                return None
            timestamp = self.previous_timestamp
            print(
                f"Using previous timestamp for "
                f"transaction {transaction_key or '<unknown>'}"
            )

        cleaned_event = dict(event)
        cleaned_event["amount"] = amount
        cleaned_event["timestamp"] = timestamp.strftime("%Y-%m-%d %H:%M:%S")

        if transaction_key:
            self.seen_transaction_ids.add(transaction_key)
        self.previous_timestamp = timestamp
        self.running_total += amount
        print(
            f"Processed event: {cleaned_event}. "
            f"Running total: {self.running_total}"
        )
        return cleaned_event


if __name__ == "__main__":
    Consumer().start()