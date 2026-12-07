"""CSV -> JSON helpers for the transaction stream.

``data/transactions.csv`` stores every value as text. Before sending a row to
Kafka, we convert it to a JSON object with proper types::

    {"transaction_id": 1, "user_id": 103, "amount": 171.07,
     "timestamp": "2024-01-01 10:00:20"}

The Kafka producer can use :func:`csv_to_json` to stream one JSON message per
row, while other clients can reuse :data:`TRANSACTION_SCHEMA` for validation.
"""

import csv
import json
from pathlib import Path

# Field name -> Python type used in the JSON event.
# The timestamp stays a string so Spark can cast it to a timestamp itself.
TRANSACTION_SCHEMA = {
    "transaction_id": int,
    "user_id": int,
    "amount": float,
    "timestamp": str,
}

TRANSACTION_FIELDS = tuple(TRANSACTION_SCHEMA)


def csv_row_to_record(row):
    """Convert one CSV row (a mapping of strings) into a typed record."""
    record = {}

    for field, caster in TRANSACTION_SCHEMA.items():
        raw_value = row.get(field)
        if raw_value is None:
            raise ValueError(f"Missing required field: {field}")

        value = str(raw_value).strip()
        if value == "":
            raise ValueError(f"Empty value for required field: {field}")

        try:
            record[field] = caster(value)
        except ValueError as error:
            raise ValueError(
                f"Invalid value for field {field!r}: {value!r}"
            ) from error

    return record


def csv_row_to_json(row):
    """Convert one CSV row into a compact JSON string."""
    return json.dumps(
        csv_row_to_record(row),
        ensure_ascii=False,
        separators=(",", ":"),
    )


def csv_to_json(csv_path):
    """Yield one JSON message per data row of ``csv_path``.

    Empty lines are skipped. Values are converted according to
    :data:`TRANSACTION_SCHEMA`; the JSON object keeps the same field names.
    Errors include the CSV line number to make bad records easy to locate.
    """
    path = Path(csv_path)

    with path.open("r", encoding="utf-8-sig", newline="") as csv_file:
        reader = csv.DictReader(csv_file)
        fieldnames = reader.fieldnames or []

        missing = [field for field in TRANSACTION_FIELDS if field not in fieldnames]
        if missing:
            raise ValueError(
                f"{path} is missing required column(s): {', '.join(missing)}"
            )

        for line_number, row in enumerate(reader, start=2):
            if not any((value or "").strip() for value in row.values()):
                continue

            try:
                yield csv_row_to_json(row)
            except ValueError as error:
                raise ValueError(f"{path}, line {line_number}: {error}") from error


if __name__ == "__main__":
    csv_path = Path(__file__).resolve().parents[1] / "data" / "transactions.csv"

    for index, message in enumerate(csv_to_json(csv_path)):
        print(message)
        if index == 4:
            break