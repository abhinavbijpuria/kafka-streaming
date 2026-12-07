#write your json producer code here
#
# Usage (run from the kafka-streaming folder):
#   python json_lab/producer_json.py
#       clean CSV -> typed JSON events -> topic transactions_json
#
#   python json_lab/producer_json.py --raw --csv csv_lab/data/transactions_dirty.csv
#       every row, unchecked and untyped -> topic transactions_raw
#       (json_lab/router_json.py then splits them into filtered / rejected)
#
#   python json_lab/producer_json.py --drop-field timestamp --limit 10
#       schema evolution test: send events with a field removed

import argparse
import csv
import json
import time
import math

from datetime import datetime
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "transactions_json"
RAW_TOPIC = "transactions_raw"
CSV_PATH = "csv_lab/data/transactions.csv"
DELAY_SECONDS = 0.2


def convert_row(row):
    event = {
        "transaction_id": int(row["transaction_id"]),
        "user_id": int(row["user_id"]),
        "amount": float(row["amount"]),
        "timestamp": row["timestamp"],
        "currency": "EUR",
        "country": "FR"
    }

    if not math.isfinite(event["amount"]):
        raise ValueError("Invalid amount")

    datetime.strptime(
        event["timestamp"], "%Y-%m-%d %H:%M:%S"
    )

    return event


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--csv", default=CSV_PATH, help="CSV file to stream")
    parser.add_argument("--topic", default=None, help="topic to send to")
    parser.add_argument(
        "--raw", action="store_true",
        help="send every row as-is (strings, no checks) to the raw topic"
    )
    parser.add_argument(
        "--drop-field", action="append", default=[],
        help="remove this field from every event (can be repeated)"
    )
    parser.add_argument("--limit", type=int, default=None, help="stop after N rows")
    return parser.parse_args()


def main():
    args = parse_args()
    topic = args.topic or (RAW_TOPIC if args.raw else TOPIC)

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS
    )

    sent = 0
    rejected = 0

    try:
        with open(args.csv, newline="") as f:
            reader = csv.DictReader(f)

            for row in reader:
                if args.limit is not None and sent + rejected >= args.limit:
                    break

                try:
                    if args.raw:
                        # Raw topic: keep the row exactly as it was read.
                        # Missing columns come through as null.
                        event = dict(row)
                        user_id = row.get("user_id") or "unknown"
                    else:
                        event = convert_row(row)
                        user_id = event["user_id"]

                    for field in args.drop_field:
                        event.pop(field, None)

                    value = json.dumps(
                        event, allow_nan=False
                    ).encode("utf-8")

                    key = str(user_id).encode("utf-8")

                except (ValueError, TypeError, KeyError) as e:
                    rejected += 1
                    print(f"Rejected row: {row}")
                    print(f"Reason: {e}")
                    continue

                future = producer.send(
                    topic,
                    key=key,
                    value=value
                )

                meta = future.get(timeout=10)

                print(
                    f"partition={meta.partition} "
                    f"offset={meta.offset} "
                    f"event={event}"
                )

                sent += 1
                time.sleep(DELAY_SECONDS)

    finally:
        producer.flush()
        producer.close()

    print(f"Done. Sent {sent} JSON messages to '{topic}'.")
    print(f"Rejected records: {rejected}")


if __name__ == "__main__":
    main()
