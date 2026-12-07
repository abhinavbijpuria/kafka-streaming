# Write your json consumer code here
#
# Usage:
#   python json_lab/consumer_json.py                   -> topic transactions_json, group json-lab-group
#   python json_lab/consumer_json.py <topic> <group>   -> any topic, any group

import json
import math
import sys

from datetime import datetime
from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = sys.argv[1] if len(sys.argv) > 1 else "transactions_json"
GROUP_ID = sys.argv[2] if len(sys.argv) > 2 else "json-lab-group"


def validate_event(event):
    if not isinstance(event, dict):
        raise ValueError("Expected a JSON object")

    required_fields = [
        "transaction_id",
        "user_id",
        "amount",
        "timestamp"
    ]

    for field in required_fields:
        if field not in event:
            raise ValueError(f"Missing field: {field}")

    if type(event["transaction_id"]) is not int:
        raise ValueError("Invalid transaction_id")

    if type(event["user_id"]) is not int:
        raise ValueError("Invalid user_id")

    if type(event["amount"]) not in (int, float):
        raise ValueError("Invalid amount")

    if not math.isfinite(event["amount"]):
        raise ValueError("Invalid numerical value")

    datetime.strptime(
        event["timestamp"], "%Y-%m-%d %H:%M:%S"
    )


def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True
    )

    valid = 0
    invalid = 0

    print(f"Listening on '{TOPIC}'")
    print(f"Consumer group: {GROUP_ID}")
    print("Press Ctrl+C to stop.")

    try:
        for message in consumer:
            try:
                event = json.loads(
                    message.value.decode("utf-8")
                )

                validate_event(event)

                print(
                    f"partition={message.partition} "
                    f"offset={message.offset} "
                    f"transaction={event['transaction_id']} "
                    f"user={event['user_id']} "
                    f"amount={event['amount']:.2f} "
                    f"timestamp={event['timestamp']}"
                )

                valid += 1

            except (ValueError, TypeError, OverflowError) as e:
                invalid += 1

                print(
                    f"Invalid event at "
                    f"partition={message.partition} "
                    f"offset={message.offset}: {e}"
                )

    except KeyboardInterrupt:
        print("\nStopping consumer...")

    finally:
        consumer.close()

    print(f"Total messages: {valid + invalid}")
    print(f"Valid events: {valid}")
    print(f"Invalid events: {invalid}")


if __name__ == "__main__":
    main()
