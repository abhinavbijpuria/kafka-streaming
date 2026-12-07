# Task 5 - Topic derivation
#
# Reads raw events from one topic and routes each one to a derived topic:
#
#   transactions_raw  --->  transactions_filtered   (clean, typed events)
#                     \-->  transactions_rejected   (bad events + the reason)
#
# Routing rules:
#   1. The value must be a JSON object.
#   2. It must convert to our typed schema (int ids, float amount, valid timestamp).
#   3. A transaction_id that was already accepted is a duplicate and is rejected.
#
# Usage (run from the kafka-streaming folder):
#   python json_lab/router_json.py

import json

from kafka import KafkaConsumer, KafkaProducer

from consumer_json import validate_event
from producer_json import convert_row

BOOTSTRAP_SERVERS = "localhost:9092"
RAW_TOPIC = "transactions_raw"
FILTERED_TOPIC = "transactions_filtered"
REJECTED_TOPIC = "transactions_rejected"
GROUP_ID = "json-router-group"


def main():
    consumer = KafkaConsumer(
        RAW_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True
    )
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP_SERVERS)

    seen_ids = set()
    filtered = 0
    rejected = 0

    print(f"Routing '{RAW_TOPIC}' -> '{FILTERED_TOPIC}' / '{REJECTED_TOPIC}'")
    print("Press Ctrl+C to stop.")

    try:
        for message in consumer:
            text = message.value.decode("utf-8", errors="replace")
            where = f"partition={message.partition} offset={message.offset}"

            try:
                raw = json.loads(text)
                if not isinstance(raw, dict):
                    raise ValueError("Expected a JSON object")

                event = convert_row(raw)   # strings -> typed fields
                validate_event(event)      # same checks as the consumer

                if event["transaction_id"] in seen_ids:
                    raise ValueError(
                        f"Duplicate transaction_id {event['transaction_id']}"
                    )
                seen_ids.add(event["transaction_id"])

            except (ValueError, TypeError, KeyError, OverflowError) as e:
                # Keep the bad event instead of dropping it, with the reason
                # and where it came from, so it can be inspected or replayed.
                reason = f"{type(e).__name__}: {e}"
                dead_letter = {
                    "reason": reason,
                    "source": where,
                    "raw": text
                }
                producer.send(
                    REJECTED_TOPIC,
                    key=message.key,
                    value=json.dumps(dead_letter).encode("utf-8")
                )
                rejected += 1
                print(f"REJECTED {where} {text} -> {reason}")
                continue

            producer.send(
                FILTERED_TOPIC,
                key=message.key,   # same key, so per-user ordering is kept
                value=json.dumps(event, allow_nan=False).encode("utf-8")
            )
            filtered += 1
            print(f"FILTERED {where} {event}")

    except KeyboardInterrupt:
        print("\nStopping router...")

    finally:
        producer.flush()
        producer.close()
        consumer.close()

    print(f"Routed {filtered + rejected} events.")
    print(f"Filtered: {filtered}")
    print(f"Rejected: {rejected}")


if __name__ == "__main__":
    main()
