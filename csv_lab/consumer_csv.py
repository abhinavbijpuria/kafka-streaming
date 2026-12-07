# Write your csv consumer code here
#
# Usage:
#   python csv_lab/consumer_csv.py                    -> topic transactions_csv, group csv-lab-group-2
#   python csv_lab/consumer_csv.py <topic> <group>    -> any topic, any group
#
# Phase 2 (dirty data):
#   python csv_lab/consumer_csv.py transactions_csv_dirty csv-dirty-group
import math
import sys
from datetime import datetime

from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = sys.argv[1] if len(sys.argv) > 1 else "transactions_csv"
GROUP_ID = sys.argv[2] if len(sys.argv) > 2 else "csv-lab-group-2"


def check_row(value):
    """Return a list of problems found in one CSV line (empty list = clean).

    Kafka gave us plain text, so all structure checks happen here,
    in the consumer.
    """
    fields = value.split(",")
    if len(fields) != 4:
        return [f"expected 4 columns, got {len(fields)}"]

    transaction_id, user_id, amount, timestamp = fields
    problems = []

    if not transaction_id.isdigit():
        problems.append(f"transaction_id is not a number: '{transaction_id}'")
    if not user_id.isdigit():
        problems.append(f"user_id is not a number: '{user_id}'")

    try:
        if not math.isfinite(float(amount)):
            problems.append(f"amount is not a finite number: '{amount}'")
    except ValueError:
        problems.append(f"amount is not a number: '{amount}'")

    try:
        datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        problems.append(f"bad timestamp: '{timestamp}'")

    return problems


def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,              # Kafka remembers this group's position
        auto_offset_reset="earliest",   # a brand-new group starts from the beginning
        enable_auto_commit=True,        # save our position automatically
    )

    print(f"Listening on '{TOPIC}' as group '{GROUP_ID}'. Press Ctrl+C to stop.")
    count = 0
    invalid = 0
    duplicates = 0
    seen_ids = set()  # transaction ids already read in this run
    try:
        for message in consumer:
            # Kafka hands back raw bytes; turn them into text ourselves.
            key = message.key.decode("utf-8") if message.key else None
            value = message.value.decode("utf-8")
            count += 1

            where = f"partition={message.partition} offset={message.offset} key={key}"
            problems = check_row(value)

            if problems:
                invalid += 1
                print(f"INVALID   {where} value={value} -> {'; '.join(problems)}")
                continue

            transaction_id = value.split(",")[0]
            if transaction_id in seen_ids:
                # Same transaction delivered again (duplicate row in the
                # source, or the producer was run more than once).
                duplicates += 1
                print(f"DUPLICATE {where} value={value}")
                continue
            seen_ids.add(transaction_id)

            print(f"OK        {where} value={value}")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()  # commits the final position and leaves the group
        ok = count - invalid - duplicates
        print(f"\nStopped. Read {count} messages: {ok} ok, {invalid} invalid, {duplicates} duplicates.")


if __name__ == "__main__":
    main()
