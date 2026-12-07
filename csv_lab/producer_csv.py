#Write your csv producer code here
#
# Usage:
#   python csv_lab/producer_csv.py                      -> clean file, topic transactions_csv
#   python csv_lab/producer_csv.py <csv_path> <topic>   -> any file, any topic
#
# Phase 2 (dirty data):
#   python csv_lab/producer_csv.py csv_lab/data/transactions_dirty.csv transactions_csv_dirty
import csv
import sys
import time

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
CSV_PATH = sys.argv[1] if len(sys.argv) > 1 else "csv_lab/data/transactions.csv"
TOPIC = sys.argv[2] if len(sys.argv) > 2 else "transactions_csv"
DELAY_SECONDS = 0.2


def main():
    # Connect to the broker; serializers turn our strings into bytes.
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: v.encode("utf-8"),)

    sent = 0
    skipped = 0
    try:
        with open(CSV_PATH, newline="") as f:
            reader = csv.reader(f)
            next(reader)  # skip the header row

            for row in reader:
                # The only thing the producer needs is a key. A row with no
                # user_id column at all cannot be keyed, so it is skipped.
                # Everything else is sent as-is, even if it looks wrong:
                # Kafka stores bytes and does not check CSV structure.
                if len(row) < 2:
                    skipped += 1
                    print(f"Skipped row with no user_id: {row}")
                    continue

                value = ",".join(row)  # one CSV row = one message
                key = row[1]           # user_id decides the partition

                future = producer.send(TOPIC, key=key, value=value)
                meta = future.get(timeout=10)  # wait for the broker to confirm

                print(f"partition={meta.partition} offset={meta.offset} key={key} value={value}")
                sent += 1
                time.sleep(DELAY_SECONDS)  # stream gradually, not all at once
    finally:
        # Always send anything still buffered and close the connection.
        producer.flush()
        producer.close()

    print(f"Done. Sent {sent} messages to '{TOPIC}'. Skipped {skipped}.")


if __name__ == "__main__":
    main()
