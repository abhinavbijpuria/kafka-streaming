# Part II — JSON Streaming: Report

## How to run

Run these from the `kafka-streaming` folder, with the venv turned on.

```bash
# Phase 1 - clean data
python json_lab/producer_json.py
python json_lab/consumer_json.py

# Schema evolution: remove a field
python json_lab/producer_json.py --drop-field country --limit 10
python json_lab/producer_json.py --drop-field timestamp --limit 10

# Phase 2 - dirty data and topic derivation
python json_lab/producer_json.py --raw --csv csv_lab/data/transactions_dirty.csv
python json_lab/router_json.py
python json_lab/consumer_json.py transactions_filtered json-filtered-group
```

## My schema (Tasks 1 and 2)

| Field | Type | Why |
|---|---|---|
| `transaction_id` | integer | It is an id, a whole number |
| `user_id` | integer | It is an id too. I also use it as the key |
| `amount` | float | It is a number with decimals |
| `timestamp` | text, `YYYY-MM-DD HH:MM:SS` | JSON has no date type, so I use one fixed text format |
| `currency`, `country` | text, optional | I added them later (schema evolution) |

The key is `user_id`, like in Part I. So each user stays in one partition.
I checked: there are 11 users and each one is in one partition only.

## What I saw

### Producer and consumer (Tasks 2 and 3)

- The producer turns each CSV row into a JSON object with real types. If a row
  cannot be converted, the producer does not send it.
- The consumer checks every message again. It does not trust the producer.
- If a message is bad, the consumer prints the problem, counts it, and
  continues. It does not crash.

### Schema evolution (Task 4)

| What I changed | Messages sent | What the consumer did |
|---|---|---|
| Nothing (4 fields) | 200 | all valid |
| Added `currency` and `country` | 200 | all valid. The consumer ignores fields it does not know |
| Removed `country` (optional) | 10 | all valid |
| Removed `timestamp` (required) | 10 | all 10 invalid: `Missing field: timestamp` |

When I read the whole topic again, I got 420 messages: 410 valid and 10 invalid.

What I learned:

- Adding a field is safe.
- Removing an optional field is safe.
- Removing a required field breaks the consumer.
- Old and new messages stay together in the same topic. The consumer must be
  able to read all the versions.

### Topic derivation (Task 5)

I wrote `router_json.py`. It reads the topic `transactions_raw` and sends each
message to one of two new topics:

```
transactions_raw  --->  transactions_filtered   good events
                  \-->  transactions_rejected   bad events, with the reason
```

The rules:

1. The message must be a JSON object.
2. The values must have the right types.
3. If a `transaction_id` was already accepted, the next one is a duplicate and
   is rejected.

Result with the 14 rows of `transactions_dirty.csv`:

| Topic | Messages |
|---|---|
| `transactions_raw` | 14 |
| `transactions_filtered` | 6 (transactions 1, 2, 5, 7, 8, 10) |
| `transactions_rejected` | 8 (the 7 bad rows and the second copy of transaction 2) |

Then I read `transactions_filtered` with my normal consumer: 6 valid, 0 invalid.

- I do not delete bad messages. I keep them in `transactions_rejected` with the
  reason and the place they came from. So I can look at them later.
- The router keeps the same key. So the order for each user stays the same in
  the new topics.
- The two copies of transaction 2 have the same key, so they are in the same
  partition and arrive one after the other. That is why the router can catch
  the duplicate.
- The router remembers the ids only in memory. If it restarts, it forgets them.

### Replay and debugging (Task 6)

- I read `transactions_json` with a new group name. Kafka gave me all 420
  messages again from the start, including the 10 bad ones.
- For each bad message, the consumer prints the partition and the offset. So I
  know exactly where the bad message is.
- The raw topic never changes. If a rule in my router is wrong, I can fix the
  code and run the router again from the start with a new group name.

## Reflection questions

**Why is JSON better than CSV for streaming?**

- Each message has the field names inside it. We can understand one message
  alone, with no header.
- The position of a value does not matter.
- JSON has types: number, text, null.
- We can add a new field and old consumers still work.
- If a message is broken, reading it gives a clear error. In CSV the columns
  just move and nobody notices.
- The bad side: JSON messages are bigger.

**What problems does schema evolution introduce?**

- Old and new messages are in the same topic. The consumer must read all of them.
- If we remove or rename a required field, or change its type, old consumers break.
- Producers and consumers are updated at different times. So changes must be
  done in a safe order.
- JSON does not check any of this by itself. Real projects use a *schema
  registry* to control the changes.

**Why is Kafka often used as a source of truth?**

- Kafka is a log. Messages are added at the end and are never changed.
- Reading a message does not delete it.
- Messages stay in order inside each partition.
- Many consumers can read the same data, each at its own speed.
- If a consumer has a bug, we fix it and read everything again from the start.
  I did this with the router and the new topics.
