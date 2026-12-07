# Part I — CSV Streaming: Report

## How to run

Run these from the `kafka-streaming` folder, with the venv turned on.

```bash
# Phase 1 - clean data
python csv_lab/producer_csv.py
python csv_lab/consumer_csv.py

# Phase 2 - dirty data
python csv_lab/producer_csv.py csv_lab/data/transactions_dirty.csv transactions_csv_dirty
python csv_lab/consumer_csv.py transactions_csv_dirty csv-dirty-group
```

Note: `requirements.txt` asks for `kafka-python==2.0.2`. That version does not
work on Python 3.12 or newer. I used `kafka-python` 3.0.13 with Python 3.14.

## My topic (Task 2)

| Choice | Value | Why |
|---|---|---|
| Topic name | `transactions_csv` | The name says what the data is and its format |
| Partitions | 3 (changed to 6 later for Task 7) | With only 1 partition I could not see ordering or consumer groups |
| Replication factor | 1 | I have only one broker, so there is no place for a second copy |
| Key | `user_id` | All messages of one user go to the same partition, so they stay in order |
| Value | one CSV line as text | One row = one message |

## What I saw

### Producer and consumer (Tasks 3 and 4)

- The producer sends one row, waits 0.2 seconds, then sends the next one.
  200 rows take about 40 seconds.
- After one run, partition 0 had 108 messages, partition 1 had 12 and
  partition 2 had 80.
- The partitions are not equal. There are only 11 users, and Kafka picks the
  partition from the key. It does not try to balance them.
- Each partition has its own offsets. They start at 0 and go up by 1.

### Offsets and replay (Task 5)

- I stopped the consumer and started it again with the **same group**. It did
  not show the old messages again. Kafka remembered where the group stopped.
- I sent new messages while the consumer was stopped. They were not lost. Kafka
  kept them, and the consumer read them when it started again. The number of
  waiting messages is called the *lag*.
- I changed the group name from `csv-lab-group` to `csv-lab-group-2`. The
  consumer read everything again from the start. A new group has no saved
  position, so it begins at offset 0.
- Reading a message does not delete it.

### Consumer groups (Task 6)

I started two consumers, A and B, with the same group name (`csv-group-test`).
The topic had 6 partitions. Then I ran the producer once (200 messages) and
stopped A in the middle.

| Moment | Consumer A | Consumer B |
|---|---|---|
| Only A is running | has partitions 0-5, reads all 800 old messages | not started |
| A and B are running | has partitions 0, 1, 2 | has partitions 3, 4, 5 |
| Producer is running | reads 31 new messages | reads 71 new messages |
| A is stopped | - | has partitions 0-5, reads the last 98 messages |

- Kafka splits the partitions between the consumers of a group. One partition
  goes to only one consumer, so A and B never got the same message.
- When B started, Kafka took partitions 3-5 from A and gave them to B. This is
  called a *rebalance*.
- When A stopped, Kafka gave A's partitions to B. B continued from the place
  where A stopped.
- A read 31 messages and B read 169. That is 200 in total, the same number the
  producer sent. No message was lost and no message was read twice.
- The work was not shared equally, because the users are not spread equally
  over the partitions. Partition 1 got no message at all in this run.
- Having more consumers than partitions is useless. With 6 partitions, a 7th
  consumer would get nothing.

### Ordering (Task 7)

- With 3 partitions, each user was in one partition only. Their messages were
  in the right order.
- Then I changed the topic to 6 partitions. After that, 8 of the 11 users were
  in **two** partitions. For example, user 100 has old messages in partition 0
  and new messages in partition 3.
- Why: Kafka picks the partition with `hash(key) % number of partitions`. When
  the number of partitions changes, the answer changes too. The old messages
  stay where they are.
- Problem: Kafka keeps the order only inside one partition. So now a consumer
  can read a user's new message before an old one.

### Dirty data (Phase 2)

I sent the 14 rows of `transactions_dirty.csv`. The producer gave no error.
Kafka accepted all of them. I only saw the problems in the consumer:

| Result | Count | Rows |
|---|---|---|
| OK | 6 | transactions 1, 2, 5, 7, 8, 10 |
| Invalid | 7 | empty amount (3), user_id `abc` (4), timestamp `not-a-date` (6), amount `seven` (9), empty timestamp (11), timestamp `2024/01/01 10:10:00` (12), only 2 columns (13) |
| Duplicate | 1 | transaction 2 was sent two times |

My choices:

- The producer does not check the data. It only skips a row that has no
  `user_id` column, because it needs a key.
- The consumer checks 4 things: there are 4 columns, the ids are numbers, the
  amount is a number, and the timestamp looks like `YYYY-MM-DD HH:MM:SS`.
- I reject the `2024/01/01` timestamp. I do not try to fix it, because guessing
  a date format can give a wrong date.
- I find duplicates with the `transaction_id`. If I run the producer two times
  on the same file, the second run is also shown as duplicates. This is normal:
  Kafka does not remove duplicates.

## Reflection questions

**Why does Kafka not care about CSV structure?**

Kafka only stores bytes. It never opens the message to read it. It does not
know what a column or a number is. That is why it accepted the dirty rows with
no error. Only the producer and the consumer know the format.

**What problems arise from CSV in streaming systems?**

- A message has no header. We only know what a value means from its position.
  If someone adds, removes or moves a column, the consumer breaks.
- CSV has no types. `seven`, an empty value and `19.99` are all just text.
- If a column is missing, or a value contains a comma, the other columns move.
- There is no clear way to say "no value".
- Every consumer must write the same checking code again.

**Why are offsets critical?**

An offset is the position of a message in a partition. Kafka saves the last
offset each group has read. With this, a consumer can:

- stop and start again without losing messages or reading them twice,
- know how many messages are still waiting (the lag),
- read old messages again by going back to an earlier offset.
