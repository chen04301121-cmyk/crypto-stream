"""Consumer 1 (consumer group "db-writer"): copies every trade into Postgres.

Delivery guarantee: at-least-once. Kafka offsets are committed only AFTER the
rows are safely in the database, and the insert ignores duplicate trade_ids,
so a crash and restart never loses or double-stores a trade.
"""

import signal
import time

import psycopg
from confluent_kafka import Consumer, KafkaError

from common import DATABASE_URL, EVENT_FIELDS, KAFKA_BOOTSTRAP, TRADES_TOPIC, decode

GROUP_ID = "db-writer"
BATCH_SIZE = 500

INSERT_SQL = f"""
    INSERT INTO trades ({", ".join(EVENT_FIELDS)})
    VALUES ({", ".join(["%s"] * len(EVENT_FIELDS))})
    ON CONFLICT (trade_id) DO NOTHING
"""

running = True


def stop(*_):
    global running
    running = False


def main() -> None:
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",  # first run: start from the oldest message
        "enable.auto.commit": False,      # we commit manually after the DB write
    })
    consumer.subscribe([TRADES_TOPIC])
    conn = psycopg.connect(DATABASE_URL)
    print(f"[db-writer] consuming '{TRADES_TOPIC}' -> table trades")

    stored, last_report = 0, time.time()
    try:
        while running:
            messages = consumer.consume(num_messages=BATCH_SIZE, timeout=1.0)
            rows = []
            for msg in messages:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        print(f"[db-writer] kafka error: {msg.error()}")
                    continue
                event = decode(msg.value())
                rows.append(tuple(event[f] for f in EVENT_FIELDS))

            if rows:
                with conn.cursor() as cur:
                    cur.executemany(INSERT_SQL, rows)
                conn.commit()                        # 1) data is durable in Postgres
                consumer.commit(asynchronous=False)  # 2) then mark the messages as done
                stored += len(rows)

            if time.time() - last_report > 10:
                print(f"[db-writer] stored {stored} trades so far")
                last_report = time.time()
    finally:
        consumer.close()
        conn.close()
        print(f"[db-writer] stopped. total stored={stored}")


if __name__ == "__main__":
    main()
