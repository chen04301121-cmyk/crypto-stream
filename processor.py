"""Consumer 2 (consumer group "trade-analytics"): stream processing.

Reads the same trades topic as the db-writer but in its OWN consumer group, so it
gets its own full copy of the stream. As trades arrive it:

  1. Maintains 1-minute tumbling-window stats per symbol in table minute_stats
     (trade count, volume, USD notional, buy share, VWAP, high, low).
  2. Flags trades in table trade_alerts and on topic crypto-trade-alerts:
       LARGE_TRADE  - notional >= LARGE_TRADE_USD
       SIZE_ANOMALY - sequential anomaly detection: log(notional) is more than
                      ANOMALY_Z standard deviations above that symbol's rolling
                      mean over its last ROLLING_N trades.
"""

import math
import signal
import statistics
import time
from collections import defaultdict, deque
from datetime import datetime

import psycopg
from confluent_kafka import Consumer, KafkaError, Producer

from common import (ALERTS_TOPIC, ANOMALY_Z, DATABASE_URL, KAFKA_BOOTSTRAP,
                    LARGE_TRADE_USD, TRADES_TOPIC, decode, encode)

GROUP_ID = "trade-analytics"
BATCH_SIZE = 500
ROLLING_N = 300      # trades of history kept per symbol for the anomaly model
MIN_HISTORY = 50     # do not score until we have this many trades

UPSERT_MINUTE_SQL = """
    INSERT INTO minute_stats
        (minute, symbol, trade_count, volume, notional, buy_notional, vwap, high, low)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (minute, symbol) DO UPDATE SET
        trade_count  = minute_stats.trade_count + EXCLUDED.trade_count,
        volume       = minute_stats.volume + EXCLUDED.volume,
        notional     = minute_stats.notional + EXCLUDED.notional,
        buy_notional = minute_stats.buy_notional + EXCLUDED.buy_notional,
        -- merge two VWAPs by weighting each with its volume
        vwap = (minute_stats.vwap * minute_stats.volume + EXCLUDED.vwap * EXCLUDED.volume)
               / NULLIF(minute_stats.volume + EXCLUDED.volume, 0),
        high = GREATEST(minute_stats.high, EXCLUDED.high),
        low  = LEAST(minute_stats.low, EXCLUDED.low),
        updated_at = now()
"""

INSERT_ALERT_SQL = """
    INSERT INTO trade_alerts
        (trade_id, alert_type, event_time, symbol, side, price, size, notional, zscore)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (trade_id, alert_type) DO NOTHING
"""

running = True


def stop(*_):
    global running
    running = False


def parse_time(value: str) -> datetime:
    """Parse ISO-8601 timestamps such as '2026-12-03T03:20:27.123Z'."""
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def new_window() -> dict:
    return {"count": 0, "volume": 0.0, "notional": 0.0, "buy": 0.0, "pv": 0.0,
            "high": -math.inf, "low": math.inf}


class AnomalyDetector:
    """Rolling z-score of log(trade notional), one history per symbol."""

    def __init__(self):
        self.history = defaultdict(lambda: deque(maxlen=ROLLING_N))

    def score(self, symbol: str, notional: float) -> float | None:
        """Return the z-score of this trade vs. recent history, then learn from it."""
        x = math.log(max(notional, 0.01))
        hist = self.history[symbol]
        z = None
        if len(hist) >= MIN_HISTORY:
            mean = statistics.fmean(hist)
            std = statistics.pstdev(hist)
            if std > 0:
                z = (x - mean) / std
        hist.append(x)
        return z


def process_batch(events: list[dict], detector: AnomalyDetector):
    """Turn a batch of trades into window updates and alerts (pure logic, no I/O)."""
    windows = defaultdict(new_window)
    alerts = []
    for e in events:
        ts = parse_time(e["event_time"])
        minute = ts.replace(second=0, microsecond=0)  # tumbling 1-minute window
        w = windows[(minute, e["symbol"])]
        w["count"] += 1
        w["volume"] += e["size"]
        w["notional"] += e["notional"]
        w["pv"] += e["price"] * e["size"]
        w["high"] = max(w["high"], e["price"])
        w["low"] = min(w["low"], e["price"])
        if e["side"] == "BUY":
            w["buy"] += e["notional"]

        base = (e["trade_id"], None, ts, e["symbol"], e["side"], e["price"], e["size"], e["notional"])
        if e["notional"] >= LARGE_TRADE_USD:
            alerts.append(base[:1] + ("LARGE_TRADE",) + base[2:] + (None,))
        z = detector.score(e["symbol"], e["notional"])
        if z is not None and z >= ANOMALY_Z:
            alerts.append(base[:1] + ("SIZE_ANOMALY",) + base[2:] + (round(z, 2),))

    minute_rows = [
        (minute, symbol, w["count"], w["volume"], w["notional"], w["buy"],
         w["pv"] / w["volume"] if w["volume"] else 0.0, w["high"], w["low"])
        for (minute, symbol), w in windows.items()
    ]
    return minute_rows, alerts


def main() -> None:
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TRADES_TOPIC])
    alert_producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
    conn = psycopg.connect(DATABASE_URL)
    detector = AnomalyDetector()
    print(f"[analytics] consuming '{TRADES_TOPIC}' -> minute_stats, trade_alerts, '{ALERTS_TOPIC}'")

    processed, alert_total, last_report = 0, 0, time.time()
    try:
        while running:
            messages = consumer.consume(num_messages=BATCH_SIZE, timeout=1.0)
            events = []
            for msg in messages:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        print(f"[analytics] kafka error: {msg.error()}")
                    continue
                events.append(decode(msg.value()))
            if not events:
                continue

            minute_rows, alerts = process_batch(events, detector)
            with conn.cursor() as cur:
                cur.executemany(UPSERT_MINUTE_SQL, minute_rows)
                if alerts:
                    cur.executemany(INSERT_ALERT_SQL, alerts)
            conn.commit()
            consumer.commit(asynchronous=False)

            # Also publish each alert to a second topic for any downstream service
            for a in alerts:
                alert_producer.produce(ALERTS_TOPIC, key=a[3], value=encode({
                    "trade_id": a[0], "alert_type": a[1], "event_time": a[2].isoformat(),
                    "symbol": a[3], "side": a[4], "price": a[5], "notional": a[7], "zscore": a[8],
                }))
                print(f"[analytics] ALERT {a[1]} {a[3]} {a[4]} ${a[7]:,.0f}" + (f" z={a[8]}" if a[8] else ""))
            alert_producer.poll(0)

            processed += len(events)
            alert_total += len(alerts)
            if time.time() - last_report > 10:
                print(f"[analytics] processed={processed} alerts={alert_total}")
                last_report = time.time()
    finally:
        consumer.close()
        alert_producer.flush(5)
        conn.close()
        print(f"[analytics] stopped. processed={processed} alerts={alert_total}")


if __name__ == "__main__":
    main()
