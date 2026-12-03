"""Producer: streams live crypto trades from Coinbase into Kafka.

Data source: the public Coinbase Exchange websocket feed (no API key needed),
"matches" channel = one message per executed trade.

Usage:
    python producer.py                    # live Coinbase feed, falls back to synthetic if offline
    python producer.py --source live      # live only (keeps retrying)
    python producer.py --source synthetic # realistic simulated trades, no internet needed
"""

import argparse
import asyncio
import json
import math
import random
import signal
import time
from datetime import datetime, timezone

import websockets
from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from common import ALERTS_TOPIC, KAFKA_BOOTSTRAP, SYMBOLS, TRADES_TOPIC, encode

COINBASE_WS_URL = "wss://ws-feed.exchange.coinbase.com"
LIVE_FAILURES_BEFORE_FALLBACK = 3   # used by --source auto
IDLE_TIMEOUT_S = 30                 # reconnect if no message arrives for this long

stats = {"sent": 0, "failed": 0, "started": time.time()}
stop_event = asyncio.Event()


# ---------------------------------------------------------------- Kafka setup
def ensure_topics() -> None:
    """Create the topics with 3 partitions if they do not exist yet."""
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    wanted = [NewTopic(t, num_partitions=3, replication_factor=1) for t in (TRADES_TOPIC, ALERTS_TOPIC)]
    for topic, future in admin.create_topics(wanted).items():
        try:
            future.result()
            print(f"[producer] created topic {topic}")
        except KafkaException as exc:
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise


def make_producer() -> Producer:
    """Kafka producer that waits for the broker to confirm every write."""
    return Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "acks": "all",
        "enable.idempotence": True,   # no duplicates caused by producer retries
        "linger.ms": 20,              # tiny batching window for throughput
    })


def on_delivery(err, msg) -> None:
    """Called by Kafka once per message to report success or failure."""
    if err is not None:
        stats["failed"] += 1
        print(f"[producer] delivery failed: {err}")
    else:
        stats["sent"] += 1


def send(producer: Producer, event: dict) -> None:
    # Key = symbol, so every trade of one coin lands in the same partition and
    # stays in order for the per-symbol rolling calculations downstream.
    producer.produce(TRADES_TOPIC, key=event["symbol"], value=encode(event), on_delivery=on_delivery)
    producer.poll(0)  # serve delivery callbacks without blocking


# ---------------------------------------------------------------- live source
def coinbase_to_event(msg: dict) -> dict | None:
    """Convert a Coinbase 'match' message into our event schema."""
    if msg.get("type") not in ("match", "last_match"):
        return None
    price = float(msg["price"])
    size = float(msg["size"])
    # Coinbase reports the MAKER's side; the aggressive (taker) side is the opposite.
    taker_side = "SELL" if msg["side"] == "buy" else "BUY"
    return {
        "trade_id": f"{msg['product_id']}-{msg['trade_id']}",
        "event_time": msg["time"],
        "symbol": msg["product_id"],
        "side": taker_side,
        "price": price,
        "size": size,
        "notional": round(price * size, 2),
        "source": "coinbase",
    }


async def run_live(producer: Producer, give_up_after: int | None) -> bool:
    """Stream from Coinbase. Returns False if it gave up (for auto fallback)."""
    failures = 0
    while not stop_event.is_set():
        try:
            async with websockets.connect(COINBASE_WS_URL, ping_interval=20) as ws:
                await ws.send(json.dumps({"type": "subscribe", "product_ids": SYMBOLS, "channels": ["matches"]}))
                print(f"[producer] connected to Coinbase, streaming {SYMBOLS}")
                failures = 0
                while not stop_event.is_set():
                    raw = await asyncio.wait_for(ws.recv(), timeout=IDLE_TIMEOUT_S)
                    event = coinbase_to_event(json.loads(raw))
                    if event:
                        send(producer, event)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # network drop, timeout, DNS failure, ...
            failures += 1
            print(f"[producer] live feed error ({failures}): {exc!r}")
            if give_up_after is not None and failures >= give_up_after:
                return False
            await asyncio.sleep(min(30, 2 ** failures))  # exponential backoff
    return True


# ----------------------------------------------------------- synthetic source
# Rough starting prices and trade rates (trades per second) per symbol.
SYNTH_PARAMS = {
    "BTC-USD": {"price": 90000.0, "rate": 4.0, "median_usd": 400.0},
    "ETH-USD": {"price": 3000.0, "rate": 3.0, "median_usd": 250.0},
    "SOL-USD": {"price": 140.0, "rate": 2.0, "median_usd": 120.0},
}


async def run_synthetic(producer: Producer) -> None:
    """Realistic fake trades: random-walk prices, Poisson arrivals, heavy-tailed sizes."""
    print("[producer] using SYNTHETIC trades")
    prices = {s: SYNTH_PARAMS.get(s, {"price": 100.0})["price"] for s in SYMBOLS}
    counter = int(time.time() * 1000)
    total_rate = sum(SYNTH_PARAMS.get(s, {"rate": 1.0})["rate"] for s in SYMBOLS)
    while not stop_event.is_set():
        await asyncio.sleep(random.expovariate(total_rate))  # Poisson arrivals
        symbol = random.choices(SYMBOLS, weights=[SYNTH_PARAMS.get(s, {"rate": 1.0})["rate"] for s in SYMBOLS])[0]
        params = SYNTH_PARAMS.get(symbol, {"median_usd": 100.0})
        prices[symbol] *= math.exp(random.gauss(0, 0.0002))      # small log-normal price step
        usd = params["median_usd"] * math.exp(random.gauss(0, 1.4))  # log-normal trade size
        counter += 1
        price = round(prices[symbol], 2)
        send(producer, {
            "trade_id": f"{symbol}-SYN-{counter}",
            "event_time": datetime.now(timezone.utc).isoformat(),
            "symbol": symbol,
            "side": random.choice(["BUY", "SELL"]),
            "price": price,
            "size": round(usd / price, 8),
            "notional": round(usd, 2),
            "source": "synthetic",
        })


# ---------------------------------------------------------------------- main
async def report_progress() -> None:
    """Print a heartbeat every 10 seconds so you can see the stream is alive."""
    while not stop_event.is_set():
        await asyncio.sleep(10)
        elapsed = time.time() - stats["started"]
        print(f"[producer] sent={stats['sent']} failed={stats['failed']} ({stats['sent'] / elapsed:.1f} msg/s)")


async def main(source: str) -> None:
    ensure_topics()
    producer = make_producer()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    reporter = asyncio.create_task(report_progress())
    try:
        if source == "synthetic":
            await run_synthetic(producer)
        elif source == "live":
            await run_live(producer, give_up_after=None)
        else:  # auto: live first, synthetic if the live feed is unreachable
            ok = await run_live(producer, give_up_after=LIVE_FAILURES_BEFORE_FALLBACK)
            if not ok and not stop_event.is_set():
                print("[producer] live feed unreachable, switching to synthetic")
                await run_synthetic(producer)
    finally:
        reporter.cancel()
        print("[producer] flushing...")
        producer.flush(10)
        print(f"[producer] stopped. total sent={stats['sent']}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Stream crypto trades into Kafka")
    parser.add_argument("--source", choices=["auto", "live", "synthetic"], default="auto")
    asyncio.run(main(parser.parse_args().source))
