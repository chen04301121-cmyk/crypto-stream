"""Shared configuration and helpers for the producer, consumers and dashboard."""

import json
import os

from dotenv import load_dotenv

# Read settings from a local .env file if it exists (never committed to git)
load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TRADES_TOPIC = os.getenv("TRADES_TOPIC", "crypto-trades")
ALERTS_TOPIC = os.getenv("ALERTS_TOPIC", "crypto-trade-alerts")
DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://crypto_user:crypto_pass@localhost:5433/crypto"
)
SYMBOLS = [s.strip() for s in os.getenv("SYMBOLS", "BTC-USD,ETH-USD,SOL-USD").split(",")]
LARGE_TRADE_USD = float(os.getenv("LARGE_TRADE_USD", "25000"))
ANOMALY_Z = float(os.getenv("ANOMALY_Z", "3.0"))

# Every event on the trades topic has exactly these fields
EVENT_FIELDS = ["trade_id", "event_time", "symbol", "side", "price", "size", "notional", "source"]


def encode(event: dict) -> bytes:
    """Serialize an event dict to JSON bytes for Kafka."""
    return json.dumps(event).encode("utf-8")


def decode(raw: bytes) -> dict:
    """Parse JSON bytes from Kafka back into a dict."""
    return json.loads(raw.decode("utf-8"))
