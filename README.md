# Live Crypto Trade Stream

**Live dashboard:** https://chen-crypto-stream.streamlit.app/

A real-time data pipeline that streams every BTC, ETH and SOL trade from Coinbase
through Apache Kafka into PostgreSQL, computes rolling market statistics and trade
alerts while the stream runs, and shows everything on a self-refreshing Streamlit
dashboard.

## Story

Crypto markets trade 24/7, and a trading desk or risk team wants to know *right now*
how much is trading, which side is pushing the price, and whether an unusually large
order just hit the book. Batch reports that run once a day are too slow for that. This
project builds the streaming backbone for such a monitor: trades appear on the
dashboard within a couple of seconds of happening on the exchange, per-minute VWAP and
volume update continuously, and large or statistically unusual trades are flagged as
they arrive.

## Data source

**Real and live:** the public [Coinbase Exchange websocket feed](https://docs.cdp.coinbase.com/exchange/docs/websocket-overview),
`matches` channel, which sends one message per executed trade. No API key is needed,
so there is nothing secret to keep out of the repository. BTC-USD alone produces
several trades per second around the clock, so the stream easily runs for well over
5 minutes without anyone touching it.

If the feed is unreachable (for example on a network that blocks websockets),
`producer.py` automatically falls back to a synthetic generator with realistic
behaviour: random-walk prices, Poisson trade arrivals and log-normal (heavy-tailed)
trade sizes. Every row records its `source` (`coinbase` or `synthetic`).

Each event has 8 fields:

| Field | Type | Example | Role |
|---|---|---|---|
| `trade_id` | text | `BTC-USD-865127782` | unique id |
| `event_time` | timestamp | `2026-12-03T03:20:27.123Z` | timestamp |
| `symbol` | text | `BTC-USD` | category |
| `side` | text | `BUY` / `SELL` (taker side) | category |
| `price` | float | `91234.56` | numeric |
| `size` | float | `0.0123` | numeric |
| `notional` | float | `1122.19` (USD) | numeric |
| `source` | text | `coinbase` | category |

## System architecture

```mermaid
flowchart LR
    CB[Coinbase websocket<br/>matches channel] --> P[producer.py]
    P -->|key = symbol| T[(Kafka topic<br/>crypto-trades<br/>3 partitions)]
    T -->|group: db-writer| C1[consumer_db.py]
    T -->|group: trade-analytics| C2[processor.py]
    C1 --> DB1[(Postgres<br/>trades)]
    C2 --> DB2[(Postgres<br/>minute_stats<br/>trade_alerts)]
    C2 --> T2[(Kafka topic<br/>crypto-trade-alerts)]
    DB1 --> D[Streamlit dashboard<br/>auto-refresh 2 s]
    DB2 --> D
```

**Kafka concepts used**

- **Producer:** `producer.py` writes each trade to topic `crypto-trades` with `acks=all` and idempotence on.
- **Topic:** `crypto-trades` (3 partitions) for raw trades; `crypto-trade-alerts` for derived alerts.
- **Message key: `symbol`.** Keying by symbol sends every trade of one coin to the same partition, so each coin's trades stay in order for the per-symbol rolling windows and anomaly model downstream.
- **Consumers and consumer groups:** two independent groups read the same topic, and each gets the full stream:
  - `db-writer` (`consumer_db.py`) copies every trade into the `trades` table.
  - `trade-analytics` (`processor.py`) does the stream processing.

Both consumers commit their Kafka offsets only *after* the database commit
(at-least-once). `trades` ignores duplicate `trade_id`s, so a restart never stores a
trade twice.

## Stream processing (Part 4) and extension B (sequential modeling)

`processor.py` works things out from the trades as they arrive:

1. **1-minute tumbling windows per symbol** (`minute_stats`): trade count, coin
   volume, USD notional, buy-side notional, high, low and **VWAP** =
   Σ(price × size) / Σ size. Each batch is merged into the existing row with an
   upsert, so the current minute updates continuously.
2. **Trade alerts** (`trade_alerts` table and `crypto-trade-alerts` topic):
   - `LARGE_TRADE`: a single trade with notional ≥ $25,000 (configurable).
   - `SIZE_ANOMALY`: **sequential anomaly detection.** For each symbol the processor
     keeps the last 300 trades and computes a rolling z-score of log(notional). A
     trade more than 3 standard deviations above its coin's recent behaviour is
     flagged. Because it is relative to each coin's own history, it catches trades
     that are unusual *for that market* (a $9k SOL trade can be anomalous, while the
     same size is ordinary for BTC).

## Dashboard

- **Summary numbers:** trades in the window, USD volume, buy share of volume, BTC last price (with 5-minute change), alert count, and median pipeline latency (exchange time → stored in Postgres).
- **Charts:** price move (% since window start, so coins with very different prices share one axis), USD volume per minute by symbol, trades per minute, and buy pressure per symbol.
- **Derived results from Part 4:** the latest 1-minute VWAP/range table and the live alert table.
- Refreshes every 2 seconds via `st.fragment(run_every="2s")`, with no manual reload. Controls for the time window and symbols are at the top.

## How to run

Prerequisites: Docker Desktop and Python 3.10–3.13.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env

./run_pipeline.sh          # starts Docker services, both consumers and the producer
# in a second terminal:
streamlit run app.py       # http://localhost:8501
```

Or start each piece yourself in separate terminals:

```bash
docker compose up -d       # Kafka (9092), Kafka UI (http://localhost:8080), Postgres (5433)
python consumer_db.py
python processor.py
python producer.py         # --source live | synthetic | auto (default)
```

Check that the table grows while the producer runs:

```bash
docker compose exec postgres psql -U crypto_user -d crypto -c "SELECT count(*) FROM trades;"
```

Clean up everything, including stored data: `docker compose down -v`

## Deployment

The dashboard runs on Streamlit Community Cloud and reads a cloud Postgres database
(Neon); `python setup_db.py` creates the tables there. While demoing, the producer and consumers run locally with `DATABASE_URL` in
`.env` pointing at the cloud database. The dashboard's `DATABASE_URL` is stored in
Streamlit Secrets, never in the repository. When the producer is not running, the
dashboard still opens and shows the last stored data, with a banner saying the stream
is paused.

## Outcome

The pipeline runs end to end on live Coinbase data and the deployed dashboard
updates every 2 seconds. In a run on 2026-12-03 (UTC):

- **Throughput:** the producer sent roughly 30–45 trades per second across the three symbols, with no failed deliveries.
- **Latency:** median time from the trade on Coinbase to the row in Postgres was **0.6–0.7 seconds**.
- **Growing table:** `trades` grew continuously while the producer ran (about 7,000 trades in 15 minutes).
- **Kafka durability:** when the consumers were stopped and restarted, they resumed from their committed offsets and caught up on the messages produced in the meantime, so no trades were lost.
- **Stream processing:** `minute_stats` filled one row per symbol per minute with VWAP, high, low and volume, and the alert rules flagged both `LARGE_TRADE` and `SIZE_ANOMALY` trades as they arrived.

Summary numbers, price moves and per-minute volume from the stream processor:

![Dashboard KPIs and charts](docs/dashboard_kpis_charts.png)

Trade activity and buy pressure by symbol:

![Trades per minute and buy pressure](docs/dashboard_activity.png)

Derived results from Part 4: rolling 1-minute VWAP windows and live trade alerts:

![VWAP windows and alerts](docs/dashboard_derived_results.png)

## Repository layout

| File | Purpose |
|---|---|
| `docker-compose.yml` | Kafka (KRaft), Kafka UI, Postgres |
| `db/init.sql` | Tables: `trades`, `minute_stats`, `trade_alerts` |
| `setup_db.py` | Creates the tables in the database `DATABASE_URL` points to |
| `common.py` | Shared config (env vars) and JSON helpers |
| `producer.py` | Coinbase websocket → Kafka (synthetic fallback) |
| `consumer_db.py` | Kafka → `trades` table (group `db-writer`) |
| `processor.py` | Windows, VWAP, alerts (group `trade-analytics`) |
| `app.py` | Streamlit dashboard |
| `run_pipeline.sh` | One command to start the pipeline |
