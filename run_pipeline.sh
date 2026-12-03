#!/usr/bin/env bash
# One command to run the whole pipeline locally:
#   Kafka + Postgres (Docker), db-writer consumer, analytics processor, producer.
# Stop everything with Ctrl+C.
set -euo pipefail
export PYTHONUNBUFFERED=1   # write logs immediately instead of buffering
cd "$(dirname "$0")"
mkdir -p logs

echo "Starting Kafka, Kafka UI and Postgres..."
docker compose up -d

echo "Waiting for Kafka to accept connections..."
until docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1; do
  sleep 2
done

PY=python
[ -x .venv/bin/python ] && PY=.venv/bin/python

# Consumers run in the background, logs go to logs/
$PY consumer_db.py > logs/consumer_db.log 2>&1 &
DB_PID=$!
$PY processor.py > logs/processor.log 2>&1 &
PROC_PID=$!
trap 'echo; echo "Stopping consumers..."; kill $DB_PID $PROC_PID 2>/dev/null; wait' EXIT

echo "Consumers started (logs in logs/). Starting producer, Ctrl+C to stop."
$PY producer.py "$@"
