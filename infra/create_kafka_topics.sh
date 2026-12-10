#!/usr/bin/env bash
# Create all project Kafka topics with 7-day retention (idempotent).
set -euo pipefail

KAFKA_BIN="${KAFKA_HOME:-/opt/bigdata/kafka}/bin"
BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"
RETENTION_MS="${KAFKA_RETENTION_MS:-604800000}"

create_topic() {
  local topic="$1"
  local partitions="$2"
  "$KAFKA_BIN/kafka-topics.sh" \
    --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$topic" \
    --partitions "$partitions" \
    --replication-factor 1 \
    --config "retention.ms=$RETENTION_MS"
}

create_topic crypto-market 2
create_topic cyber-certs 1
create_topic crypto-processed 1
create_topic cyber-certs-processed 2

"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list
