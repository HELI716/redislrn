#!/bin/bash
# Runs once (kafka-init service) against an already-running broker to create
# the service-events topic with the exact retention config this project is
# built to teach: a 30-day time cap AND a 500MiB size cap, whichever is hit
# first wins. See README for why segment.bytes matters here too.
set -euo pipefail

KAFKA_TOPICS=/opt/kafka/bin/kafka-topics.sh

"$KAFKA_TOPICS" --bootstrap-server kafka:9092 --create --if-not-exists \
  --topic "${SERVICE_EVENTS_TOPIC:-service-events}" \
  --partitions 1 \
  --replication-factor 1 \
  --config "retention.ms=${KAFKA_RETENTION_MS:-2592000000}" \
  --config "retention.bytes=${KAFKA_RETENTION_BYTES:-524288000}" \
  --config "segment.bytes=${KAFKA_SEGMENT_BYTES:-10485760}" \
  --config "cleanup.policy=delete"

echo "--- topic config ---"
"$KAFKA_TOPICS" --bootstrap-server kafka:9092 --describe --topic "${SERVICE_EVENTS_TOPIC:-service-events}"
