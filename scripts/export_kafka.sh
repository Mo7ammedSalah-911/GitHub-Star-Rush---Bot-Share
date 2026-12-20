#!/usr/bin/env bash
# Export every message from both Kafka topics into local JSONL files.
export MSYS_NO_PATHCONV=1
set -e
mkdir -p data/kafka_out

docker exec kafka "/opt/kafka/bin/kafka-console-consumer.sh" \
  --bootstrap-server kafka:29092 --topic github-stars --from-beginning \
  --timeout-ms 15000 > data/kafka_out/github-stars.jsonl

docker exec kafka "/opt/kafka/bin/kafka-console-consumer.sh" \
  --bootstrap-server kafka:29092 --topic github-dropped --from-beginning \
  --timeout-ms 15000 > data/kafka_out/github-dropped.jsonl

echo "Saved data/kafka_out/github-stars.jsonl"
echo "Saved data/kafka_out/github-dropped.jsonl"
