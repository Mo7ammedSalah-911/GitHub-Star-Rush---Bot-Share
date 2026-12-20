#!/bin/sh
# check_kafka.sh - shows what is inside the Kafka topics (the "Kafka test")
# Use:  sh scripts/check_kafka.sh                  -> kept topic, 10 messages
#       sh scripts/check_kafka.sh github-dropped   -> dropped topic
export MSYS_NO_PATHCONV=1
TOPIC=${1:-github-stars}
MAX=${2:-10}
docker exec kafka "/opt/kafka/bin/kafka-console-consumer.sh" \
  --bootstrap-server kafka:29092 --topic "$TOPIC" --from-beginning \
  --max-messages "$MAX" --timeout-ms 15000

echo "--- total messages in $TOPIC (per partition: end offsets) ---"
docker exec kafka "/opt/kafka/bin/kafka-get-offsets.sh" \
  --bootstrap-server kafka:29092 --topic "$TOPIC"
