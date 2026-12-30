#!/usr/bin/env bash
# Check that Kafka and Redis accept writes and keep data across a restart.
# Expects a running stack: docker compose up -d --wait
set -euo pipefail

cd "$(dirname "$0")/.."

token="smoke-$(date +%s)-$$"
topic="$token"

in_kafka() {
  docker compose exec -T -e KAFKA_HEAP_OPTS=-Xmx256m kafka sh -c "$1"
}

cleanup() {
  in_kafka "/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
    --delete --if-exists --topic $topic" > /dev/null 2>&1 || true
  docker compose exec -T redis redis-cli del "$token" > /dev/null 2>&1 || true
}
trap cleanup EXIT

echo "Writing test data"
in_kafka "/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --create --topic $topic --partitions 1 --replication-factor 1" > /dev/null
in_kafka "echo $token | /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:29092 --topic $topic"
docker compose exec -T redis redis-cli set "$token" ok > /dev/null

echo "Restarting services"
docker compose restart > /dev/null 2>&1
docker compose up -d --wait > /dev/null 2>&1

echo "Reading test data"
message="$(in_kafka "/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic $topic --from-beginning \
  --max-messages 1 --timeout-ms 30000 2> /dev/null" | tr -d '\r')"
value="$(docker compose exec -T redis redis-cli get "$token" | tr -d '\r')"

[ "$message" = "$token" ] || { echo "FAIL kafka: got '$message'"; exit 1; }
[ "$value" = "ok" ] || { echo "FAIL redis: got '$value'"; exit 1; }
echo "Kafka and Redis kept their data across a restart"
