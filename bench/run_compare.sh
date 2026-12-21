#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if ! docker info >/dev/null 2>&1; then
  echo "Docker daemon is not running. Start Docker Desktop to run Kafka KRaft & Redpanda comparison."
  exit 1
fi

echo "Starting Kafka (KRaft) and Redpanda containers..."
docker compose -f bench/docker-compose.compare.yml up -d
trap 'docker compose -f bench/docker-compose.compare.yml down -v' EXIT

echo "Waiting for Kafka and Redpanda to become ready..."
sleep 12

echo "--- Kafka KRaft (100k x 1KB, 4 partitions) ---"
docker exec brook-bench-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:19092 --create --if-not-exists --topic bench-cmp --partitions 4 --replication-factor 1
docker exec brook-bench-kafka /opt/kafka/bin/kafka-producer-perf-test.sh \
  --topic bench-cmp --num-records 100000 --record-size 1024 --throughput -1 \
  --producer-props bootstrap.servers=kafka:19092 acks=1 batch.size=16384 linger.ms=0

echo "--- Redpanda (100k x 1KB, 4 partitions) ---"
docker exec brook-bench-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server redpanda:19092 --create --if-not-exists --topic bench-cmp --partitions 4 --replication-factor 1
docker exec brook-bench-kafka /opt/kafka/bin/kafka-producer-perf-test.sh \
  --topic bench-cmp --num-records 100000 --record-size 1024 --throughput -1 \
  --producer-props bootstrap.servers=redpanda:19092 acks=1 batch.size=16384 linger.ms=0

echo "--- Container Memory Snapshot (idle after produce) ---"
docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}' brook-bench-kafka brook-bench-redpanda

echo "--- Brook (single-node benchmark) ---"
./bench/run_brook.sh
