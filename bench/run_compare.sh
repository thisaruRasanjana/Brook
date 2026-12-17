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
sleep 8

echo "--- Kafka KRaft (100k x 1KB, 4 partitions) ---"
docker exec brook-bench-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists --topic bench-cmp --partitions 4 --replication-factor 1
docker exec brook-bench-kafka /opt/kafka/bin/kafka-producer-perf-test.sh \
  --topic bench-cmp --num-records 100000 --record-size 1024 --throughput -1 \
  --producer-props bootstrap.servers=localhost:9092 acks=1 batch.size=16384 linger.ms=0

echo "--- Redpanda (100k x 1KB, 4 partitions) ---"
docker exec brook-bench-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server host.docker.internal:39092 --create --if-not-exists --topic bench-cmp --partitions 4 --replication-factor 1
docker exec brook-bench-kafka /opt/kafka/bin/kafka-producer-perf-test.sh \
  --topic bench-cmp --num-records 100000 --record-size 1024 --throughput -1 \
  --producer-props bootstrap.servers=host.docker.internal:39092 acks=1 batch.size=16384 linger.ms=0

echo "--- Brook (100k x 1KB, 4 partitions) ---"
./bench/run_brook.sh
