# Phase 8 Apples-to-Apples & Single-Node Benchmark Results

- **Host:** Darwin arm64 (Apple M2), Go `1.26.1`
- **Binary size (`bin/brook`):** `14M`
- **Docker image (`brook:0.1.0-dev`):** `29.7 MB` (multi-stage `golang:1.26-alpine` → `alpine:3.21`, non-root user `brook`, `GET /healthz` → `ok`)
- **Startup time (to `/healthz`):** `806.4 ms`
- **Idle RSS (native host):** `14.50 MiB` | **Under-load RSS (native host):** `26.14 MiB`
- **Sync mode:** `os`

## Fair Apples-to-Apples Head-to-Head (All 3 in Docker, Same Client)

All three brokers ran inside Docker containers on the same Docker bridge network and were driven by the **exact same unmodified Apache Kafka 3.8.0 `kafka-producer-perf-test.sh` client** (`100,000 × 1 KB`, 4 partitions, `acks=1`, `batch.size=16384`, `linger.ms=0`).

| Broker | Throughput (records/s) | Throughput (MB/s) | Avg Latency | p50 (ms) | p95 (ms) | p99 (ms) | p99.9 (ms) | Container Memory |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Kafka KRaft 3.8.0** | 76,511 | 74.72 | 290.32 ms | 311 | 384 | 406 | 411 | `458.8 MiB` |
| **Redpanda v24.2.11** | 156,250 | 152.59 | 56.06 ms | 58 | 81 | 84 | 85 | `568.4 MiB` |
| **Brook 0.1.0-dev** | **166,945** | **163.03** | **9.79 ms** | **3** | **28** | **29** | **31** | **`18.05 MiB`** |

> **Honest caveats:** This compares single-node produce (`acks=1`, OS page-cache flush / `sync.mode: os`) with Brook's lighter v1 feature set (no TLS/SASL/ACLs, transactions, idempotent deduplication, log compaction, or flexible `ApiVersions v3`). It does show Brook's hand-written Kafka wire codec is wire-compatible with Apache Kafka 3.8.0's Java tools and delivers competitive throughput, very low latency, and ~25–31× lower container memory on this workload.

### Verbatim Outputs

```text
--- Kafka KRaft (100k x 1KB, 4 partitions) ---
Created topic bench-cmp.
100000 records sent, 76511.094109 records/sec (74.72 MB/sec), 290.32 ms avg latency, 411.00 ms max latency, 311 ms 50th, 384 ms 95th, 406 ms 99th, 411 ms 99.9th.
--- Redpanda (100k x 1KB, 4 partitions) ---
Created topic bench-cmp.
100000 records sent, 156250.000000 records/sec (152.59 MB/sec), 56.06 ms avg latency, 126.00 ms max latency, 58 ms 50th, 81 ms 95th, 84 ms 99th, 85 ms 99.9th.
--- Container Memory Snapshot (Kafka & Redpanda, idle after produce) ---
NAME                   MEM USAGE / LIMIT
brook-bench-kafka      458.8MiB / 3.827GiB
brook-bench-redpanda   568.4MiB / 3.827GiB
```

```text
--- Create topic on Brook via Kafka 3.8 kafka-topics.sh ---
Created topic bench-cmp.
--- Produce 100k x 1KB on Brook via Kafka 3.8 kafka-producer-perf-test.sh ---
[2026-12-21 05:57:19,565] WARN [Producer clientId=perf-producer-client] Bootstrap broker brook-cmp-test:9095 (id: -1 rack: null) disconnected (org.apache.kafka.clients.NetworkClient)
100000 records sent, 166944.908180 records/sec (163.03 MB/sec), 9.79 ms avg latency, 225.00 ms max latency, 3 ms 50th, 28 ms 95th, 29 ms 99th, 31 ms 99.9th.
--- Brook Container Memory Snapshot ---
NAME             MEM USAGE / LIMIT
brook-cmp-test   18.05MiB / 3.827GiB
```

> Note on the single bootstrap warning: Apache Kafka 3.8.0 probes with `ApiVersions v3` (flexible), Brook rejects `v3` as unsupported and closes the connection, and the Java client automatically reconnects and falls back to `ApiVersions v0` before completing topic creation and all 100,000 produces cleanly.

## Brook Native Single-Node Workload Matrix (`./bench/run_brook.sh`)

| Workload | Partitions | Msg Size | Batch | Acks | Workers | Throughput (msgs/s) | Throughput (MB/s) | p50 (ms) | p99 (ms) | p99.9 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| produce-100B-1p-acks1 | 1 | 100 B | 100 | 1 | 1 | 1,483,327 | 141.46 | 0.055 | 0.197 | 0.448 |
| produce-100B-1p-acks0 | 1 | 100 B | 100 | 0 | 1 | 2,314,578 | 220.74 | 0.040 | 0.093 | 0.182 |
| produce-1KB-1p-acks1 | 1 | 1024 B | 100 | 1 | 1 | 818,504 | 799.32 | 0.086 | 1.267 | 2.891 |
| produce-1KB-4p-acks1 | 4 | 1024 B | 100 | 1 | 4 | 1,298,190 | 1267.76 | 0.201 | 5.389 | 9.234 |
| consume-1KB-4p | 4 | 1024 B | 100 | 1 | 4 | 2,666,865 | 2604.36 | 1.467 | 2.224 | 2.283 |
| mixed-1KB-4p-acks1 | 4 | 1024 B | 100 | 1 | 4 | 1,745,278 | 1704.37 | 0.422 | 6.958 | 9.989 |
