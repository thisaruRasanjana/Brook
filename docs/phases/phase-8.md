# Phase 8 Report — Soak Tests, Benchmarks & Release Packaging

- **Date:** 2026-12-21
- **Branch:** `dev`
- **Benchmark Report:** [bench/results/phase8.md](../../bench/results/phase8.md)

## Summary

Hardened Brook with a dual-protocol soak & leak test, captured fresh single-node benchmark numbers, added minimal multi-stage Docker release packaging, and wired `release` / `docker-build` targets into `Makefile`.

### What Changed

- **`test/phase8_soak_test.go`:** Sustained dual-listener (native + Kafka wire) workload running concurrent producers (`acks=1`), a live consumer verifying strict contiguous offsets, Kafka wire `JoinGroup` + `OffsetCommit`, goroutine leak bound check, heap usage logging, and clean restart durability verification (default `3s` in `make test`; configurable via `BROOK_SOAK_DURATION`).
- **`Dockerfile` & `.dockerignore`:** Multi-stage build (`golang:1.26-alpine` → `alpine:3.21`) compiling static `CGO_ENABLED=0` `brook` and `brookctl` binaries with `-trimpath -ldflags "-s -w ..."`, running as non-root user `brook` (`uid 10001`), exposing `9092`/`9093`/`9094`/`9095`, with `HEALTHCHECK` against `/healthz`.
- **`Makefile` & `cmd/brook/main.go`:** Added `release` and `docker-build` targets; updated version banner to `0.1.0-dev (phase-8)`.
- **`bench/results/phase8.md`:** Recorded fresh Phase 8 single-node Brook benchmarks via `./bench/run_brook.sh` (restored `bench/results/phase4-single-node.md` to preserve Phase 4 history).
- **`README.md`:** Updated status, roadmap table, release/Docker quick-start commands, and documentation links.

## Verification Outputs

### Extended 20s Soak Test (`BROOK_SOAK_DURATION=20s go test -race -count=1 -v -run TestPhase8Soak ./test`)

```text
=== RUN   TestPhase8SoakAndRestartDurability
    phase8_soak_test.go:364: soak=20s produced=394960 (native=192269 kafka=202691) consumed_live=394957 verified_after_restart=394960 heap_inuse=1.99MiB goroutines=2->2
--- PASS: TestPhase8SoakAndRestartDurability (23.49s)
PASS
ok  	github.com/brook/test	25.262s
```

### Single-Node Benchmarks (`./bench/run_brook.sh`)

```text
Host: Darwin arm64 (Apple M2), Go 1.26.1
Binary size: 14M | Startup (to /healthz): 593.0 ms | Idle RSS: 14.17 MiB | Under-load RSS: 28.44 MiB
```

| Workload | Partitions | Msg Size | Batch | Acks | Workers | Throughput (msgs/s) | Throughput (MB/s) | p50 (ms) | p99 (ms) | p99.9 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| produce-100B-1p-acks1 | 1 | 100 B | 100 | 1 | 1 | 1,810,908 | 172.70 | 0.045 | 0.170 | 0.298 |
| produce-100B-1p-acks0 | 1 | 100 B | 100 | 0 | 1 | 2,248,003 | 214.39 | 0.039 | 0.111 | 0.231 |
| produce-1KB-1p-acks1 | 1 | 1024 B | 100 | 1 | 1 | 777,512 | 759.29 | 0.093 | 1.114 | 3.404 |
| produce-1KB-4p-acks1 | 4 | 1024 B | 100 | 1 | 4 | 1,274,249 | 1244.38 | 0.239 | 3.785 | 7.024 |
| consume-1KB-4p | 4 | 1024 B | 100 | 1 | 4 | 2,331,998 | 2277.34 | 1.648 | 2.769 | 2.774 |
| mixed-1KB-4p-acks1 | 4 | 1024 B | 100 | 1 | 4 | 1,229,740 | 1200.92 | 0.535 | 7.376 | 22.106 |

### Full Test Suite (`make test`)

```text
go test -race -count=1 ./...
?   	github.com/brook/cmd/brook	[no test files]
ok  	github.com/brook/cmd/brookbench	1.735s
?   	github.com/brook/cmd/brookctl	[no test files]
?   	github.com/brook/internal/api	[no test files]
ok  	github.com/brook/internal/batch	2.100s
ok  	github.com/brook/internal/broker	3.011s
ok  	github.com/brook/internal/config	4.204s
ok  	github.com/brook/internal/controller	3.385s
ok  	github.com/brook/internal/group	4.135s
ok  	github.com/brook/internal/log	11.693s
ok  	github.com/brook/internal/metrics	5.323s
ok  	github.com/brook/internal/raft	6.620s
ok  	github.com/brook/internal/replication	4.418s
ok  	github.com/brook/internal/server	3.946s
ok  	github.com/brook/internal/wire/kafka	4.133s
ok  	github.com/brook/internal/wire/native	3.892s
?   	github.com/brook/pkg/client	[no test files]
ok  	github.com/brook/test	17.497s
```

### Docker Image Build & Smoke Test (`make docker-build`)

```text
[+] Building 9.0s (19/19) FINISHED docker:desktop-linux
brook:0.1.0-dev 29.7MB
GET http://127.0.0.1:19093/healthz -> ok
```

> **Bug caught & fixed during smoke test:** Initial container startup failed with `mkdir ./data: permission denied` as non-root user `brook` because `WORKDIR` was `/`. Added `WORKDIR /var/lib/brook` in `Dockerfile`, rebuilt, and verified `/healthz` returns `ok`.

### Fair Apples-to-Apples Head-to-Head (All 3 in Docker, Same Kafka 3.8 Client)

All three brokers ran inside Docker containers on the same bridge network and were driven by the exact same unmodified Apache Kafka 3.8.0 `kafka-producer-perf-test.sh` client (`100k × 1 KB`, 4 partitions, `acks=1`, `batch.size=16384`, `linger.ms=0`).

| Broker | Throughput (records/s) | Throughput (MB/s) | Avg Latency | p50 (ms) | p99 (ms) | p99.9 (ms) | Container Memory |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Kafka KRaft 3.8.0** | 76,511 | 74.72 | 290.32 ms | 311 | 406 | 411 | `458.8 MiB` |
| **Redpanda v24.2.11** | 156,250 | 152.59 | 56.06 ms | 58 | 84 | 85 | `568.4 MiB` |
| **Brook 0.1.0-dev** | **166,945** | **163.03** | **9.79 ms** | **3** | **29** | **31** | **`18.05 MiB`** |

```text
--- Kafka KRaft (100k x 1KB, 4 partitions) ---
100000 records sent, 76511.094109 records/sec (74.72 MB/sec), 290.32 ms avg latency, 411.00 ms max latency, 311 ms 50th, 384 ms 95th, 406 ms 99th, 411 ms 99.9th.
--- Redpanda (100k x 1KB, 4 partitions) ---
100000 records sent, 156250.000000 records/sec (152.59 MB/sec), 56.06 ms avg latency, 126.00 ms max latency, 58 ms 50th, 81 ms 95th, 84 ms 99th, 85 ms 99.9th.
--- Brook (100k x 1KB, 4 partitions, advertised.addr=brook-cmp-test:9095) ---
100000 records sent, 166944.908180 records/sec (163.03 MB/sec), 9.79 ms avg latency, 225.00 ms max latency, 3 ms 50th, 28 ms 95th, 29 ms 99th, 31 ms 99.9th.
--- Container Memory Snapshot (idle after produce) ---
brook-bench-kafka      458.8MiB / 3.827GiB
brook-bench-redpanda   568.4MiB / 3.827GiB
brook-cmp-test         18.05MiB / 3.827GiB
```

## Known Limits & Next Steps

- Unmodified Apache Kafka 3.8.0 `kafka-topics.sh` and `kafka-producer-perf-test.sh` both succeed against Brook's Kafka listener (`--kafka-addr :9095`) after falling back from `ApiVersions v3` to `v0`.
- Next: **Phase 9** — End-to-end AI embedding pipeline demo (Docker Compose).
