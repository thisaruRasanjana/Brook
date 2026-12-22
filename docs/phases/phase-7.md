# Phase 7 Report — Kafka Wire Protocol Compatibility

- **Date:** 2026-12-20
- **Branch:** `dev`
- **ADR:** [ADR 007: Hand-Written Non-Flexible Kafka Wire Protocol Codec](../adr/007-kafka-wire-protocol.md)

## Summary

Added Kafka wire-protocol compatibility as a strict codec adapter (`internal/wire/kafka`) over the existing `api.Handler` and `RecordBatch v2` storage engine, with zero changes to `internal/log`, `internal/batch`, `internal/group`, `internal/raft`, or `internal/replication`.

### What Changed

- **`internal/server/server.go`:** Introduced the pluggable `Codec` interface (`DecodeRequest`, `WriteResponse`), defaulting to `nativeCodec{}` when `Config.Codec` is nil so all Phase 0–6 callers and tests remain unchanged.
- **`internal/api/api.go` & `internal/broker/broker.go`:** Added `APIInitProducerId` (`22`) with `InitProducerIdRequest`/`InitProducerIdResponse` and an atomic monotonic producer ID stub (`nextProducerID`, no deduplication).
- **`internal/wire/kafka/`:**
  - `primitives.go`: Bounds-checked big-endian Kafka primitive reader/writer (ints, bool, string/nullable string, bytes/nullable bytes, array length validation before allocation).
  - `kafka.go`: `Codec`, `NewCodec()`, `SupportedAPIVersions()`, `SupportedVersion()`, `EncodeRequest`/`DecodeRequest`, `WriteResponse`/`DecodeResponse`, `WriteFrame`/`ReadFrame`, `acks=0` `Produce` response suppression, and `FileRange` streaming via `Seek` + `io.CopyN`.
  - `codec.go`: Hand-written codecs for all 14 non-flexible RecordBatch v2 APIs:
    - `Produce (0)` `v3`–`v3`
    - `Fetch (1)` `v4`–`v4`
    - `ListOffsets (2)` `v1`–`v1`
    - `Metadata (3)` `v1`–`v2`
    - `OffsetCommit (8)` `v2`–`v2`
    - `OffsetFetch (9)` `v1`–`v2`
    - `FindCoordinator (10)` `v0`–`v1`
    - `JoinGroup (11)` `v1`–`v1`
    - `Heartbeat (12)` `v0`–`v0`
    - `LeaveGroup (13)` `v0`–`v0`
    - `SyncGroup (14)` `v0`–`v0`
    - `ApiVersions (18)` `v0`–`v2`
    - `CreateTopics (19)` `v0`–`v0`
    - `InitProducerId (22)` `v0`–`v0`
  - `kafka_test.go`: Round-trip tests for all 14 APIs (18 version cases), `acks=0` suppression, disk-backed `FileRange` streaming, malformed input tests, and `FuzzDecodeKafkaRequest`.
- **`internal/config/config.go` & `cmd/brook/main.go`:** Added `KafkaAddr` (`yaml:"kafka.addr"`, default `""`) and `--kafka-addr` flag to run an optional Kafka listener alongside the native listener sharing the same `*broker.Broker` and `*metrics.Metrics`.
- **`test/phase7_kafka_test.go`:** Single-node full Kafka workflow E2E test and 3-node replicated cluster (`RF=3`, `acks=-1`, `NOT_LEADER_FOR_PARTITION` error `6`, leader fetch) E2E test.

## Verification Outputs

### Package Dependency Check (`go list`)

```text
[encoding/binary errors fmt github.com/brook/internal/api io math os]
```

### Codec Fuzz Test (`go test -fuzz=FuzzDecodeKafkaRequest -fuzztime=5s ./internal/wire/kafka`)

```text
fuzz: elapsed: 0s, gathering baseline coverage: 0/4 completed
fuzz: elapsed: 0s, gathering baseline coverage: 4/4 completed, now fuzzing with 8 workers
fuzz: elapsed: 3s, execs: 922030 (307308/sec), new interesting: 71 (total: 75)
fuzz: elapsed: 6s, execs: 1620705 (232863/sec), new interesting: 75 (total: 79)
fuzz: elapsed: 6s, execs: 1620705 (0/sec), new interesting: 75 (total: 79)
PASS
ok  	github.com/brook/internal/wire/kafka	6.558s
```

### Full Test Suite (`make test`)

```text
go test -race -count=1 ./...
?   	github.com/brook/cmd/brook	[no test files]
ok  	github.com/brook/cmd/brookbench	4.886s
?   	github.com/brook/cmd/brookctl	[no test files]
?   	github.com/brook/internal/api	[no test files]
ok  	github.com/brook/internal/batch	4.095s
ok  	github.com/brook/internal/broker	2.165s
ok  	github.com/brook/internal/config	2.916s
ok  	github.com/brook/internal/controller	6.112s
ok  	github.com/brook/internal/group	5.892s
ok  	github.com/brook/internal/log	10.189s
ok  	github.com/brook/internal/metrics	2.354s
ok  	github.com/brook/internal/raft	6.804s
ok  	github.com/brook/internal/replication	4.873s
ok  	github.com/brook/internal/server	4.650s
ok  	github.com/brook/internal/wire/kafka	4.004s
ok  	github.com/brook/internal/wire/native	3.747s
?   	github.com/brook/pkg/client	[no test files]
ok  	github.com/brook/test	14.138s
```

### Host External Kafka CLI Compatibility Matrix

| Tool | Installed | Status |
|---|---|---|
| `kcat` / `kafkacat` | No | Not tested on this host |
| `kafka-console-producer` / `kafka-console-consumer` / `kafka-topics` | No | Not tested on this host |
| `rpk` | No | Not tested on this host |
| `kafka-topics.sh` & `kafka-producer-perf-test.sh` (Apache Kafka `3.8.0` Docker image) | Yes (added in Phase 8) | **PASS** (auto-falls back from `ApiVersions v3` → `v0`; created 4p topic & sent 100k × 1 KB records) |
| Brook Kafka wire client (`test/phase7_kafka_test.go`) | Yes | **PASS** (1-node full workflow & 3-node replicated cluster) |

## Known Gaps & Next Steps

- External client testing (e.g., `kcat`, `confluent-kafka-python`, `kafka-clients`) should be run once those tools or Docker are available.
- Flexible/compact Kafka versions (KIP-482 tagged fields), idempotent producer deduplication, transactions, and TLS/SASL/ACLs remain out of scope for v1.
- Next: **Phase 8** — head-to-head benchmarks vs. Kafka KRaft & Redpanda, soak tests, and release packaging.
