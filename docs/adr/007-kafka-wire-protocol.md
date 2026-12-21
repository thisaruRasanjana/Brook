# ADR 007: Hand-Written Non-Flexible Kafka Wire Protocol Codec

- **Status:** Accepted
- **Date:** 2026-12-20
- **Phase:** 7

## Context

Brook already stores and indexes Kafka **RecordBatch v2** frames natively in `internal/log` and speaks a minimal native RPC protocol (`internal/wire/native`) for Phases 2–6. To support Kafka-protocol clients without rewriting the broker, controller, group coordinator, or storage engine, Phase 7 adds a Kafka wire-protocol adapter in `internal/wire/kafka`.

## Decision

1. **Strict codec adapter (`server.Codec`):**
   - `internal/server.Server` accepts an optional `Codec` interface (`DecodeRequest`, `WriteResponse`) that defaults to `internal/wire/native`.
   - `internal/wire/kafka` only translates Kafka wire bytes ↔ `internal/api` structs and imports only the Go standard library plus `internal/api`.
   - `internal/log`, `internal/batch`, `internal/group`, `internal/raft`, and `internal/replication` remain unchanged.

2. **Hand-written non-flexible RecordBatch v2 codecs (zero new broker deps):**
   - Rather than adding a third-party Kafka protocol library, we hand-wrote bounds-checked big-endian codecs in `internal/wire/kafka` covering the 14 non-flexible APIs that natively carry RecordBatch v2 (no compact strings or tagged fields):
     - `Produce (0)` `v3`–`v3` (suppresses response frame when `acks=0`)
     - `Fetch (1)` `v4`–`v4` (streams `api.FileRange` directly via `Seek` + `io.CopyN`)
     - `ListOffsets (2)` `v1`–`v1`
     - `Metadata (3)` `v1`–`v2`
     - `OffsetCommit (8)` `v2`–`v2`
     - `OffsetFetch (9)` `v1`–`v2`
     - `FindCoordinator (10)` `v0`–`v1`
     - `JoinGroup (11)` `v1`–`v1`
     - `Heartbeat (12)` `v0`–`v0`
     - `LeaveGroup (13)` `v0`–`v0`
     - `SyncGroup (14)` `v0`–`v0`
     - `ApiVersions (18)` `v0`–`v2` (advertises only the exact 14 ranges above)
     - `CreateTopics (19)` `v0`–`v0`
     - `InitProducerId (22)` `v0`–`v0` (monotonic atomic ID stub, no deduplication)

3. **Zero re-encoding of RecordBatch v2:**
   - `Produce` passes raw concatenated batch bytes straight to `broker`.
   - `Fetch` pre-computes frame length including `FileRange.Length` and streams disk bytes directly via `io.CopyN`.

4. **Dual listener in `cmd/brook`:**
   - `internal/config.Config` keeps `listen.addr` (`:9092`) for the native protocol and adds optional `kafka.addr` (default `""`) / `--kafka-addr`.
   - When configured, `cmd/brook` starts a second `server.Server` configured with `kafka.NewCodec()` sharing the same `*broker.Broker` and `*metrics.Metrics`.

## Consequences

- **Positive:** Zero new broker runtime dependencies; strict isolation between transport wire codecs and broker/storage internals; existing Phase 0–6 native tests and `brookbench` continue working unchanged.
- **Negative:** Clients requiring newer flexible/compact Kafka API versions (with KIP-482 tagged fields) will negotiate down to the advertised non-flexible versions or require adding flexible codec support in a future phase.
- **Deferred:** Idempotent producer deduplication, transactions, flexible versions, and TLS/SASL/ACLs remain out of scope for v1.
