# Brook

A lightweight, Kafka-style distributed commit log written in Go.

Brook is built from the ground up with a focus on clean internal boundaries, low memory overhead, and Kafka-compatible storage semantics (`RecordBatch v2` on disk from day one), progressing phase by phase from a standalone log engine to a clustered broker with Kafka wire-protocol compatibility.

> **Current Status:** **All phases complete (Phases 0–9)** — standalone log engine, native & Kafka wire protocols, consumer groups, observability, Raft controller, replication (`acks=all`), soak/leak tests, Docker release packaging, apples-to-apples Kafka 3.8 benchmarks, and an end-to-end Docker Compose AI embedding pipeline demo.

---

## Design Principles

- **Network-agnostic log engine:** `internal/log` handles segments, sparse indexing, recovery, and retention with zero knowledge of networking, brokers, or clustering.
- **Protocol-agnostic API layer:** Internal request handlers operate on native structs; wire codecs translate bytes at the transport edge.
- **Kafka-shaped internals:** Uses Kafka's 61-byte `RecordBatch v2` layout on disk from the start so future Kafka wire compatibility is a codec adapter rather than a storage rewrite.
- **Lean memory:** Relies on the OS page cache rather than an in-process record cache; active segment indexes stay in memory while sealed segment indexes use `ReadAt` (`pread`).
- **Correctness before speed:** Every phase pairs implementation with property tests, crash-recovery tests, race detection (`-race`), and fuzzing before optimization.
- **Standard library first:** Minimal dependencies, each documented in an Architecture Decision Record (`docs/adr/`).

---

## Architecture

```
 Clients: brookctl, Go client, later Kafka clients
        │ TCP
┌───────▼──────────────────────────────────────┐
│ Transport: listener, connections, framing     │
│   wire/native            wire/kafka           │
├───────────────────────────────────────────────┤
│ API layer: protocol-agnostic request handlers │
├───────────────┬───────────────┬───────────────┤
│ Partition mgr │ Group         │ Controller    │
│ produce/fetch │ coordinator   │ (Raft group,  │
│ purgatory     │               │  metadata)    │
├───────────────┴───────┬───────┴───────────────┤
│ Replication: fetchers, ISR, HW, leader epochs │
├───────────────────────┴───────────────────────┤
│ Log engine: segments, index, recovery         │
├───────────────────────────────────────────────┤
│ Disk and OS page cache                        │
└───────────────────────────────────────────────┘
```

### Repository Layout

```
brook/
  cmd/
    brook/             Broker daemon entrypoint
    brookctl/          CLI client (create-topic, list-topics, produce, consume)
    brookbench/        Load generator (produce, consume, mixed workloads)
  internal/
    batch/             Kafka RecordBatch v2 encode, decode, CRC-32C, stamping
    log/               Segmented commit log, sparse .index, checkpoints, recovery, retention
    config/            YAML configuration loader and defaults
    api/               Protocol-agnostic request/response structs and error codes
    wire/native/       Native wire protocol codec and FileRange streaming
    wire/kafka/        Hand-written Kafka wire protocol codec (14 RecordBatch v2 APIs)
    server/            TCP transport listener and ordered request dispatch
    broker/            Partition manager, produce/fetch, purgatory
    group/             Consumer group coordinator, __consumer_offsets, assignors
    raft/              Raft consensus core, WAL/hard-state storage, TCP transport, simulator
    controller/        KRaft-style metadata state machine, broker fencing, leader election
    replication/       Follower fetchers, ISR tracking, high watermark, epoch truncation
    metrics/           Prometheus /metrics, /healthz, and opt-in pprof admin server
  pkg/client/          Public Go client library (Client, Producer, Consumer, GroupConsumer)
  docs/
    adr/               Architecture Decision Records
    grafana/           Grafana dashboard JSON
    phases/            Per-phase implementation & verification reports
  test/                End-to-end integration and chaos tests
  bench/               Single-node benchmark scripts, Docker comparison config, results
  demo/ai-pipeline/    Docker Compose AI embedding pipeline demo (ingest, workers, vector search)
```

---

## Roadmap

| Phase | Scope | Status | Report |
|---|---|---|---|
| **Phase 0** | Repo layout, Go module, YAML config, `slog`, `Makefile`, CI | Complete | [phase-0.md](docs/phases/phase-0.md) |
| **Phase 1** | `RecordBatch v2` codec (`internal/batch`) & segmented log engine (`internal/log`) | Complete | [phase-1.md](docs/phases/phase-1.md) |
| **Phase 2** | Native wire protocol, single-node TCP broker, `brookctl`, Go client | Complete | [phase-2.md](docs/phases/phase-2.md) |
| **Phase 3** | Consumer groups, `__consumer_offsets`, rebalancing, offset commits | Complete | [phase-3.md](docs/phases/phase-3.md) |
| **Phase 4** | Prometheus metrics, `pprof`, Grafana dashboard, `brookbench` | Complete | [phase-4.md](docs/phases/phase-4.md) |
| **Phase 5** | Raft consensus with deterministic simulator & cluster controller | Complete | [phase-5.md](docs/phases/phase-5.md) |
| **Phase 6** | Partition replication, ISR tracking, high watermark, `acks=all` | Complete | [phase-6.md](docs/phases/phase-6.md) |
| **Phase 7** | Kafka wire-protocol compatibility & client matrix tests | Complete | [phase-7.md](docs/phases/phase-7.md) |
| **Phase 8** | Head-to-head benchmarks vs. Kafka KRaft & Redpanda, soak tests, release | Complete | [phase-8.md](docs/phases/phase-8.md) |
| **Phase 9** | End-to-end AI embedding pipeline demo (Docker Compose) | Complete | [phase-9.md](docs/phases/phase-9.md) |

---

## Getting Started

### Prerequisites

- Go `1.26+` (matches `go.mod`)
- `make`

### Build & Run

```bash
# Build brook, brookctl, and brookbench into bin/
make build

# Print version
./bin/brook --version

# Run with default configuration (emits structured JSON logs)
./bin/brook

# Build static release binaries into bin/
make release

# Build minimal non-root Docker image (requires running Docker daemon)
make docker-build

# Run with optional Kafka wire listener alongside native listener
./bin/brook --kafka-addr :9095
```

### Test, Lint & Benchmarks

```bash
# Run go vet and verify gofmt formatting
make lint

# Run all unit, concurrency, property, and crash-recovery tests with -race
make test

# Fuzz the RecordBatch v2 decoder
go test -fuzz=FuzzDecode -fuzztime=5s ./internal/batch

# Run 1M-record storage engine append & sequential read benchmarks
go test -run=^$ -bench=BenchmarkLog -benchmem -benchtime=3x ./internal/log
```

---

## Storage Engine Highlights (Phase 1)

- **Format:** 61-byte Kafka `RecordBatch v2` headers with Castagnoli CRC-32C (`hash/crc32`) covering `Attributes` through payload end, allowing `BaseOffset` and `PartitionLeaderEpoch` to be stamped in-place without rehashing.
- **Segments & Sparse Indexing:** 20-digit zero-padded `.log` files (`64 MiB` default) paired with 8-byte `(relativeOffset, position)` `.index` files (`4 KiB` index interval).
- **Checkpoints & Recovery:** Atomic temp-file + `fsync` + rename updates for `recovery-point-checkpoint`, `log-start-offset-checkpoint`, and `leader-epoch-checkpoint`. Startup recovery validates batch headers/CRCs, truncates torn or corrupt tails, and rebuilds missing or corrupt indexes.
- **Durability Modes:** `os` (default), `interval` (periodic background `fsync`), and `always` (`fsync` per append).

### Microbenchmark Snapshot (Storage Engine Only)

Measured directly on Apple M2 (`darwin/arm64`) with `SyncOS`, 1,000 batches × 1,000 records (64 B values):

| Benchmark | Throughput | Rate |
|---|---|---|
| `BenchmarkLogAppend1M-8` | `538.25 MB/s` | `5,698,960 records/s` |
| `BenchmarkLogRead1M-8` | `5,567.08 MB/s` | `104,944,183 records/s` |

---

## Documentation

- **Architecture Decision Records:**
  - [ADR 001: YAML Parser](docs/adr/001-yaml-parser.md)
  - [ADR 002: RecordBatch v2 Layout and Log Engine Defaults](docs/adr/002-record-batch-and-log-defaults.md)
  - [ADR 003: Native Wire Protocol and File-Range Streaming](docs/adr/003-native-wire-protocol.md)
  - [ADR 004: Prometheus Client Library (`client_golang`)](docs/adr/004-prometheus-metrics.md)
  - [ADR 005: Raft Consensus and KRaft-Style Metadata Controller](docs/adr/005-raft-consensus.md)
  - [ADR 006: Partition Replication, High Watermark, and Epoch Truncation](docs/adr/006-partition-replication.md)
  - [ADR 007: Hand-Written Non-Flexible Kafka Wire Protocol Codec](docs/adr/007-kafka-wire-protocol.md)
- **Phase Reports:**
  - [Phase 0: Foundations](docs/phases/phase-0.md)
  - [Phase 1: Log Engine and Batch Codec](docs/phases/phase-1.md)
  - [Phase 2: Native Protocol and Single-Node Broker](docs/phases/phase-2.md)
  - [Phase 3: Consumer Groups and Committed Offsets](docs/phases/phase-3.md)
  - [Phase 4: Observability and First Benchmarks](docs/phases/phase-4.md)
  - [Phase 5: Raft and Controller](docs/phases/phase-5.md)
  - [Phase 6: Partition Replication](docs/phases/phase-6.md)
  - [Phase 7: Kafka Wire Protocol Compatibility](docs/phases/phase-7.md)
  - [Phase 8: Soak Tests, Benchmarks, and Release Packaging](docs/phases/phase-8.md)
  - [Phase 9: End-to-End AI Embedding Pipeline Demo](docs/phases/phase-9.md)
