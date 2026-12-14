# Phase 2: Native Protocol and Single-Node Broker

## What was built
- **Protocol-Agnostic API Layer (`internal/api`)**
  - `APIKey`, Kafka-mirrored `ErrorCode` enum, `RequestHeader`, `Handler` interface, and typed request/response structs for `ApiVersions`, `CreateTopics`, `Metadata`, `Produce`, `Fetch` (with `FileRange` support), and `ListOffsets`.
- **Native Wire Codec (`internal/wire/native`)**
  - Big-endian length-prefixed framing (`ReadFrame`, `WriteFrame`), bounds-checked decoders (preventing negative or oversized allocations), `EncodeRequest`, `DecodeRequest`, `WriteResponse` (streaming `FileRange` via `Seek` + `io.CopyN`), and `DecodeResponse`.
  - Round-trip tests across all 6 APIs (both memory-backed and disk `FileRange` fetches) and `FuzzDecodeRequest`.
- **TCP Server (`internal/server`)**
  - TCP listener with `MaxConnections` semaphore, `MaxFrameSize`, `IdleTimeout`/`ReadTimeout`/`WriteTimeout`, per-connection ordered request/response handling, clean handling of malformed frames, and graceful `Shutdown(ctx)`.
- **Broker Core & Purgatory (`internal/broker`)**
  - Atomic `topics.json` manifest persistence alongside `<topic>-<partition>` log directories.
  - Keyed `purgatory` (`(topic, partition)` watchers) with missed-wakeup re-check and `ctx`/shutdown cancellation for long-poll `Fetch` (`MinBytes` / `MaxWaitMs`).
  - Handlers for `ApiVersions`, `CreateTopics`, `Metadata`, `Produce` (`acks=0/1`), `Fetch`, and `ListOffsets` (`OffsetEarliest`, `OffsetLatest`).
- **Config, Daemon, Client & CLI (`internal/config`, `cmd/brook`, `pkg/client`, `cmd/brookctl`)**
  - Extended `config.Config` with storage/transport settings (`max.frame.size`, `default.partitions`, `segment.bytes`, `retention.*`, `sync.mode`, etc.).
  - Updated `cmd/brook` to run `broker.Broker` + `server.Server` with `SIGINT`/`SIGTERM` graceful shutdown.
  - Implemented `pkg/client` (`Client`, `Producer`, `Consumer`) and `cmd/brookctl` (`create-topic`, `list-topics`, `produce`, `consume`, `version`).
- **E2E Suite & ADR**
  - `test/phase2_e2e_test.go` and `docs/adr/003-native-wire-protocol.md`.

## How to run
- `make build` → builds `bin/brook`, `bin/brookctl`, `bin/brookbench`
- `./bin/brook` → starts single-node broker on `:9092` (or `--config path/to/config.yaml`)
- `./bin/brookctl create-topic --topic events --partitions 3`
- `./bin/brookctl list-topics`
- `./bin/brookctl produce --topic events --partition 0 --message "hello"`
- `./bin/brookctl consume --topic events --partition 0 --offset 0`
- `make test` → runs unit, server, broker, and E2E tests under `-race`
- `go test -fuzz=FuzzDecodeRequest -fuzztime=5s ./internal/wire/native` → fuzzes request decoding

## Test results

```
$ make test
go test -race -count=1 ./...
?   	github.com/brook/cmd/brook	[no test files]
?   	github.com/brook/cmd/brookbench	[no test files]
?   	github.com/brook/cmd/brookctl	[no test files]
?   	github.com/brook/internal/api	[no test files]
ok  	github.com/brook/internal/batch	2.216s
ok  	github.com/brook/internal/broker	1.766s
ok  	github.com/brook/internal/config	2.768s
?   	github.com/brook/internal/controller	[no test files]
?   	github.com/brook/internal/group	[no test files]
ok  	github.com/brook/internal/log	9.684s
?   	github.com/brook/internal/metrics	[no test files]
?   	github.com/brook/internal/raft	[no test files]
?   	github.com/brook/internal/replication	[no test files]
ok  	github.com/brook/internal/server	3.724s
?   	github.com/brook/internal/wire/kafka	[no test files]
ok  	github.com/brook/internal/wire/native	4.505s
?   	github.com/brook/pkg/client	[no test files]
ok  	github.com/brook/test	5.501s
```

Fuzzing (`internal/wire/native`):
```
$ go test -fuzz=FuzzDecodeRequest -fuzztime=5s ./internal/wire/native
fuzz: elapsed: 5s, execs: 1739921 (331860/sec), new interesting: 53 (total: 56)
PASS
ok  	github.com/brook/internal/wire/native	5.773s
```

## Known gaps
- `ListOffsets` supports `OffsetEarliest` (`-2`) and `OffsetLatest` (`-1`); timestamp-based lookups return `ErrInvalidRequest` until `.timeindex` or timestamp scans are added.
- `sendfile` zero-copy behavior is provided via `Seek` + `io.CopyN` to `net.Conn` on Linux and falls back to buffered copy on macOS (`darwin/arm64` test host); Linux `sendfile` path should be verified in container/Linux testing during Phase 4/8.
- Consumer groups (`internal/group`), metrics (`internal/metrics`), and `brookbench` belong to Phases 3–4.

## Open questions
- Decide whether `server.Server` should accept a generic `Codec` interface when `internal/wire/kafka` is introduced in Phase 7 or run native and Kafka listeners on separate/sniffed ports.
