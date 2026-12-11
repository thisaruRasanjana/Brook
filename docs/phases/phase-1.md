# Phase 1: Log Engine and Batch Codec

## What was built
- **RecordBatch v2 Codec (`internal/batch`)**
  - Exact 61-byte Kafka RecordBatch v2 header encode, decode, header inspection (`ParseHeader`), and Castagnoli CRC-32C verification (`Validate`, `ComputeCRC`).
  - Zero-rehash in-place `Stamp(raw, baseOffset, leaderEpoch)` covering `BaseOffset` and `PartitionLeaderEpoch` outside the CRC region (`bytes[21:]`).
  - Zigzag-varint record framing preserving `nil` vs empty `[]byte{}` keys, values, and headers.
  - Compressed-batch pass-through validation (`Validate` and `ParseHeader` succeed without decompression; `Decode` returns `ErrUnsupportedCompression`).
  - Round-trip, CRC bit-flip, truncation, and `FuzzDecode` tests.

- **Segmented Commit Log Engine (`internal/log`)**
  - Standalone partition log in `internal/log` (`options.go`, `index.go`, `checkpoint.go`, `segment.go`, `recovery.go`, `log.go`) with zero network, broker, or cluster imports.
  - Segment layout: 20-digit zero-padded `.log` and sparse `.index` files (`relativeOffset uint32`, `position uint32` every 4 KiB by default). Active segment keeps its index in memory; sealed segments use `ReadAt` (`pread`) binary search.
  - Atomic checkpoints (`recovery-point-checkpoint`, `log-start-offset-checkpoint`, `leader-epoch-checkpoint`).
  - `Open`, `Append`, `AppendWithEpoch`, `Read`, `Truncate`, `Roll`, `DeleteOldSegments` (size & time retention, preserving the active segment), `Sync`, `RecordLeaderEpoch`, and `Close`.
  - Durability modes: `SyncOS` (default), `SyncInterval` (background ticker with clean shutdown on `Close`), and `SyncAlways`.
  - Crash recovery: scans from recovery point (or missing/corrupt indexes), validates lengths, magic bytes, monotonic offsets, and CRC-32C, truncates torn/corrupt tails, and rebuilds missing or corrupt `.index` files.

- **ADR**
  - `docs/adr/002-record-batch-and-log-defaults.md` documenting RecordBatch v2 layout, sparse `uint32` index limits, and default log settings.

## How to run
- `make test` → runs `go test -race -count=1 ./...`
- `make lint` → runs `go vet ./...` and `gofmt` verification
- `go test -fuzz=FuzzDecode -fuzztime=5s ./internal/batch` → fuzzes RecordBatch v2 decoding
- `go test -run=^$ -bench=BenchmarkLog -benchmem -benchtime=3x ./internal/log` → runs the 1M-record append and read benchmarks

## Test results

```
$ make test
go test -race -count=1 ./...
?   	github.com/brook/cmd/brook	[no test files]
?   	github.com/brook/cmd/brookbench	[no test files]
?   	github.com/brook/cmd/brookctl	[no test files]
?   	github.com/brook/internal/api	[no test files]
ok  	github.com/brook/internal/batch	1.562s
?   	github.com/brook/internal/broker	[no test files]
ok  	github.com/brook/internal/config	1.985s
?   	github.com/brook/internal/controller	[no test files]
?   	github.com/brook/internal/group	[no test files]
ok  	github.com/brook/internal/log	8.598s
?   	github.com/brook/internal/metrics	[no test files]
?   	github.com/brook/internal/raft	[no test files]
?   	github.com/brook/internal/replication	[no test files]
?   	github.com/brook/internal/server	[no test files]
?   	github.com/brook/internal/wire/kafka	[no test files]
?   	github.com/brook/internal/wire/native	[no test files]
?   	github.com/brook/pkg/client	[no test files]
```

Fuzzing (`internal/batch`):
```
$ go test -fuzz=FuzzDecode -fuzztime=5s ./internal/batch
fuzz: elapsed: 5s, execs: 1782458 (350148/sec), new interesting: 8 (total: 11)
PASS
ok  	github.com/brook/internal/batch	5.722s
```

1M-record benchmarks (Apple M2, `darwin/arm64`, 1,000 batches × 1,000 records, 64 B values):
```
$ go test -run=^$ -bench=BenchmarkLog -benchmem -benchtime=3x ./internal/log
BenchmarkLogAppend1M-8   	       3	 148300194 ns/op	 538.25 MB/s	   5698960 records/s	  249274 B/op	    1297 allocs/op
BenchmarkLogRead1M-8     	       3	  14338403 ns/op	5567.08 MB/s	 104944183 records/s	81981597 B/op	    1399 allocs/op
```

## Known gaps
- `.timeindex` files are deferred (time-based retention currently tracks per-segment `maxTimestamp` in memory / file modtime). Timestamp-based `ListOffsets` lookup in Phase 2/7 can scan or add `.timeindex` when needed.
- `ReadResult` returns decoded raw batch slices plus `Segment` path, `StartPos`, and `TotalBytes`; direct file-to-socket `sendfile` integration belongs to Phase 2 (`internal/server` / `internal/broker`).
- Storage config keys (`segment.bytes`, `retention.ms`, `sync.mode`, etc.) are defined in `internal/log.Config` and will be wired into `internal/config.Config` when the broker daemon starts in Phase 2.

## Open questions
- Whether to introduce `.timeindex` in Phase 2 for `ListOffsets` by timestamp or keep timestamp scans simple until profiling shows a need.
