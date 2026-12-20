# Phase 6: Partition Replication

## What was built
- **Replication RPCs & Errors (`internal/api`, `internal/wire/native`, `pkg/client`)**
  - Added `ReplicaID` to `FetchRequest` (`-1` for consumers, `>= 0` for replica followers).
  - Added `OffsetForLeaderEpoch` (`23`), `AlterPartition` (`56`), `ErrNotEnoughReplicas` (`19`), and `ErrNotEnoughReplicasAfterAppend` (`20`), with round-trip codec tests.
- **Epoch Lookup & Controller ISR Updates (`internal/log`, `internal/controller`)**
  - Added `Log.EndOffsetForEpoch(epoch)` backed by `leader-epoch-checkpoint` (zero new imports in `internal/log`).
  - Exposed `Controller.AlterPartition(ctx, req)` over the existing Raft-replicated `CmdAlterPartition` command with `LeaderEpoch` fencing.
- **Replication Engine (`internal/replication`)**
  - `ReplicaTracker` (`replica.go`): tracks follower `LEO`s, computes `HW = min(ISR LEOs)`, detects lagging followers for ISR shrink (`replica.lag.time.max.ms`), and flags caught-up out-of-sync followers to rejoin ISR.
  - `FetcherManager` (`fetcher.go`): pull-based follower fetch workers calling `OffsetForLeaderEpoch` + `log.Truncate` on leader/epoch transitions, then appending batches via `AppendWithEpoch` and `RecordLeaderEpoch`.
  - Unit tests (`replication_test.go`) covering `HW` advancement, ISR shrink/rejoin, and divergent tail truncation.
- **Broker, Config & `acks=all` Purgatory (`internal/config`, `internal/broker`, `cmd/brook`)**
  - Added `min.insync.replicas` (default `1`) and `replica.lag.time.max.ms` (default `1500`).
  - Wired `hwPurgatory` for `acks=all` (`-1`) produce requests with `min.insync.replicas` pre-append validation (`ErrNotEnoughReplicas`) and `TimeoutMs` expiry (`ErrRequestTimedOut`).
  - Capped consumer `Fetch` reads at `HW` (header-only `FileRange` trimming when crossing `HW`) while replica fetches read up to `LEO`.
  - Single-node mode (`controller == nil`) remains unchanged.
- **Chaos Tests & ADR**
  - `test/phase6_chaos_test.go`: 3-node replicated cluster (`RF=3`, `min.insync.replicas=2`) verifying all 4 Section 9 invariants through healthy `acks=all` writes, follower kill/ISR shrink/rejoin, leader kill failover, and rolling 3-node restart.
  - Recorded [ADR 006](../adr/006-partition-replication.md).

## How to run
- `make test` → runs full suite including replication unit tests and Phase 6 chaos tests under `-race`
- `go test -race -count=1 -v ./internal/replication` → runs replication unit tests
- `go test -race -count=1 -v -run TestPhase6 ./test` → runs the 3-node replication chaos & invariant suite

## Test results

```
$ make test
go test -race -count=1 ./...
?   	github.com/brook/cmd/brook	[no test files]
ok  	github.com/brook/cmd/brookbench	5.434s
?   	github.com/brook/cmd/brookctl	[no test files]
?   	github.com/brook/internal/api	[no test files]
ok  	github.com/brook/internal/batch	3.826s
ok  	github.com/brook/internal/broker	4.686s
ok  	github.com/brook/internal/config	4.684s
ok  	github.com/brook/internal/controller	3.512s
ok  	github.com/brook/internal/group	2.904s
ok  	github.com/brook/internal/log	15.181s
ok  	github.com/brook/internal/metrics	2.731s
ok  	github.com/brook/internal/raft	5.594s
ok  	github.com/brook/internal/replication	3.718s
ok  	github.com/brook/internal/server	3.454s
?   	github.com/brook/internal/wire/kafka	[no test files]
ok  	github.com/brook/internal/wire/native	3.777s
?   	github.com/brook/pkg/client	[no test files]
ok  	github.com/brook/test	16.020s
```

## Known gaps
- `HW` is held in memory by the active partition leader and re-derived after leader election once followers fetch or shrink out of ISR (Kafka also persists `replication-offset-checkpoint` to disk as an optimization).
- Network-partition fault injection via a packet-dropping proxy between brokers is not yet added in `test/phase6_chaos_test.go` (current chaos test covers follower kill/shrink/rejoin, leader kill failover, and rolling 3-node restart).

## Open questions
- For Phase 7 (`internal/wire/kafka`), decide whether to hand-write all core codecs or use `franz-go`'s `kmsg` for secondary APIs (per Section 10 & 17).
