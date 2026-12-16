# Phase 3: Consumer Groups and Committed Offsets

## What was built
- **Group & Offset RPCs (`internal/api`, `internal/wire/native`)**
  - Added Kafka-aligned API keys (`OffsetCommit=8`, `OffsetFetch=9`, `FindCoordinator=10`, `JoinGroup=11`, `Heartbeat=12`, `LeaveGroup=13`, `SyncGroup=14`) and coordinator error codes (`COORDINATOR_NOT_AVAILABLE`, `NOT_COORDINATOR`, `ILLEGAL_GENERATION`, `INCONSISTENT_GROUP_PROTOCOL`, `INVALID_GROUP_ID`, `UNKNOWN_MEMBER_ID`, `INVALID_SESSION_TIMEOUT`, `REBALANCE_IN_PROGRESS`).
  - Implemented native wire codecs, round-trip tests across all 13 APIs, and `ApiVersions` advertisement.
- **Group Coordinator & Assignors (`internal/group`)**
  - `Coordinator` state machine (`Empty`, `PreparingRebalance`, `CompletingRebalance`, `Stable`, `Dead`) with epoch-guarded session and rebalance timers, protocol compatibility checks, leader election, and clean `Close()`.
  - `RangeAssignor` (`"range"`) and `RoundRobinAssignor` (`"roundrobin"`) plus deterministic `Subscription` and `Assignment` codecs.
  - Durable `__consumer_offsets` offset store (`hash/fnv` group-to-partition mapping, `RecordBatch v2` persistence, and full startup replay into an in-memory latest-per-key map).
- **Broker & Config Integration (`internal/config`, `internal/broker`, `cmd/brook`)**
  - Added `offsets.topic.partitions` (default `4`), `group.min.session.timeout.ms` (default `100`), and `group.max.session.timeout.ms` (default `300000`).
  - Broker automatically initializes and replays `__consumer_offsets` on `Open`, routes all 7 group RPCs, and shuts down the coordinator cleanly on `Close`.
- **Go Group Consumer (`pkg/client`)**
  - Implemented `GroupConsumer` (`Join`, `Poll`, `Commit`, `Assignment`, `Kill`, `Close`) with separate coordinator/data TCP connections, background heartbeating, automatic rebalance detection, and safe connection teardown on mid-RPC cancellation/timeout.
- **E2E Verification (`test/phase3_e2e_test.go`)**
  - Verified 3 consumers splitting 6 partitions (`2+2+2`), abrupt consumer kill triggering rebalance to `3+3`, offset durability across broker restart via `__consumer_offsets` replay, and restarted consumer resuming strictly from committed offsets.

## How to run
- `make test` → runs unit, coordinator, server, broker, and E2E tests under `-race`
- `go test -race -count=1 -v ./internal/group ./test` → runs group coordinator and E2E rebalance/restart tests
- `go test -fuzz=FuzzDecodeRequest -fuzztime=5s ./internal/wire/native` → fuzzes all 13 native request decoders

## Test results

```
$ make test
go test -race -count=1 ./...
?   	github.com/brook/cmd/brook	[no test files]
?   	github.com/brook/cmd/brookbench	[no test files]
?   	github.com/brook/cmd/brookctl	[no test files]
?   	github.com/brook/internal/api	[no test files]
ok  	github.com/brook/internal/batch	2.659s
ok  	github.com/brook/internal/broker	1.873s
ok  	github.com/brook/internal/config	1.787s
?   	github.com/brook/internal/controller	[no test files]
ok  	github.com/brook/internal/group	2.569s
ok  	github.com/brook/internal/log	10.856s
?   	github.com/brook/internal/metrics	[no test files]
?   	github.com/brook/internal/raft	[no test files]
?   	github.com/brook/internal/replication	[no test files]
ok  	github.com/brook/internal/server	3.290s
?   	github.com/brook/internal/wire/kafka	[no test files]
ok  	github.com/brook/internal/wire/native	3.617s
?   	github.com/brook/pkg/client	[no test files]
ok  	github.com/brook/test	4.443s
```

Fuzzing (`internal/wire/native`):
```
$ go test -fuzz=FuzzDecodeRequest -fuzztime=5s ./internal/wire/native
fuzz: elapsed: 5s, execs: 1731603 (341651/sec), new interesting: 40 (total: 96)
PASS
ok  	github.com/brook/internal/wire/native	5.643s
```

## Known gaps
- `__consumer_offsets` uses time/size retention rather than log compaction (log compaction is a non-goal for v1).
- Single-node broker always acts as coordinator for all `__consumer_offsets` partitions; multi-node coordinator routing (`NOT_COORDINATOR`) will wire into controller metadata in Phases 5–6.
- `brookctl` group inspection subcommands (e.g., describe-groups) are not yet added.

## Open questions
- Default `offsets.topic.partitions` (`4` currently) vs `50` when moving to 3-node clusters in Phases 5–6.
