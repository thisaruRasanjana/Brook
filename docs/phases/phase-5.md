# Phase 5: Raft and Controller

## What was built
- **Raft Consensus Engine & Deterministic Simulator (`internal/raft`)**
  - `Core` (`core.go`, `types.go`): 1-based log indexing, randomized election timeouts, leader no-op commit barrier, Raft §5.4.1 log up-to-date voting checks, fast `ConflictTerm`/`ConflictIndex` log backtracking, and single-node fallback.
  - `Storage` (`storage.go`): `MemStorage` for deterministic simulation and `FileStorage` with atomic `hard-state.json` persistence and CRC-32C-protected `raft-wal.bin` log with torn-tail truncation.
  - `Transport` (`transport.go`): `TCPTransport` on a dedicated `raft.addr` port with persistent per-peer connections, bounded queues, and binary `Message` framing.
  - `Node` (`node.go`): single-owner event loop driving `Core` from `Clock`, `Transport`, and `Storage` (persisting state before dispatching RPCs), delivering committed entries on `ApplyCh()`.
  - `sim_test.go` & `raft_test.go`: 250 deterministic fault-injection schedules (3-node and 5-node clusters with packet drops, delays/reordering, duplicates, symmetric/asymmetric partitions, and node crash/restarts) asserting election safety, log matching, and state machine safety, plus real 3-node TCP/disk failover tests.
- **Cluster-Internal RPCs (`internal/api`, `internal/wire/native`)**
  - Added `BrokerRegistration` (`62`), `BrokerHeartbeat` (`63`), `ErrNotController` (`41`), and `ErrFencedLeaderEpoch` (`74`).
- **KRaft-Style Metadata Controller (`internal/controller`)**
  - `MetadataImage` (`state.go`, `commands.go`): deterministic replicated state machine tracking registered/fenced brokers, topics, partition replica assignments, leaders, ISR, and `LeaderEpoch`.
  - `Controller` (`controller.go`): Raft apply loop, active-controller liveness monitor (fencing brokers on missed heartbeats and re-electing leaders from surviving ISR with unclean leader election disabled), and balanced round-robin topic creation.
- **Cluster Mode Integration (`internal/config`, `internal/broker`, `cmd/brook`, `pkg/client`)**
  - Added `raft.addr`, `cluster.peers`, `default.replication.factor`, and `broker.session.timeout.ms` (defaulting cleanly to single-node mode when `cluster.peers` is empty).
  - Wired `Broker` cluster loop (registration + heartbeats to active controller, transparent `CreateTopics` forwarding to controller leader, local replica creation, leader checks on `Produce`/`Fetch`/`ListOffsets`, and live `brook_raft_term`/`brook_raft_role` metrics).
- **3-Node Cluster E2E Suite (`test/phase5_e2e_test.go`) & ADR**
  - Verified topic creation (`RF=3`) forwarded through a follower broker, metadata convergence on all 3 nodes, non-leader `Produce` rejection (`ErrNotLeaderForPartition`), killing the controller leader electing a new leader & fencing the dead broker, and full 3-node cluster restart metadata recovery.
  - Recorded [ADR 005](../adr/005-raft-consensus.md).

## How to run
- `make test` → runs unit tests, 250 deterministic Raft simulation schedules, 3-node Raft failover tests, and 3-node cluster E2E tests under `-race`
- `go test -race -count=1 -v ./internal/raft ./internal/controller` → runs Raft simulator, TCP Raft tests, and controller state-machine tests
- `go test -race -count=1 -v -run TestPhase5 ./test` → runs the 3-node cluster failover and restart E2E suite

## Test results

```
$ make test
go test -race -count=1 ./...
?   	github.com/brook/cmd/brook	[no test files]
ok  	github.com/brook/cmd/brookbench	4.503s
?   	github.com/brook/cmd/brookctl	[no test files]
?   	github.com/brook/internal/api	[no test files]
ok  	github.com/brook/internal/batch	4.958s
ok  	github.com/brook/internal/broker	4.123s
ok  	github.com/brook/internal/config	2.522s
ok  	github.com/brook/internal/controller	2.046s
ok  	github.com/brook/internal/group	3.673s
ok  	github.com/brook/internal/log	12.515s
ok  	github.com/brook/internal/metrics	6.172s
ok  	github.com/brook/internal/raft	7.144s
?   	github.com/brook/internal/replication	[no test files]
ok  	github.com/brook/internal/server	4.769s
?   	github.com/brook/internal/wire/kafka	[no test files]
ok  	github.com/brook/internal/wire/native	4.232s
?   	github.com/brook/pkg/client	[no test files]
ok  	github.com/brook/test	9.713s
```

## Known gaps
- Follower partition data replication (follower fetchers, high watermark advancement, `acks=all`, ISR shrinking/rejoining, and `OffsetForLeaderEpoch` truncation) belongs to Phase 6; in Phase 5, replica directories are opened on all assigned brokers, and only the partition leader serves writes/reads.
- Raft WAL snapshots / log compaction are deferred as a stretch goal.

## Open questions
- Decide on `OffsetForLeaderEpoch` wire framing details for follower truncation in Phase 6 (`internal/api` + `internal/replication`).
