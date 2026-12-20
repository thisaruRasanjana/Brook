# ADR 005: Raft Consensus and KRaft-Style Metadata Controller

## Status
Accepted

## Context
Phase 5 introduces multi-node cluster metadata consensus across a static 3-node cluster. Section 9 and Section 17 leave open whether to write Raft from scratch or use an external library, and how to separate metadata consensus from partition replication.

## Decisions

### 1. From-Scratch Raft Behind `Transport`, `Storage`, and `Clock` Interfaces
- Implement Raft directly in `internal/raft` using Go's standard library only (zero external dependencies).
- Split the consensus state machine (`Core`, driven synchronously via `Tick()`, `Step(Message)`, `Propose(data)`) from the runtime shell (`Node`) and environment interfaces (`Transport`, `Storage`, `Clock`).
- Run the exact same `Core` logic inside a deterministic fault-injecting simulator (`sim_test.go`) with virtual time, message drops/delays/duplicates, partitions, and node crash/restarts.

### 2. Persistence Format (`FileStorage`)
- Persist `HardState` (`CurrentTerm`, `VotedFor`) atomically via temp file + `Sync` + `Rename` (`hard-state.json`).
- Persist log entries in a sequential CRC-32C-protected binary WAL (`raft-wal.bin`) that truncates any torn/corrupt tail on startup and supports exact index truncation on leader conflict resolution.

### 3. Single KRaft-Style Metadata Group
- Run one Raft group across the cluster for metadata (`internal/controller`), rather than one Raft group per partition.
- Partition data replication remains leader/follower + ISR (implemented in Phase 6).
- Unclean leader election is disabled: if all ISR replicas for a partition are fenced, `Leader` transitions to `-1` until an ISR replica re-registers.
- Controller heartbeats update local `lastSeen` timestamps on the active controller without appending Raft WAL entries on every tick; Raft logs are written only on registration, fencing, topic creation, and partition ISR/leader changes.

## Consequences
- `internal/raft` is independently verifiable via deterministic simulation across hundreds of fault schedules before touching real TCP sockets.
- Cluster metadata stays consistent across all nodes and restarts without external coordination services (no ZooKeeper).
- Static cluster membership (`cluster.peers`) keeps Phase 5 focused; dynamic membership and Raft log snapshots remain stretch goals.
