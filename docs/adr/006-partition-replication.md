# ADR 006: Partition Replication, High Watermark, and Epoch Truncation

## Status
Accepted

## Context
Phase 6 adds data-plane replication across Brook's static 3-node cluster so that acknowledged writes (`acks=all` with `ISR >= min.insync.replicas`) survive any single-node failure without data loss or divergence.

## Decisions

### 1. Pull-Based Follower Fetchers & `ReplicaID`
- Followers pull batches from the partition leader using the existing `Fetch` RPC with `ReplicaID >= 0` (regular consumers send `ReplicaID = -1`).
- Leaders allow replica fetches up to `LEO` and track each follower's `fetchOffset` (its `LEO`) and `lastCaughtUpAt`.
- Leaders cap consumer fetches at the partition `HighWatermark` (`HW`), trimming any `FileRange` that crosses `HW` via header-only scanning.

### 2. High Watermark & ISR Management
- `HW` is computed as `min(leaderLEO, min_{f in ISR} f.leo)` and advances monotonically.
- When a follower lags behind `leaderLEO` or stops fetching beyond `replica.lag.time.max.ms`, the leader proposes `AlterPartition` to the active controller to shrink the ISR.
- When an out-of-sync follower catches up (`fetchOffset >= hw && fetchOffset >= leaderLEO`), the leader proposes `AlterPartition` to rejoin it to the ISR.

### 3. Leader Epochs & Divergence Truncation
- Every append records/stamps `PartitionLeaderEpoch` in both `RecordBatch v2` headers and `leader-epoch-checkpoint` via `internal/log.RecordLeaderEpoch`.
- On any leader/epoch transition, followers call `OffsetForLeaderEpoch` (`APIKey = 23`) against the new leader and truncate any divergent suffix (`log.Truncate`) before resuming fetch.

### 4. `acks=all` (`-1`) Produce Purgatory
- Leaders reject `acks=all` before appending with `ErrNotEnoughReplicas` when `len(ISR) < min.insync.replicas`.
- After local append, leaders park `acks=all` requests in a dedicated `hwPurgatory` keyed by `(topic, partition)` until `HW >= targetLEO` or `TimeoutMs` expires (`ErrRequestTimedOut`).

## Consequences
- `internal/replication` remains decoupled from `internal/server` and `internal/wire/*` via `PeerCaller`.
- Single-node mode (`controller == nil`) stays unchanged with `HW == LEO`.
- Committed data is guaranteed consistent across all ISR replicas, setting up Phase 7 (Kafka wire protocol) on a fully replicated cluster.
