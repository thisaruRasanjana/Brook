# ADR 002: RecordBatch v2 Layout and Log Engine Defaults

## Status
Accepted

## Context
Phase 1 implements the binary record batch format (`internal/batch`) and the partition commit log engine (`internal/log`). Several format and configuration defaults were left open in the architecture spec (Sections 5, 6, and 17):
- Segment size and sparse index interval
- Index offset/position width
- Default durability (`SyncMode`)

## Decisions

### 1. Kafka RecordBatch v2 On-Disk Layout
- Adopt Kafka's 61-byte RecordBatch v2 header and zigzag-varint record encoding verbatim.
- Compute Castagnoli CRC-32C over bytes `21..end` (`Attributes` through end of payload), leaving `BaseOffset` (`0..7`) and `PartitionLeaderEpoch` (`12..15`) outside the CRC so the broker can stamp them on append without re-hashing.
- Keep `batch.Validate` record-agnostic so client-compressed batches (`Attributes & 0x07 != 0`) pass validation and header inspection without decompression.

### 2. Sparse Offset Index (`uint32` relative offset + `uint32` position)
- Store 8-byte big-endian entries `(relativeOffset uint32, position uint32)` roughly every `4 KiB` (`IndexIntervalBytes = 4096`).
- Keep the active segment's index entries in memory for fast lookups and read sealed segment indexes via `pread` (`ReadAt`) to keep idle memory flat.
- Enforce `SegmentBytes <= math.MaxUint32` (4 GiB max) in `Config.Validate()`.

### 3. Log Defaults
- `SegmentBytes`: `64 MiB` (`64 * 1024 * 1024`)
- `SegmentMs`: `7 days` (`7 * 24 * time.Hour`)
- `IndexIntervalBytes`: `4 KiB` (`4096`)
- `MaxBatchBytes`: `1 MiB` (`1024 * 1024`)
- `RetentionMs`: `7 days`, `RetentionBytes`: `-1` (unlimited)
- `SyncMode`: `"os"` (`SyncOS`) by default, with `"interval"` and `"always"` configurable.

## Consequences
- Phase 7's Kafka wire codec can pass `RecordBatch` frames straight between socket and disk without re-encoding.
- Single segments are capped at 4 GiB due to `uint32` positions in `.index` (far above the 64 MiB default).
- Single-node deployments requiring strict crash durability before replication (Phase 6) should set `SyncMode` to `"interval"` or `"always"`.
