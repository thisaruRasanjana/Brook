# ADR 003: Native Wire Protocol and File-Range Streaming

## Status
Accepted

## Context
Phase 2 introduces a TCP transport (`internal/server`), a native wire codec (`internal/wire/native`), and a protocol-agnostic API layer (`internal/api`) ahead of Phase 7's Kafka wire protocol compatibility.

## Decisions

### 1. Kafka-Aligned Framing, API Keys, and Error Codes
- Request frames use `[4B size][2B api_key][2B api_version][4B correlation_id][nullable string client_id][payload]` in big-endian byte order.
- Response frames use `[4B size][4B correlation_id][payload]`.
- Native `APIKey` and `ErrorCode` values reuse Kafka's canonical integer constants (`Produce=0`, `Fetch=1`, `ListOffsets=2`, `Metadata=3`, `ApiVersions=18`, `CreateTopics=19`; `ErrNone=0`, `ErrOffsetOutOfRange=1`, etc.) so Phase 7 protocol translation maps directly without semantic mismatches.

### 2. Synchronous Per-Connection Ordering
- `internal/server` processes one decoded request at a time per connection goroutine, guaranteeing strict in-order responses without per-connection reorder queues.
- Backpressure is bounded by `MaxConnections`, `MaxFrameSize`, `IdleTimeout`, `ReadTimeout`, and `WriteTimeout`.

### 3. Direct File-Range Fetch Streaming
- `internal/broker` returns `api.FileRange{Path, Offset, Length}` for disk-backed `Fetch` responses rather than copying batch bytes through heap slices.
- `internal/wire/native` pre-computes the total frame `size` and streams file ranges straight into the connection with `Seek` + `io.CopyN` (allowing Go's runtime to invoke `sendfile` on Linux `net.TCPConn` and fall back to buffered copy on macOS).

### 4. `acks=0` Framing in Native Protocol
- Native `Produce` v0 returns a normal response frame for both `acks=0` and `acks=1` so pipelined/sequential TCP request-response framing remains deterministic; `acks=0` simply skips waiting on replication/sync semantics.

## Consequences
- `internal/broker` remains decoupled from `net.Conn` and wire framing.
- `internal/wire/native` can be paired with a sibling `internal/wire/kafka` codec in Phase 7 behind `api.Handler`.
