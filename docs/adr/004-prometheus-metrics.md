# ADR 004: Prometheus Client Library (`client_golang`)

## Status
Accepted

## Context
Phase 4 adds `/metrics` exposition, latency histograms, runtime/process memory telemetry, and consumer group lag metrics on Brook's admin port (`:9093`). Section 16.4 of the architecture spec explicitly designates `github.com/prometheus/client_golang` as an approved dependency.

## Decision
Adopt `github.com/prometheus/client_golang` (`prometheus`, `promhttp`, and `collectors`) behind `internal/metrics`, using an isolated `*prometheus.Registry` per `Metrics` instance rather than the global default registry.

## Rationale
- Standard Prometheus text exposition, histogram quantile buckets, and built-in Go runtime (`NewGoCollector`) and OS process (`NewProcessCollector`) telemetry.
- Using an isolated registry prevents metric registration collisions across parallel unit and E2E tests.
- Keeping `internal/log` and `internal/server` coupled only via small stdlib-typed hooks/interfaces preserves clean package boundaries.

## Consequences
- `github.com/prometheus/client_golang` and its standard transitive dependencies (`protobuf`, `prometheus/common`, `procfs`, `x/sys`) are added to `go.mod`.
