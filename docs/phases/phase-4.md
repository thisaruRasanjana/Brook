# Phase 4: Observability and First Benchmarks

## What was built
- **Prometheus Metrics & Admin HTTP Server (`internal/metrics`)**
  - Added `github.com/prometheus/client_golang` ([ADR 004](../adr/004-prometheus-metrics.md)) with an isolated `prometheus.Registry`, Go runtime collector, and OS process collector.
  - Exposed `brook_messages_in_total`, `brook_bytes_in_total`, `brook_messages_out_total`, `brook_bytes_out_total`, `brook_requests_total`, `brook_request_duration_seconds`, `brook_log_fsync_duration_seconds`, and scrape-time gauges (`brook_partitions_led`, `brook_segments_total`, `brook_isr_size_min`, `brook_under_replicated_partitions`, `brook_raft_term`, `brook_raft_role`, `brook_consumer_group_lag`).
  - Built `AdminServer` serving `/metrics`, `/healthz`, and opt-in `net/http/pprof` routes (off by default; enabled via `pprof.enabled: true` or `--pprof`).
- **Instrumentation Across Stack**
  - `internal/log`: added stdlib-only `OnSync func(time.Duration)` hook and zero-payload-copy `ReadRange` (fixing the double-read + heap copy on `Fetch` paths while keeping `internal/log` isolated from metrics and HTTP).
  - `internal/server`: added `RequestObserver` timing around RPC dispatch & response writes.
  - `internal/group` & `internal/broker`: wired produce/fetch counters, fsync latency, and live scrape-time lag snapshots.
  - `cmd/brook`: wired `AdminServer` startup/shutdown and `--pprof` flag.
- **Grafana Dashboard (`docs/grafana/brook-dashboard.json`)**
  - Added an importable Grafana dashboard JSON covering throughput, p50/p99 latency, RPC rates, consumer lag, fsync latency, heap/RSS, and goroutines.
- **Load Generator (`cmd/brookbench`) & Benchmark Harness (`bench/`)**
  - Built `brookbench` supporting `produce`, `consume`, and `mixed` workloads across configurable message sizes, batch sizes, partition counts, worker counts, and `acks`, outputting throughput and `p50`/`p99`/`p99.9`/`max` latencies (human and `--json`).
  - Added `bench/run_brook.sh` (automated single-node matrix + RSS/startup/`pprof` capture), `bench/docker-compose.compare.yml`, and `bench/run_compare.sh` (for Kafka KRaft and Redpanda comparison when Docker is running).

## How to run
- `make build` → builds `bin/brook`, `bin/brookctl`, `bin/brookbench`
- `./bin/brook --pprof` → serves metrics on `:9093/metrics`, health on `:9093/healthz`, and pprof on `:9093/debug/pprof/`
- `./bin/brookbench --mode produce --messages 100000 --msg-size 1024 --batch-size 100 --partitions 4 --workers 4`
- `./bench/run_brook.sh` → runs the single-node benchmark suite and writes `bench/results/phase4-single-node.md`
- `make test` → runs full suite under `-race`

## Test results

```
$ make test
go test -race -count=1 ./...
?   	github.com/brook/cmd/brook	[no test files]
ok  	github.com/brook/cmd/brookbench	3.741s
?   	github.com/brook/cmd/brookctl	[no test files]
?   	github.com/brook/internal/api	[no test files]
ok  	github.com/brook/internal/batch	4.161s
ok  	github.com/brook/internal/broker	2.257s
ok  	github.com/brook/internal/config	5.915s
?   	github.com/brook/internal/controller	[no test files]
ok  	github.com/brook/internal/group	3.506s
ok  	github.com/brook/internal/log	12.712s
ok  	github.com/brook/internal/metrics	2.467s
?   	github.com/brook/internal/raft	[no test files]
?   	github.com/brook/internal/replication	[no test files]
ok  	github.com/brook/internal/server	4.795s
?   	github.com/brook/internal/wire/kafka	[no test files]
ok  	github.com/brook/internal/wire/native	4.196s
?   	github.com/brook/pkg/client	[no test files]
ok  	github.com/brook/test	6.994s
```

## Single-Node Benchmark Results (Apple M2, `darwin/arm64`, `sync.mode=os`)

- **Binary size (`bin/brook`):** `13M`
- **Startup time (to `/healthz`):** `696.3 ms`
- **Idle RSS:** `14.33 MiB`
- **Under-load RSS:** `21.58 MiB`

| Workload | Partitions | Msg Size | Batch | Acks | Workers | Throughput (msgs/s) | Throughput (MB/s) | p50 (ms) | p99 (ms) | p99.9 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `produce-100B-1p-acks1` | 1 | 100 B | 100 | 1 | 1 | 1,607,995 | 153.35 | 0.053 | 0.144 | 0.348 |
| `produce-100B-1p-acks0` | 1 | 100 B | 100 | 0 | 1 | 2,223,880 | 212.09 | 0.043 | 0.101 | 0.229 |
| `produce-1KB-1p-acks1` | 1 | 1024 B | 100 | 1 | 1 | 844,290 | 824.50 | 0.089 | 0.390 | 2.285 |
| `produce-1KB-4p-acks1` | 4 | 1024 B | 100 | 1 | 4 | 1,156,382 | 1129.28 | 0.273 | 3.548 | 4.765 |
| `consume-1KB-4p` | 4 | 1024 B | 100 | 1 | 4 | 2,309,652 | 2255.52 | 1.644 | 2.812 | 3.013 |
| `mixed-1KB-4p-acks1` | 4 | 1024 B | 100 | 1 | 4 | 1,151,237 | 1124.26 | 0.512 | 6.984 | 10.279 |

Full raw `pprof` CPU and heap dumps are recorded in `bench/results/phase4-single-node.md`.

### Profiling Hot Spots Observed
- **Fixed in Phase 4:** Replaced `pl.Read` with header-only `pl.ReadRange` on the broker `Fetch` path so batch bytes are no longer copied into heap slices before `wire/native` streams them straight from disk via `Seek` + `io.CopyN`.
- **CPU profile (`pprof` top during mixed load):** Dominated by `syscall.rawsyscalln` (`47.22%`, TCP & file I/O) and runtime network/scheduler syscalls (`runtime.kevent` `8.33%`), with `hash/crc32.castagnoliUpdate` at `5.56%`.
- **Heap profile (`inuse_space`):** Total live heap remained under `5 MiB`. Remaining hot-path allocation is `wire/native.(*byteReader).readBytes` (`11.59%`) copying `ProducePartition.Batch` out of the connection read frame before `log.AppendWithEpoch` copies into `l.writeBuf` — deferred to Phase 8 optimization.

## Known gaps
- Docker Desktop daemon was not running during Phase 4 execution, so head-to-head Apache Kafka KRaft and Redpanda numbers are not yet populated (`bench/docker-compose.compare.yml` and `bench/run_compare.sh` are ready to run once Docker is started and especially once Phase 7 Kafka wire compatibility lands).
- `brook_raft_term` and `brook_raft_role` emit `0` placeholders until Phase 5.

## Open questions
- Whether to pool `server.readFrame` buffers and pass slice views into `Produce` during Phase 8 hardening.
