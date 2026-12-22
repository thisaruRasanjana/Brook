# Phase 9 Report — End-to-End AI Embedding Pipeline Demo

- **Date:** 2026-12-22
- **Branch:** `dev`
- **Demo Directory:** [demo/ai-pipeline/](../../demo/ai-pipeline/)

## Summary

Built a self-contained, zero-API-key Docker Compose AI embedding pipeline demo powered by Brook's Go client (`pkg/client`):

- **`demo/ai-pipeline/embed.go`:** Pluggable `Embedder` interface with a zero-dependency deterministic 64-dim `HashEmbedder` (lowercased word tokens + char trigrams, FNV-1a signed hashing, L2-normalized for cosine similarity).
- **`demo/ai-pipeline/main.go`:** Single Go binary with 3 subcommands:
  - `ingest`: creates `raw-docs` and `embeddings` (4 partitions each) and publishes 12 sample documents keyed by doc ID.
  - `worker`: joins the `embedders` consumer group via `client.GroupConsumer` (`roundrobin` assignor), embeds documents from assigned partitions, produces to `embeddings`, and commits offsets.
  - `index`: consumes all 4 partitions of `embeddings` into an in-memory vector index and serves `GET /healthz`, `GET /stats`, and `GET /search?q=<query>&k=<n>` on `:8080`.
- **`demo/ai-pipeline/docker-compose.yml` & `Dockerfile`:** Orchestrates `brook` (native `:9092`, admin `:9093`, Kafka wire `:9095`), 2× `embed-worker` replicas, `index` (`:8080`), and one-shot `ingest`.
- **`demo/ai-pipeline/embed_test.go`:** Unit tests verifying determinism, dimensionality, unit norm, and cosine ranking.

## Verification Outputs

### Unit Tests & Lint (`go test -race -count=1 -v ./demo/ai-pipeline/... && make fmt && make lint`)

```text
=== RUN   TestHashEmbedderDeterminismAndNorm
--- PASS: TestHashEmbedderDeterminismAndNorm (0.00s)
=== RUN   TestHashEmbedderCosineRanking
--- PASS: TestHashEmbedderCosineRanking (0.00s)
PASS
ok  	github.com/brook/demo/ai-pipeline	2.304s
gofmt -w .
go vet ./...
```

### Live Docker Compose End-to-End Test

```text
poll 1: {"dims":64,"embeddings_topic":"embeddings","indexed":12,"raw_topic":"raw-docs"}

--- Search 1: partition replication leader epoch ---
{"query":"partition replication leader epoch","results":[{"id":"doc-04","title":"Partition Replication and ISR","text":"Followers pull batches from partition leaders, track the high watermark and in-sync replica set, and truncate divergent suffixes by leader epoch.","score":0.3845416581766993},{"id":"doc-03","title":"Raft Metadata Controller","text":"A Raft consensus group manages broker registration, heartbeat fencing, topic creation, and ISR-only partition leader elections.","score":0.2921552224162961},{"id":"doc-12","title":"Alpine Container Packaging","text":"A multi-stage Dockerfile compiles static CGO_ENABLED=0 Go binaries onto alpine:3.21 running as a non-root user with a healthcheck.","score":0.1637472737661439}]}

--- Search 2: sourdough bread oven ---
{"query":"sourdough bread oven","results":[{"id":"doc-11","title":"Sourdough Bread Fermentation","text":"Sourdough baking combines flour, water, salt, and wild yeast starter through bulk fermentation, folding, shaping, and hot oven steam.","score":0.5333048933702964},{"id":"doc-07","title":"Zero-Copy FileRange Streaming","text":"Fetch responses stream raw RecordBatch bytes straight from segment files using Seek and io.CopyN without re-encoding payloads.","score":0.3597384739950521}]}
```

Consumer group rebalancing across the 2 workers worked cleanly:
- `embed-worker-1` initially joined alone with `[0,1,2,3]`, then rebalanced after `embed-worker-2` joined (`[1,3]`) and embedded 5 documents (`doc-02`, `doc-04`, `doc-06`, `doc-08`, `doc-11`) from partitions `[0,2]`.
- `embed-worker-2` embedded 7 documents (`doc-01`, `doc-03`, `doc-05`, `doc-07`, `doc-09`, `doc-10`, `doc-12`) from partitions `[1,3]`.
- All 12/12 documents were indexed and torn down cleanly via `docker compose -f demo/ai-pipeline/docker-compose.yml down -v`.

## Roadmap Status

All planned phases (**Phase 0 through Phase 9**) are now complete.
