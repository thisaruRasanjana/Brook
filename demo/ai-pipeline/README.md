# Brook AI Embedding Pipeline Demo

A self-contained streaming AI embedding pipeline powered by **Brook** — zero external API keys required.

## Architecture

```text
  ingest (one-shot producer)
         │  raw-docs (4 partitions)
         ▼
  ┌──────────────┐
  │    Brook     │  :9092 (native)  :9093 (/metrics, /healthz)  :9095 (Kafka wire)
  └──────┬───────┘
         │  consumer group: embedders (2 parallel worker replicas)
         ▼
  embed-worker (×2) ──► deterministic 64-dim L2-normalized embeddings (HashEmbedder)
         │  embeddings (4 partitions)
         ▼
  index (:8080) ──► in-memory vector index + HTTP similarity search
```

> `HashEmbedder` implements the `Embedder` interface in [embed.go](embed.go). Swap it for OpenAI, Ollama, or a local ONNX model without changing the streaming pipeline.

## Quick Start

```bash
docker compose -f demo/ai-pipeline/docker-compose.yml up -d --build

# Check indexed document count (12 sample docs)
curl http://127.0.0.1:8080/stats

# Run semantic similarity searches
curl "http://127.0.0.1:8080/search?q=partition+replication+leader+epoch&k=3"
curl "http://127.0.0.1:8080/search?q=baking+sourdough+bread+oven&k=2"

# Inspect Brook Prometheus metrics
curl http://127.0.0.1:9093/metrics | head -n 30

# Tear down
docker compose -f demo/ai-pipeline/docker-compose.yml down -v
```
