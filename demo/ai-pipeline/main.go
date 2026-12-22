package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash/fnv"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/brook/pkg/client"
)

const (
	defaultBrokerAddr      = "127.0.0.1:9092"
	defaultRawTopic        = "raw-docs"
	defaultEmbeddingsTopic = "embeddings"
	defaultGroupID         = "embedders"
	defaultPartitions      = 4
	defaultHTTPAddr        = ":8080"
	defaultEmbedDims       = 64
)

type RawDocument struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	Text  string `json:"text"`
}

type EmbeddedDocument struct {
	ID     string    `json:"id"`
	Title  string    `json:"title"`
	Text   string    `json:"text"`
	Vector []float32 `json:"vector"`
}

type SearchResult struct {
	ID    string  `json:"id"`
	Title string  `json:"title"`
	Text  string  `json:"text"`
	Score float64 `json:"score"`
}

var sampleCorpus = []RawDocument{
	{
		ID:    "doc-01",
		Title: "Segmented Commit Logs",
		Text:  "Brook stores messages in append-only 64 MiB segment files paired with sparse byte-offset indexes for fast sequential reads.",
	},
	{
		ID:    "doc-02",
		Title: "RecordBatch v2 Storage",
		Text:  "Every batch uses Kafka's 61-byte RecordBatch v2 header with Castagnoli CRC-32C checksums so offsets and epochs are stamped in place.",
	},
	{
		ID:    "doc-03",
		Title: "Raft Metadata Controller",
		Text:  "A Raft consensus group manages broker registration, heartbeat fencing, topic creation, and ISR-only partition leader elections.",
	},
	{
		ID:    "doc-04",
		Title: "Partition Replication and ISR",
		Text:  "Followers pull batches from partition leaders, track the high watermark and in-sync replica set, and truncate divergent suffixes by leader epoch.",
	},
	{
		ID:    "doc-05",
		Title: "Consumer Group Rebalancing",
		Text:  "Consumer groups coordinate membership with JoinGroup, SyncGroup, and Heartbeat RPCs and persist committed offsets in __consumer_offsets.",
	},
	{
		ID:    "doc-06",
		Title: "Kafka Wire Protocol Compatibility",
		Text:  "A hand-written non-flexible Kafka codec translates Produce, Fetch, Metadata, and group RPCs directly over the Brook API handler.",
	},
	{
		ID:    "doc-07",
		Title: "Zero-Copy FileRange Streaming",
		Text:  "Fetch responses stream raw RecordBatch bytes straight from segment files using Seek and io.CopyN without re-encoding payloads.",
	},
	{
		ID:    "doc-08",
		Title: "Prometheus Observability",
		Text:  "Brook exposes isolated Prometheus metrics on /metrics, readiness on /healthz, and optional pprof CPU and heap profiles on the admin port.",
	},
	{
		ID:    "doc-09",
		Title: "Vector Similarity Search",
		Text:  "Dense normalized vector embeddings enable fast nearest-neighbor retrieval using cosine similarity over text documents.",
	},
	{
		ID:    "doc-10",
		Title: "Classic Espresso Extraction",
		Text:  "Dialing in espresso requires finely ground coffee beans, 9 bars of pressure, 93C water temperature, and a 28-second extraction.",
	},
	{
		ID:    "doc-11",
		Title: "Sourdough Bread Fermentation",
		Text:  "Sourdough baking combines flour, water, salt, and wild yeast starter through bulk fermentation, folding, shaping, and hot oven steam.",
	},
	{
		ID:    "doc-12",
		Title: "Alpine Container Packaging",
		Text:  "A multi-stage Dockerfile compiles static CGO_ENABLED=0 Go binaries onto alpine:3.21 running as a non-root user with a healthcheck.",
	},
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func partitionForKey(key string, partitions int32) int32 {
	if partitions <= 0 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int32(h.Sum32() % uint32(partitions))
}

func ensureTopics(ctx context.Context, cli *client.Client, rawTopic, embTopic string, parts int32) error {
	for _, topic := range []string{rawTopic, embTopic} {
		err := cli.CreateTopic(ctx, topic, parts)
		if err != nil {
			// Topic may already exist if another container created it first.
			slog.Info("create topic returned", "topic", topic, "err", err)
		}
	}
	return nil
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: pipeline <ingest|worker|index> [flags]")
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cmd := os.Args[1]
	args := os.Args[2:]
	var err error
	switch cmd {
	case "ingest":
		err = runIngest(ctx, args)
	case "worker":
		err = runWorker(ctx, args)
	case "index":
		err = runIndex(ctx, args)
	default:
		err = fmt.Errorf("unknown subcommand %q (expected ingest, worker, or index)", cmd)
	}
	if err != nil {
		logger.Error("pipeline exited with error", "cmd", cmd, "err", err)
		os.Exit(1)
	}
}

func runIngest(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("ingest", flag.ContinueOnError)
	brokerAddr := fs.String("broker", envOr("BROOK_ADDR", defaultBrokerAddr), "Brook native broker address")
	rawTopic := fs.String("raw-topic", envOr("RAW_TOPIC", defaultRawTopic), "input topic for raw documents")
	embTopic := fs.String("embeddings-topic", envOr("EMBEDDINGS_TOPIC", defaultEmbeddingsTopic), "output topic for embeddings")
	parts := fs.Int("partitions", defaultPartitions, "number of partitions per topic")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cli, err := client.Dial(ctx, *brokerAddr, client.WithClientID("pipeline-ingest"))
	if err != nil {
		return fmt.Errorf("dial brook %s: %w", *brokerAddr, err)
	}
	defer func() { _ = cli.Close() }()

	if err := ensureTopics(ctx, cli, *rawTopic, *embTopic, int32(*parts)); err != nil {
		return err
	}

	prod := client.NewProducer(cli, *rawTopic, 1)
	for _, doc := range sampleCorpus {
		payload, err := json.Marshal(doc)
		if err != nil {
			return err
		}
		p := partitionForKey(doc.ID, int32(*parts))
		off, err := prod.Send(ctx, p, client.Record{Key: []byte(doc.ID), Value: payload})
		if err != nil {
			return fmt.Errorf("produce %s: %w", doc.ID, err)
		}
		slog.Info("ingested document", "id", doc.ID, "title", doc.Title, "partition", p, "offset", off)
	}
	slog.Info("ingest complete", "count", len(sampleCorpus), "topic", *rawTopic)
	return nil
}

func runWorker(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("worker", flag.ContinueOnError)
	brokerAddr := fs.String("broker", envOr("BROOK_ADDR", defaultBrokerAddr), "Brook native broker address")
	rawTopic := fs.String("raw-topic", envOr("RAW_TOPIC", defaultRawTopic), "input topic")
	embTopic := fs.String("embeddings-topic", envOr("EMBEDDINGS_TOPIC", defaultEmbeddingsTopic), "output topic")
	groupID := fs.String("group", envOr("GROUP_ID", defaultGroupID), "consumer group ID")
	parts := fs.Int("partitions", defaultPartitions, "number of partitions")
	if err := fs.Parse(args); err != nil {
		return err
	}

	prodCli, err := client.Dial(ctx, *brokerAddr, client.WithClientID("pipeline-worker-prod"))
	if err != nil {
		return fmt.Errorf("dial brook producer %s: %w", *brokerAddr, err)
	}
	defer func() { _ = prodCli.Close() }()

	if err := ensureTopics(ctx, prodCli, *rawTopic, *embTopic, int32(*parts)); err != nil {
		return err
	}
	prod := client.NewProducer(prodCli, *embTopic, 1)

	gc, err := client.NewGroupConsumer(*brokerAddr, client.GroupConfig{
		GroupID:           *groupID,
		Topics:            []string{*rawTopic},
		Assignor:          "roundrobin",
		SessionTimeout:    6 * time.Second,
		RebalanceTimeout:  10 * time.Second,
		HeartbeatInterval: 1 * time.Second,
		InitialOffset:     client.OffsetEarliest,
	}, client.WithClientID("pipeline-worker"))
	if err != nil {
		return fmt.Errorf("create group consumer: %w", err)
	}
	defer func() { _ = gc.Close() }()

	if err := gc.Join(ctx); err != nil {
		return fmt.Errorf("join group %s: %w", *groupID, err)
	}
	slog.Info("worker joined group", "group", *groupID, "assignment", gc.Assignment())

	emb := NewHashEmbedder(defaultEmbedDims)
	for {
		select {
		case <-ctx.Done():
			slog.Info("worker shutting down")
			return nil
		default:
		}

		recs, err := gc.Poll(ctx, 250*time.Millisecond)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			slog.Warn("worker poll error, retrying", "err", err)
			time.Sleep(250 * time.Millisecond)
			continue
		}
		if len(recs) == 0 {
			continue
		}

		for _, rec := range recs {
			var doc RawDocument
			if err := json.Unmarshal(rec.Value, &doc); err != nil {
				slog.Warn("skipping invalid raw document", "partition", rec.Partition, "offset", rec.Offset, "err", err)
				continue
			}
			out := EmbeddedDocument{
				ID:     doc.ID,
				Title:  doc.Title,
				Text:   doc.Text,
				Vector: emb.Embed(doc.Title + " " + doc.Text),
			}
			raw, err := json.Marshal(out)
			if err != nil {
				return err
			}
			p := partitionForKey(doc.ID, int32(*parts))
			if _, err := prod.Send(ctx, p, client.Record{Key: []byte(doc.ID), Value: raw}); err != nil {
				return fmt.Errorf("produce embedding %s: %w", doc.ID, err)
			}
			slog.Info("embedded document", "id", doc.ID, "from_partition", rec.Partition, "to_partition", p)
		}

		if err := gc.Commit(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("offset commit failed", "err", err)
		}
	}
}

type vectorIndex struct {
	mu   sync.RWMutex
	docs map[string]EmbeddedDocument
	emb  Embedder
}

func newVectorIndex(emb Embedder) *vectorIndex {
	return &vectorIndex{
		docs: make(map[string]EmbeddedDocument),
		emb:  emb,
	}
}

func (vi *vectorIndex) upsert(doc EmbeddedDocument) {
	vi.mu.Lock()
	defer vi.mu.Unlock()
	vi.docs[doc.ID] = doc
}

func (vi *vectorIndex) count() int {
	vi.mu.RLock()
	defer vi.mu.RUnlock()
	return len(vi.docs)
}

func (vi *vectorIndex) search(query string, k int) []SearchResult {
	if k <= 0 {
		k = 3
	}
	qv := vi.emb.Embed(query)
	vi.mu.RLock()
	results := make([]SearchResult, 0, len(vi.docs))
	for _, doc := range vi.docs {
		results = append(results, SearchResult{
			ID:    doc.ID,
			Title: doc.Title,
			Text:  doc.Text,
			Score: CosineSimilarity(qv, doc.Vector),
		})
	}
	vi.mu.RUnlock()

	sort.Slice(results, func(i, j int) bool {
		if results[i].Score == results[j].Score {
			return results[i].ID < results[j].ID
		}
		return results[i].Score > results[j].Score
	})
	if len(results) > k {
		results = results[:k]
	}
	return results
}

func runIndex(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("index", flag.ContinueOnError)
	brokerAddr := fs.String("broker", envOr("BROOK_ADDR", defaultBrokerAddr), "Brook native broker address")
	rawTopic := fs.String("raw-topic", envOr("RAW_TOPIC", defaultRawTopic), "raw docs topic")
	embTopic := fs.String("embeddings-topic", envOr("EMBEDDINGS_TOPIC", defaultEmbeddingsTopic), "embeddings topic")
	httpAddr := fs.String("http", envOr("HTTP_ADDR", defaultHTTPAddr), "HTTP listen address")
	parts := fs.Int("partitions", defaultPartitions, "number of partitions")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cli, err := client.Dial(ctx, *brokerAddr, client.WithClientID("pipeline-index"))
	if err != nil {
		return fmt.Errorf("dial brook %s: %w", *brokerAddr, err)
	}
	defer func() { _ = cli.Close() }()

	if err := ensureTopics(ctx, cli, *rawTopic, *embTopic, int32(*parts)); err != nil {
		return err
	}

	idx := newVectorIndex(NewHashEmbedder(defaultEmbedDims))

	// Consume all partitions of the embeddings topic in parallel.
	var wg sync.WaitGroup
	for p := int32(0); p < int32(*parts); p++ {
		wg.Add(1)
		go func(part int32) {
			defer wg.Done()
			c, err := client.Dial(ctx, *brokerAddr, client.WithClientID(fmt.Sprintf("pipeline-index-p%d", part)))
			if err != nil {
				slog.Error("index consumer dial failed", "partition", part, "err", err)
				return
			}
			defer func() { _ = c.Close() }()
			cons := client.NewConsumer(c, *embTopic, part, 0)
			for {
				select {
				case <-ctx.Done():
					return
				default:
				}
				recs, err := cons.Poll(ctx, 250*time.Millisecond)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					time.Sleep(200 * time.Millisecond)
					continue
				}
				for _, rec := range recs {
					var doc EmbeddedDocument
					if err := json.Unmarshal(rec.Value, &doc); err != nil {
						slog.Warn("skipping invalid embedding", "partition", part, "offset", rec.Offset, "err", err)
						continue
					}
					idx.upsert(doc)
				}
			}
		}(p)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"indexed":          idx.count(),
			"raw_topic":        *rawTopic,
			"embeddings_topic": *embTopic,
			"dims":             defaultEmbedDims,
		})
	})
	mux.HandleFunc("GET /search", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("q")
		if q == "" {
			http.Error(w, "missing query parameter q", http.StatusBadRequest)
			return
		}
		k := 3
		if rawK := r.URL.Query().Get("k"); rawK != "" {
			if parsed, err := strconv.Atoi(rawK); err == nil && parsed > 0 {
				k = parsed
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"query":   q,
			"results": idx.search(q, k),
		})
	})

	srv := &http.Server{Addr: *httpAddr, Handler: mux}
	errCh := make(chan error, 1)
	go func() {
		slog.Info("index server listening", "addr", *httpAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		return err
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	wg.Wait()
	return nil
}
