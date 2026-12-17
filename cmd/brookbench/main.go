// Package main provides the entrypoint for the brookbench load generator.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/batch"
	"github.com/brook/pkg/client"
)

var (
	version   = "0.1.0-dev (phase-4)"
	buildTime = "unknown"
)

type benchConfig struct {
	addr       string
	topic      string
	partitions int
	mode       string
	messages   int
	msgSize    int
	batchSize  int
	acks       int
	workers    int
	warmup     int
	jsonOut    bool
}

// BenchSummary holds measured throughput and latency results for a brookbench run.
type BenchSummary struct {
	Mode          string  `json:"mode"`
	Topic         string  `json:"topic"`
	Partitions    int     `json:"partitions"`
	MsgSizeBytes  int     `json:"msg_size_bytes"`
	BatchSize     int     `json:"batch_size"`
	Acks          int     `json:"acks"`
	Workers       int     `json:"workers"`
	TotalMessages int64   `json:"total_messages"`
	TotalBytes    int64   `json:"total_bytes"`
	ElapsedSec    float64 `json:"elapsed_sec"`
	MsgsPerSec    float64 `json:"msgs_per_sec"`
	MBPerSec      float64 `json:"mb_per_sec"`
	P50Ms         float64 `json:"p50_ms"`
	P99Ms         float64 `json:"p99_ms"`
	P999Ms        float64 `json:"p999_ms"`
	MaxMs         float64 `json:"max_ms"`
}

func main() {
	versionFlag := flag.Bool("version", false, "print version information and exit")
	addr := flag.String("addr", "127.0.0.1:9092", "broker TCP address")
	topic := flag.String("topic", "bench", "topic name")
	partitions := flag.Int("partitions", 1, "partition count (auto-created if missing)")
	mode := flag.String("mode", "produce", "workload mode: produce, consume, or mixed")
	messages := flag.Int("messages", 100000, "total messages to produce/consume")
	msgSize := flag.Int("msg-size", 100, "payload bytes per message")
	batchSize := flag.Int("batch-size", 100, "records per batch")
	acks := flag.Int("acks", 1, "producer acks (0 or 1)")
	workers := flag.Int("workers", 1, "concurrent worker connections")
	warmup := flag.Int("warmup", 5000, "warmup messages excluded from measurements (produce/mixed)")
	jsonOut := flag.Bool("json", false, "output summary as JSON")
	flag.Parse()

	if *versionFlag {
		fmt.Printf("brookbench version %s\n", version)
		return
	}

	cfg := benchConfig{
		addr:       *addr,
		topic:      *topic,
		partitions: *partitions,
		mode:       *mode,
		messages:   *messages,
		msgSize:    *msgSize,
		batchSize:  *batchSize,
		acks:       *acks,
		workers:    *workers,
		warmup:     *warmup,
		jsonOut:    *jsonOut,
	}

	summary, err := runBenchmark(context.Background(), cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "brookbench failed: %v\n", err)
		os.Exit(1)
	}

	if cfg.jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(summary)
		return
	}

	fmt.Printf("mode=%s topic=%s partitions=%d msg_size=%dB batch_size=%d acks=%d workers=%d\n",
		summary.Mode, summary.Topic, summary.Partitions, summary.MsgSizeBytes, summary.BatchSize, summary.Acks, summary.Workers)
	fmt.Printf("messages=%d bytes=%.2fMB elapsed=%.3fs throughput=%.0f msgs/s (%.2f MB/s)\n",
		summary.TotalMessages, float64(summary.TotalBytes)/(1024*1024), summary.ElapsedSec, summary.MsgsPerSec, summary.MBPerSec)
	fmt.Printf("latency_ms: p50=%.3f p99=%.3f p99.9=%.3f max=%.3f\n",
		summary.P50Ms, summary.P99Ms, summary.P999Ms, summary.MaxMs)
}

func runBenchmark(ctx context.Context, cfg benchConfig) (BenchSummary, error) {
	if cfg.partitions < 1 || cfg.messages < 1 || cfg.batchSize < 1 || cfg.workers < 1 || cfg.msgSize < 0 {
		return BenchSummary{}, errors.New("invalid benchmark parameters")
	}

	admin, err := client.Dial(ctx, cfg.addr, client.WithClientID("brookbench-admin"))
	if err != nil {
		return BenchSummary{}, err
	}
	err = admin.CreateTopic(ctx, cfg.topic, int32(cfg.partitions))
	if err != nil && !errors.Is(err, api.ErrTopicAlreadyExists) {
		_ = admin.Close()
		return BenchSummary{}, fmt.Errorf("ensure topic %q: %w", cfg.topic, err)
	}
	_ = admin.Close()

	switch cfg.mode {
	case "produce":
		return runProduce(ctx, cfg)
	case "consume":
		return runConsume(ctx, cfg)
	case "mixed":
		return runMixed(ctx, cfg)
	default:
		return BenchSummary{}, fmt.Errorf("unknown mode %q (want produce, consume, or mixed)", cfg.mode)
	}
}

func buildTemplateBatch(batchSize, msgSize int) ([]byte, int64, error) {
	payload := make([]byte, msgSize)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}
	recs := make([]batch.Record, batchSize)
	for i := 0; i < batchSize; i++ {
		recs[i] = batch.Record{
			OffsetDelta:    int32(i),
			TimestampDelta: 0,
			Value:          payload,
		}
	}
	now := time.Now().UnixMilli()
	raw, err := batch.Encode(&batch.Batch{
		LastOffsetDelta: int32(batchSize - 1),
		BaseTimestamp:   now,
		MaxTimestamp:    now,
		ProducerID:      -1,
		ProducerEpoch:   -1,
		BaseSequence:    -1,
		Records:         recs,
	})
	if err != nil {
		return nil, 0, err
	}
	return raw, int64(batchSize * msgSize), nil
}

func runProduce(ctx context.Context, cfg benchConfig) (BenchSummary, error) {
	rawBatch, payloadBytesPerBatch, err := buildTemplateBatch(cfg.batchSize, cfg.msgSize)
	if err != nil {
		return BenchSummary{}, err
	}

	// Optional warmup.
	if cfg.warmup > 0 {
		wCli, err := client.Dial(ctx, cfg.addr, client.WithClientID("brookbench-warmup"))
		if err != nil {
			return BenchSummary{}, err
		}
		warmupBatches := (cfg.warmup + cfg.batchSize - 1) / cfg.batchSize
		for i := 0; i < warmupBatches; i++ {
			pid := int32(i % cfg.partitions)
			if _, err := wCli.ProduceRaw(ctx, cfg.topic, pid, int16(cfg.acks), rawBatch); err != nil {
				_ = wCli.Close()
				return BenchSummary{}, err
			}
		}
		_ = wCli.Close()
	}

	totalBatches := (cfg.messages + cfg.batchSize - 1) / cfg.batchSize
	var batchCursor atomic.Int64
	var totalMsgs atomic.Int64
	var totalBytes atomic.Int64

	perWorkerLat := make([][]int64, cfg.workers)
	errCh := make(chan error, cfg.workers)
	var wg sync.WaitGroup

	start := time.Now()
	for w := 0; w < cfg.workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			cli, err := client.Dial(ctx, cfg.addr, client.WithClientID(fmt.Sprintf("brookbench-p-%d", workerID)))
			if err != nil {
				errCh <- err
				return
			}
			defer cli.Close()

			localRaw := append([]byte(nil), rawBatch...)
			var lats []int64
			for {
				idx := batchCursor.Add(1) - 1
				if idx >= int64(totalBatches) {
					break
				}
				pid := int32(idx % int64(cfg.partitions))
				t0 := time.Now()
				if _, err := cli.ProduceRaw(ctx, cfg.topic, pid, int16(cfg.acks), localRaw); err != nil {
					errCh <- err
					return
				}
				lats = append(lats, time.Since(t0).Nanoseconds())
				totalMsgs.Add(int64(cfg.batchSize))
				totalBytes.Add(payloadBytesPerBatch)
			}
			perWorkerLat[workerID] = lats
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)

	select {
	case wErr := <-errCh:
		return BenchSummary{}, wErr
	default:
	}

	return buildSummary(cfg, totalMsgs.Load(), totalBytes.Load(), elapsed, flattenLatencies(perWorkerLat)), nil
}

func runConsume(ctx context.Context, cfg benchConfig) (BenchSummary, error) {
	errCh := make(chan error, cfg.workers)
	perWorkerLat := make([][]int64, cfg.workers)
	var totalMsgs atomic.Int64
	var totalBytes atomic.Int64

	// Resolve current LEO per partition so consumers stop cleanly once caught up.
	metaCli, err := client.Dial(ctx, cfg.addr, client.WithClientID("brookbench-meta"))
	if err != nil {
		return BenchSummary{}, err
	}
	targets := make([]int64, cfg.partitions)
	for p := 0; p < cfg.partitions; p++ {
		leo, err := metaCli.ListOffsets(ctx, cfg.topic, int32(p), client.OffsetLatest)
		if err != nil {
			_ = metaCli.Close()
			return BenchSummary{}, err
		}
		targets[p] = leo
	}
	_ = metaCli.Close()

	var partCursor atomic.Int32
	var wg sync.WaitGroup
	start := time.Now()

	for w := 0; w < cfg.workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			cli, err := client.Dial(ctx, cfg.addr, client.WithClientID(fmt.Sprintf("brookbench-c-%d", workerID)))
			if err != nil {
				errCh <- err
				return
			}
			defer cli.Close()

			var lats []int64
			for {
				p := int(partCursor.Add(1) - 1)
				if p >= cfg.partitions {
					break
				}
				var off int64
				target := targets[p]
				for off < target && totalMsgs.Load() < int64(cfg.messages) {
					t0 := time.Now()
					res, err := cli.Fetch(ctx, cfg.topic, int32(p), off, 1024*1024, 1, 0)
					if err != nil {
						errCh <- err
						return
					}
					lats = append(lats, time.Since(t0).Nanoseconds())
					if len(res.Records) == 0 {
						break
					}
					var bytesRead int64
					for _, r := range res.Records {
						bytesRead += int64(len(r.Key) + len(r.Value))
					}
					totalMsgs.Add(int64(len(res.Records)))
					totalBytes.Add(bytesRead)
					off = res.NextOffset
				}
			}
			perWorkerLat[workerID] = lats
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)

	select {
	case wErr := <-errCh:
		return BenchSummary{}, wErr
	default:
	}

	return buildSummary(cfg, totalMsgs.Load(), totalBytes.Load(), elapsed, flattenLatencies(perWorkerLat)), nil
}

func runMixed(ctx context.Context, cfg benchConfig) (BenchSummary, error) {
	rawBatch, payloadBytesPerBatch, err := buildTemplateBatch(cfg.batchSize, cfg.msgSize)
	if err != nil {
		return BenchSummary{}, err
	}

	totalBatches := (cfg.messages + cfg.batchSize - 1) / cfg.batchSize
	var batchCursor atomic.Int64
	var prodDone atomic.Bool
	var totalMsgs atomic.Int64
	var totalBytes atomic.Int64

	perWorkerLat := make([][]int64, cfg.workers*2)
	errCh := make(chan error, cfg.workers*2)
	var wg sync.WaitGroup

	start := time.Now()

	// Producers
	for w := 0; w < cfg.workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			cli, err := client.Dial(ctx, cfg.addr, client.WithClientID(fmt.Sprintf("brookbench-mp-%d", workerID)))
			if err != nil {
				errCh <- err
				return
			}
			defer cli.Close()

			localRaw := append([]byte(nil), rawBatch...)
			var lats []int64
			for {
				idx := batchCursor.Add(1) - 1
				if idx >= int64(totalBatches) {
					break
				}
				pid := int32(idx % int64(cfg.partitions))
				t0 := time.Now()
				if _, err := cli.ProduceRaw(ctx, cfg.topic, pid, int16(cfg.acks), localRaw); err != nil {
					errCh <- err
					return
				}
				lats = append(lats, time.Since(t0).Nanoseconds())
				totalMsgs.Add(int64(cfg.batchSize))
				totalBytes.Add(payloadBytesPerBatch)
			}
			perWorkerLat[workerID] = lats
		}(w)
	}

	// Consumers polling concurrently while producers run.
	var consWg sync.WaitGroup
	for w := 0; w < cfg.workers; w++ {
		consWg.Add(1)
		go func(workerID int) {
			defer consWg.Done()
			cli, err := client.Dial(ctx, cfg.addr, client.WithClientID(fmt.Sprintf("brookbench-mc-%d", workerID)))
			if err != nil {
				errCh <- err
				return
			}
			defer cli.Close()

			pid := int32(workerID % cfg.partitions)
			off, err := cli.ListOffsets(ctx, cfg.topic, pid, client.OffsetLatest)
			if err != nil {
				errCh <- err
				return
			}

			var lats []int64
			for !prodDone.Load() {
				t0 := time.Now()
				res, err := cli.Fetch(ctx, cfg.topic, pid, off, 1024*1024, 1, 50*time.Millisecond)
				if err != nil {
					errCh <- err
					return
				}
				if len(res.Records) > 0 {
					lats = append(lats, time.Since(t0).Nanoseconds())
					var bytesRead int64
					for _, r := range res.Records {
						bytesRead += int64(len(r.Key) + len(r.Value))
					}
					totalMsgs.Add(int64(len(res.Records)))
					totalBytes.Add(bytesRead)
					off = res.NextOffset
				}
			}
			perWorkerLat[cfg.workers+workerID] = lats
		}(w)
	}

	wg.Wait()
	prodDone.Store(true)
	consWg.Wait()
	elapsed := time.Since(start)

	select {
	case wErr := <-errCh:
		return BenchSummary{}, wErr
	default:
	}

	return buildSummary(cfg, totalMsgs.Load(), totalBytes.Load(), elapsed, flattenLatencies(perWorkerLat)), nil
}

func flattenLatencies(perWorker [][]int64) []int64 {
	var total int
	for _, l := range perWorker {
		total += len(l)
	}
	all := make([]int64, 0, total)
	for _, l := range perWorker {
		all = append(all, l...)
	}
	return all
}

func buildSummary(cfg benchConfig, msgs, bytes int64, elapsed time.Duration, lats []int64) BenchSummary {
	sec := elapsed.Seconds()
	if sec <= 0 {
		sec = 1e-9
	}
	p50, p99, p999, maxV := computeQuantiles(lats)
	return BenchSummary{
		Mode:          cfg.mode,
		Topic:         cfg.topic,
		Partitions:    cfg.partitions,
		MsgSizeBytes:  cfg.msgSize,
		BatchSize:     cfg.batchSize,
		Acks:          cfg.acks,
		Workers:       cfg.workers,
		TotalMessages: msgs,
		TotalBytes:    bytes,
		ElapsedSec:    sec,
		MsgsPerSec:    float64(msgs) / sec,
		MBPerSec:      (float64(bytes) / (1024 * 1024)) / sec,
		P50Ms:         p50,
		P99Ms:         p99,
		P999Ms:        p999,
		MaxMs:         maxV,
	}
}

func computeQuantiles(lats []int64) (p50, p99, p999, maxMs float64) {
	if len(lats) == 0 {
		return 0, 0, 0, 0
	}
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	pick := func(q float64) float64 {
		idx := int(math.Ceil(q*float64(len(lats)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(lats) {
			idx = len(lats) - 1
		}
		return float64(lats[idx]) / 1e6
	}
	return pick(0.50), pick(0.99), pick(0.999), float64(lats[len(lats)-1]) / 1e6
}
