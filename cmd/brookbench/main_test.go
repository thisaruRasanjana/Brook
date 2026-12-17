package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"os"
	"testing"
	"time"

	"github.com/brook/internal/broker"
	"github.com/brook/internal/metrics"
	"github.com/brook/internal/server"
)

func TestComputeQuantiles(t *testing.T) {
	lats := make([]int64, 1000)
	for i := range lats {
		lats[i] = int64(i+1) * 1_000_000 // 1ms .. 1000ms
	}
	p50, p99, p999, maxMs := computeQuantiles(lats)
	if p50 != 500 || p99 != 990 || p999 != 999 || maxMs != 1000 {
		t.Fatalf("unexpected quantiles: p50=%.1f p99=%.1f p999=%.1f max=%.1f", p50, p99, p999, maxMs)
	}
}

func TestDashboardJSONValid(t *testing.T) {
	data, err := os.ReadFile("../../docs/grafana/brook-dashboard.json")
	if err != nil {
		t.Fatalf("ReadFile dashboard failed: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("dashboard JSON invalid: %v", err)
	}
}

func TestRunBenchmarkProduceAndConsume(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	addr := ln.Addr().String()

	m := metrics.New()
	bCfg := broker.DefaultConfig()
	bCfg.DataDir = t.TempDir()
	bCfg.ListenAddr = addr
	bCfg.Metrics = m
	b, err := broker.Open(bCfg)
	if err != nil {
		_ = ln.Close()
		t.Fatalf("broker.Open failed: %v", err)
	}
	defer b.Close()

	sCfg := server.DefaultConfig()
	sCfg.ListenAddr = addr
	sCfg.Observer = m
	srv := server.New(sCfg, b, slog.New(slog.NewTextHandler(io.Discard, nil)))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	go func() {
		_ = srv.Serve(ctx, ln)
	}()
	defer func() {
		_ = srv.Shutdown(context.Background())
	}()

	pSum, err := runBenchmark(ctx, benchConfig{
		addr:       addr,
		topic:      "bench-test",
		partitions: 2,
		mode:       "produce",
		messages:   500,
		msgSize:    100,
		batchSize:  50,
		acks:       1,
		workers:    2,
		warmup:     100,
	})
	if err != nil {
		t.Fatalf("runProduce failed: %v", err)
	}
	if pSum.TotalMessages < 500 || pSum.MsgsPerSec <= 0 {
		t.Fatalf("unexpected produce summary: %+v", pSum)
	}

	cSum, err := runBenchmark(ctx, benchConfig{
		addr:       addr,
		topic:      "bench-test",
		partitions: 2,
		mode:       "consume",
		messages:   500,
		msgSize:    100,
		batchSize:  50,
		workers:    2,
	})
	if err != nil {
		t.Fatalf("runConsume failed: %v", err)
	}
	if cSum.TotalMessages < 500 || cSum.MsgsPerSec <= 0 {
		t.Fatalf("unexpected consume summary: %+v", cSum)
	}
}
