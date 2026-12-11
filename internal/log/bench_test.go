package log_test

import (
	"testing"
	"time"

	"github.com/brook/internal/log"
)

// BenchmarkLogAppend1M measures appending 1,000,000 records (1,000 batches of 1,000 records)
// per iteration of b.N (use -benchtime=1x or default for repeatable timing).
func BenchmarkLogAppend1M(b *testing.B) {
	const (
		totalRecords    = 1_000_000
		recordsPerBatch = 1_000
		batchesNeeded   = totalRecords / recordsPerBatch
	)
	raw := makeBatch(b, recordsPerBatch, time.Now().UnixMilli(), 64)
	bytesPerRun := int64(len(raw)) * batchesNeeded

	for i := 0; i < b.N; i++ {
		b.StopTimer()
		dir := b.TempDir()
		l, err := log.Open(dir, log.DefaultConfig())
		if err != nil {
			b.Fatalf("Open failed: %v", err)
		}
		b.SetBytes(bytesPerRun)
		b.StartTimer()

		start := time.Now()
		for j := 0; j < batchesNeeded; j++ {
			if _, err := l.Append(raw); err != nil {
				b.Fatalf("Append failed: %v", err)
			}
		}
		elapsed := time.Since(start)

		b.StopTimer()
		b.ReportMetric(float64(totalRecords)/elapsed.Seconds(), "records/s")
		_ = l.Close()
	}
}

// BenchmarkLogRead1M measures sequentially reading 1,000,000 records from a populated log.
func BenchmarkLogRead1M(b *testing.B) {
	const (
		totalRecords    = 1_000_000
		recordsPerBatch = 1_000
		batchesNeeded   = totalRecords / recordsPerBatch
	)
	raw := makeBatch(b, recordsPerBatch, time.Now().UnixMilli(), 64)
	dir := b.TempDir()
	l, err := log.Open(dir, log.DefaultConfig())
	if err != nil {
		b.Fatalf("Open failed: %v", err)
	}
	for j := 0; j < batchesNeeded; j++ {
		if _, err := l.Append(raw); err != nil {
			b.Fatalf("Append setup failed: %v", err)
		}
	}
	if err := l.Sync(); err != nil {
		b.Fatalf("Sync failed: %v", err)
	}
	defer l.Close()

	bytesPerRun := int64(len(raw)) * batchesNeeded
	b.SetBytes(bytesPerRun)
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		start := time.Now()
		var off int64
		for off < totalRecords {
			res, err := l.Read(off, 1024*1024)
			if err != nil {
				b.Fatalf("Read(%d) failed: %v", off, err)
			}
			if len(res.Batches) == 0 {
				b.Fatalf("unexpected empty read at %d", off)
			}
			off = res.NextOffset
		}
		elapsed := time.Since(start)
		b.ReportMetric(float64(totalRecords)/elapsed.Seconds(), "records/s")
	}
}
