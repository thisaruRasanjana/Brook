package log_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/brook/internal/batch"
	"github.com/brook/internal/log"
)

func makeBatch(t testing.TB, count int, ts int64, payloadSize int) []byte {
	t.Helper()
	recs := make([]batch.Record, count)
	for i := 0; i < count; i++ {
		val := make([]byte, payloadSize)
		for j := range val {
			val[j] = byte('a' + (i+j)%26)
		}
		recs[i] = batch.Record{
			OffsetDelta:    int32(i),
			TimestampDelta: int64(i),
			Key:            []byte(fmt.Sprintf("k-%d", i)),
			Value:          val,
		}
	}
	b := &batch.Batch{
		BaseTimestamp: ts,
		MaxTimestamp:  ts + int64(count-1),
		ProducerID:    -1,
		ProducerEpoch: -1,
		BaseSequence:  -1,
		Records:       recs,
	}
	raw, err := batch.Encode(b)
	if err != nil {
		t.Fatalf("batch.Encode failed: %v", err)
	}
	return raw
}

func TestEmptyLogBoundaries(t *testing.T) {
	dir := t.TempDir()
	l, err := log.Open(dir, log.DefaultConfig())
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer l.Close()

	if l.LogStartOffset() != 0 || l.LEO() != 0 || l.SegmentCount() != 1 {
		t.Fatalf("unexpected empty log state: start=%d leo=%d segs=%d", l.LogStartOffset(), l.LEO(), l.SegmentCount())
	}

	res, err := l.Read(0, 1024)
	if err != nil {
		t.Fatalf("Read(0) failed: %v", err)
	}
	if len(res.Batches) != 0 || res.NextOffset != 0 {
		t.Fatalf("expected empty read at LEO=0, got %+v", res)
	}

	if _, err := l.Read(1, 1024); !errors.Is(err, log.ErrOffsetOutOfRange) {
		t.Fatalf("expected ErrOffsetOutOfRange for offset 1, got %v", err)
	}
	if _, err := l.Read(-1, 1024); !errors.Is(err, log.ErrOffsetOutOfRange) {
		t.Fatalf("expected ErrOffsetOutOfRange for offset -1, got %v", err)
	}
}

func TestAppendReadAcrossSegmentsAndSparseIndex(t *testing.T) {
	dir := t.TempDir()
	cfg := log.DefaultConfig()
	cfg.SegmentBytes = 512
	cfg.IndexIntervalBytes = 128

	l, err := log.Open(dir, cfg)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer l.Close()

	const numBatches = 40
	const recordsPerBatch = 3
	now := time.Now().UnixMilli()

	for i := 0; i < numBatches; i++ {
		raw := makeBatch(t, recordsPerBatch, now+int64(i*10), 24)
		off, err := l.Append(raw)
		if err != nil {
			t.Fatalf("Append %d failed: %v", i, err)
		}
		wantOff := int64(i * recordsPerBatch)
		if off != wantOff {
			t.Fatalf("Append %d assigned %d, want %d", i, off, wantOff)
		}
	}

	if l.SegmentCount() < 5 {
		t.Fatalf("expected multiple segments rolled, got %d", l.SegmentCount())
	}
	if l.LEO() != int64(numBatches*recordsPerBatch) {
		t.Fatalf("expected LEO=%d, got %d", numBatches*recordsPerBatch, l.LEO())
	}

	// Read sequentially from every possible offset, including mid-batch offsets.
	for target := int64(0); target < l.LEO(); target++ {
		res, err := l.Read(target, 1024)
		if err != nil {
			t.Fatalf("Read(%d) failed: %v", target, err)
		}
		if len(res.Batches) == 0 {
			t.Fatalf("Read(%d) returned 0 batches", target)
		}
		firstDecoded, err := batch.Decode(res.Batches[0])
		if err != nil {
			t.Fatalf("Decode first batch at offset %d failed: %v", target, err)
		}
		lastInFirst := firstDecoded.BaseOffset + int64(firstDecoded.LastOffsetDelta)
		if target < firstDecoded.BaseOffset || target > lastInFirst {
			t.Fatalf("Read(%d) returned first batch covering [%d, %d]", target, firstDecoded.BaseOffset, lastInFirst)
		}
	}

	// MaxBytes smaller than a single batch still returns 1 full batch so consumer makes progress.
	res, err := l.Read(0, 1)
	if err != nil {
		t.Fatalf("Read(0, 1) failed: %v", err)
	}
	if len(res.Batches) != 1 {
		t.Fatalf("expected 1 batch when maxBytes=1, got %d", len(res.Batches))
	}
}

func TestTruncate(t *testing.T) {
	dir := t.TempDir()
	cfg := log.DefaultConfig()
	cfg.SegmentBytes = 350
	cfg.IndexIntervalBytes = 64

	l, err := log.Open(dir, cfg)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer l.Close()

	now := time.Now().UnixMilli()
	for i := 0; i < 15; i++ {
		raw := makeBatch(t, 2, now+int64(i), 20)
		if _, err := l.Append(raw); err != nil {
			t.Fatalf("Append %d failed: %v", i, err)
		}
	}
	// LEO is 30, batches start at even offsets 0, 2, 4, ..., 28.
	if err := l.Truncate(30); err != nil {
		t.Fatalf("Truncate(LEO) failed: %v", err)
	}
	if err := l.Truncate(31); !errors.Is(err, log.ErrOffsetOutOfRange) {
		t.Fatalf("expected ErrOffsetOutOfRange for > LEO, got %v", err)
	}
	if err := l.Truncate(15); !errors.Is(err, log.ErrInvalidTruncateOffset) {
		t.Fatalf("expected ErrInvalidTruncateOffset for mid-batch offset 15, got %v", err)
	}

	// Truncate to batch boundary 16.
	if err := l.Truncate(16); err != nil {
		t.Fatalf("Truncate(16) failed: %v", err)
	}
	if l.LEO() != 16 {
		t.Fatalf("expected LEO=16 after truncate, got %d", l.LEO())
	}
	if _, err := l.Read(16, 1024); err != nil {
		t.Fatalf("Read(16) at LEO failed: %v", err)
	}
	res, err := l.Read(14, 1024)
	if err != nil || len(res.Batches) != 1 || res.NextOffset != 16 {
		t.Fatalf("unexpected Read(14) after truncate: res=%+v err=%v", res, err)
	}

	// Append again from truncated LEO.
	newOff, err := l.Append(makeBatch(t, 2, now+100, 20))
	if err != nil {
		t.Fatalf("Append after truncate failed: %v", err)
	}
	if newOff != 16 || l.LEO() != 18 {
		t.Fatalf("expected assigned=16 LEO=18, got assigned=%d LEO=%d", newOff, l.LEO())
	}

	// Truncate all the way back to 0.
	if err := l.Truncate(0); err != nil {
		t.Fatalf("Truncate(0) failed: %v", err)
	}
	if l.LEO() != 0 || l.SegmentCount() != 1 {
		t.Fatalf("expected LEO=0 SegmentCount=1, got %d %d", l.LEO(), l.SegmentCount())
	}
}

func TestRetentionDeleteOldSegments(t *testing.T) {
	t.Run("size retention", func(t *testing.T) {
		dir := t.TempDir()
		cfg := log.DefaultConfig()
		cfg.SegmentBytes = 250
		cfg.RetentionBytes = 400
		cfg.RetentionMs = 0

		l, err := log.Open(dir, cfg)
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		defer l.Close()

		now := time.Now().UnixMilli()
		for i := 0; i < 12; i++ {
			if _, err := l.Append(makeBatch(t, 1, now, 80)); err != nil {
				t.Fatalf("Append %d failed: %v", i, err)
			}
		}

		if l.SegmentCount() < 4 {
			t.Fatalf("expected >=4 segments, got %d", l.SegmentCount())
		}

		deleted, err := l.DeleteOldSegments()
		if err != nil {
			t.Fatalf("DeleteOldSegments failed: %v", err)
		}
		if deleted == 0 {
			t.Fatalf("expected at least 1 segment deleted")
		}
		if l.LogStartOffset() == 0 {
			t.Fatalf("expected LogStartOffset to advance past 0")
		}
		if _, err := l.Read(0, 1024); !errors.Is(err, log.ErrOffsetOutOfRange) {
			t.Fatalf("expected ErrOffsetOutOfRange for pruned offset 0, got %v", err)
		}
		// Active segment is never deleted even if RetentionBytes is tiny.
		if l.SegmentCount() < 1 {
			t.Fatalf("expected active segment preserved")
		}
	})

	t.Run("time retention", func(t *testing.T) {
		dir := t.TempDir()
		cfg := log.DefaultConfig()
		cfg.SegmentBytes = 250
		cfg.RetentionBytes = -1
		cfg.RetentionMs = 1 * time.Hour

		l, err := log.Open(dir, cfg)
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		defer l.Close()

		oldTS := time.Now().Add(-3 * time.Hour).UnixMilli()
		freshTS := time.Now().UnixMilli()

		// Write old segment, then roll.
		if _, err := l.Append(makeBatch(t, 2, oldTS, 40)); err != nil {
			t.Fatalf("Append old failed: %v", err)
		}
		if err := l.Roll(); err != nil {
			t.Fatalf("Roll failed: %v", err)
		}
		if _, err := l.Append(makeBatch(t, 2, freshTS, 40)); err != nil {
			t.Fatalf("Append fresh failed: %v", err)
		}

		deleted, err := l.DeleteOldSegments()
		if err != nil {
			t.Fatalf("DeleteOldSegments failed: %v", err)
		}
		if deleted != 1 || l.LogStartOffset() != 2 || l.SegmentCount() != 1 {
			t.Fatalf("expected 1 deleted, start=2, segs=1; got deleted=%d start=%d segs=%d",
				deleted, l.LogStartOffset(), l.SegmentCount())
		}
	})
}

func TestSyncModesAndConcurrency(t *testing.T) {
	for _, mode := range []log.SyncMode{log.SyncOS, log.SyncInterval, log.SyncAlways} {
		t.Run(string(mode), func(t *testing.T) {
			dir := t.TempDir()
			cfg := log.DefaultConfig()
			cfg.SegmentBytes = 512
			cfg.SyncMode = mode
			cfg.SyncInterval = 10 * time.Millisecond

			l, err := log.Open(dir, cfg)
			if err != nil {
				t.Fatalf("Open failed: %v", err)
			}

			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				now := time.Now().UnixMilli()
				for i := 0; i < 30; i++ {
					if _, err := l.Append(makeBatch(t, 1, now+int64(i), 16)); err != nil {
						t.Errorf("concurrent Append failed: %v", err)
						return
					}
				}
			}()

			for r := 0; r < 4; r++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < 50; i++ {
						leo := l.LEO()
						if leo > 0 {
							if _, err := l.Read(0, 256); err != nil {
								t.Errorf("concurrent Read failed: %v", err)
								return
							}
						}
						time.Sleep(time.Millisecond)
					}
				}()
			}

			wg.Wait()
			if err := l.Close(); err != nil {
				t.Fatalf("Close failed: %v", err)
			}
			// Idempotent close check.
			if err := l.Close(); err != nil {
				t.Fatalf("second Close failed: %v", err)
			}
			// Operations after Close must return ErrClosed.
			if _, err := l.Read(0, 64); !errors.Is(err, log.ErrClosed) {
				t.Fatalf("expected ErrClosed after Close, got %v", err)
			}
		})
	}
}

func TestLeaderEpochPersistenceAndTruncate(t *testing.T) {
	dir := t.TempDir()
	cfg := log.DefaultConfig()
	l, err := log.Open(dir, cfg)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	if err := l.RecordLeaderEpoch(1, 0); err != nil {
		t.Fatalf("RecordLeaderEpoch(1, 0) failed: %v", err)
	}
	if _, err := l.AppendWithEpoch(makeBatch(t, 3, 1000, 10), 1); err != nil {
		t.Fatalf("Append epoch 1 failed: %v", err)
	}
	if err := l.RecordLeaderEpoch(2, 3); err != nil {
		t.Fatalf("RecordLeaderEpoch(2, 3) failed: %v", err)
	}
	if _, err := l.AppendWithEpoch(makeBatch(t, 2, 1001, 10), 2); err != nil {
		t.Fatalf("Append epoch 2 failed: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	reopened, err := log.Open(dir, cfg)
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer reopened.Close()

	epochs := reopened.LeaderEpochs()
	if len(epochs) != 2 || epochs[0].Epoch != 1 || epochs[1].Epoch != 2 || epochs[1].StartOffset != 3 {
		t.Fatalf("unexpected leader epochs after reopen: %+v", epochs)
	}

	if err := reopened.Truncate(3); err != nil {
		t.Fatalf("Truncate(3) failed: %v", err)
	}
	epochs = reopened.LeaderEpochs()
	if len(epochs) != 1 || epochs[0].Epoch != 1 {
		t.Fatalf("expected epoch 2 pruned on truncate(3), got %+v", epochs)
	}

	if err := reopened.RecordLeaderEpoch(3, 3); err != nil {
		t.Fatalf("RecordLeaderEpoch(3, 3) failed: %v", err)
	}
	if _, err := reopened.AppendWithEpoch(makeBatch(t, 4, 1002, 10), 3); err != nil {
		t.Fatalf("Append epoch 3 failed: %v", err)
	}

	if ep, endOff := reopened.EndOffsetForEpoch(1); ep != 1 || endOff != 3 {
		t.Fatalf("EndOffsetForEpoch(1): got (%d, %d), want (1, 3)", ep, endOff)
	}
	if ep, endOff := reopened.EndOffsetForEpoch(2); ep != 1 || endOff != 3 {
		t.Fatalf("EndOffsetForEpoch(2 gap): got (%d, %d), want (1, 3)", ep, endOff)
	}
	if ep, endOff := reopened.EndOffsetForEpoch(3); ep != 3 || endOff != 7 {
		t.Fatalf("EndOffsetForEpoch(3): got (%d, %d), want (3, 7)", ep, endOff)
	}
	if ep, endOff := reopened.EndOffsetForEpoch(0); ep != -1 || endOff != 0 {
		t.Fatalf("EndOffsetForEpoch(0): got (%d, %d), want (-1, 0)", ep, endOff)
	}
}
