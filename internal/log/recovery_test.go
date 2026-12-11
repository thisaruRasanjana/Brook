package log_test

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/brook/internal/batch"
	"github.com/brook/internal/log"
)

func findSegmentFiles(t *testing.T, dir string) (logs []string, idxs []string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir failed: %v", err)
	}
	for _, e := range entries {
		name := e.Name()
		if filepath.Ext(name) == ".log" {
			logs = append(logs, filepath.Join(dir, name))
		} else if filepath.Ext(name) == ".index" {
			idxs = append(idxs, filepath.Join(dir, name))
		}
	}
	sort.Strings(logs)
	sort.Strings(idxs)
	return logs, idxs
}

func TestCrashRecoveryTornTailRandomOffsets(t *testing.T) {
	rng := rand.New(rand.NewPCG(999, 1))
	now := time.Now().UnixMilli()

	for trial := 0; trial < 20; trial++ {
		dir := t.TempDir()
		cfg := log.DefaultConfig()
		cfg.SegmentBytes = 512
		cfg.IndexIntervalBytes = 96

		l, err := log.Open(dir, cfg)
		if err != nil {
			t.Fatalf("trial %d: Open failed: %v", trial, err)
		}

		var written [][]byte
		var batchOffsets []int64
		for i := 0; i < 14; i++ {
			raw := makeBatch(t, 2, now+int64(i), 32)
			off, err := l.Append(raw)
			if err != nil {
				t.Fatalf("trial %d: Append failed: %v", trial, err)
			}
			stamped := append([]byte(nil), raw...)
			_ = batch.Stamp(stamped, off, 0)
			written = append(written, stamped)
			batchOffsets = append(batchOffsets, off)
		}
		if err := l.Close(); err != nil {
			t.Fatalf("trial %d: Close failed: %v", trial, err)
		}

		// Corrupt/truncate the tail of the last (active) segment somewhere inside the last batch.
		logs, _ := findSegmentFiles(t, dir)
		lastLog := logs[len(logs)-1]
		info, err := os.Stat(lastLog)
		if err != nil {
			t.Fatalf("Stat failed: %v", err)
		}
		lastBatchLen := int64(len(written[len(written)-1]))
		if info.Size() <= lastBatchLen {
			// Ensure last segment has at least 1 batch before the torn batch in most trials, or handle 0 surviving.
			lastBatchLen = info.Size()
		}
		// Pick a cut point strictly inside the last batch [1 .. lastBatchLen-1] bytes from end.
		cutFromEnd := 1 + rng.Int64N(lastBatchLen-1)
		newSize := info.Size() - cutFromEnd
		if err := os.Truncate(lastLog, newSize); err != nil {
			t.Fatalf("trial %d: Truncate failed: %v", trial, err)
		}

		// Reopen and verify recovery to exact prefix excluding the torn last batch.
		reopened, err := log.Open(dir, cfg)
		if err != nil {
			t.Fatalf("trial %d: recover Open failed: %v", trial, err)
		}

		wantLEO := batchOffsets[len(batchOffsets)-1]
		if reopened.LEO() != wantLEO {
			_ = reopened.Close()
			t.Fatalf("trial %d: expected recovered LEO=%d, got %d", trial, wantLEO, reopened.LEO())
		}

		// Verify all surviving batches read identically and append continues cleanly.
		var cur int64
		var recovered [][]byte
		for cur < reopened.LEO() {
			res, err := reopened.Read(cur, 256)
			if err != nil {
				_ = reopened.Close()
				t.Fatalf("trial %d: Read(%d) failed: %v", trial, cur, err)
			}
			recovered = append(recovered, res.Batches...)
			cur = res.NextOffset
		}
		if len(recovered) != len(written)-1 {
			_ = reopened.Close()
			t.Fatalf("trial %d: recovered %d batches, want %d", trial, len(recovered), len(written)-1)
		}
		for i := range recovered {
			if !bytes.Equal(recovered[i], written[i]) {
				_ = reopened.Close()
				t.Fatalf("trial %d: recovered batch %d mismatch", trial, i)
			}
		}

		nextOff, err := reopened.Append(makeBatch(t, 1, now+500, 16))
		if err != nil || nextOff != wantLEO {
			_ = reopened.Close()
			t.Fatalf("trial %d: post-recovery Append got off=%d err=%v (want %d)", trial, nextOff, err, wantLEO)
		}
		_ = reopened.Close()
	}
}

func TestCrashRecoveryCorruptTailAndMissingIndex(t *testing.T) {
	dir := t.TempDir()
	cfg := log.DefaultConfig()
	cfg.SegmentBytes = 400
	cfg.IndexIntervalBytes = 64

	l, err := log.Open(dir, cfg)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	now := time.Now().UnixMilli()
	var written [][]byte
	for i := 0; i < 10; i++ {
		raw := makeBatch(t, 2, now+int64(i), 30)
		off, err := l.Append(raw)
		if err != nil {
			t.Fatalf("Append %d failed: %v", i, err)
		}
		stamped := append([]byte(nil), raw...)
		_ = batch.Stamp(stamped, off, 0)
		written = append(written, stamped)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	logs, idxs := findSegmentFiles(t, dir)
	if len(logs) < 2 || len(idxs) < 2 {
		t.Fatalf("expected >= 2 segments, got %d logs / %d idxs", len(logs), len(idxs))
	}

	// 1. Delete the first segment's index file and corrupt the second index file.
	if err := os.Remove(idxs[0]); err != nil {
		t.Fatalf("Remove index failed: %v", err)
	}
	if err := os.WriteFile(idxs[len(idxs)-1], []byte{1, 2, 3}, 0o644); err != nil {
		t.Fatalf("Corrupt index failed: %v", err)
	}

	// 2. Flip a byte inside the last batch of the active segment AND append trailing garbage.
	lastLog := logs[len(logs)-1]
	data, err := os.ReadFile(lastLog)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	data[len(data)-3] ^= 0xFF
	data = append(data, []byte("trailing-garbage-bytes")...)
	if err := os.WriteFile(lastLog, data, 0o644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	// Also remove recovery-point-checkpoint so sealed segments are verified too.
	_ = os.Remove(filepath.Join(dir, "recovery-point-checkpoint"))

	reopened, err := log.Open(dir, cfg)
	if err != nil {
		t.Fatalf("recover Open failed: %v", err)
	}
	defer reopened.Close()

	// Expect 9 surviving batches (offsets 0..17, LEO=18).
	if reopened.LEO() != 18 {
		t.Fatalf("expected LEO=18 after corrupt tail truncation, got %d", reopened.LEO())
	}

	// Verify missing index was rebuilt and every offset is readable.
	for off := int64(0); off < reopened.LEO(); off++ {
		res, err := reopened.Read(off, 1024)
		if err != nil || len(res.Batches) == 0 {
			t.Fatalf("Read(%d) after index rebuild failed: res=%+v err=%v", off, res, err)
		}
	}

	// Confirm the rebuilt first index file exists now.
	if _, err := os.Stat(idxs[0]); err != nil {
		t.Fatalf("expected missing index %s to be rebuilt: %v", idxs[0], err)
	}
	_ = fmt.Sprintf("verified %d batches", len(written)-1)
}
