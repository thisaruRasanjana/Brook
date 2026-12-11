package log_test

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/brook/internal/batch"
	"github.com/brook/internal/log"
)

type modelBatch struct {
	baseOffset int64
	lastOffset int64
	raw        []byte
}

type logModel struct {
	startOffset int64
	leo         int64
	batches     []modelBatch
}

func (m *logModel) appendBatch(raw []byte) {
	hdr, _ := batch.ParseHeader(raw)
	stamped := append([]byte(nil), raw...)
	_ = batch.Stamp(stamped, m.leo, 0)
	base := m.leo
	last := base + int64(hdr.LastOffsetDelta)
	m.batches = append(m.batches, modelBatch{
		baseOffset: base,
		lastOffset: last,
		raw:        stamped,
	})
	m.leo = last + 1
}

func (m *logModel) truncate(off int64) {
	if off <= m.startOffset {
		m.batches = nil
		m.startOffset = off
		m.leo = off
		return
	}
	keep := len(m.batches)
	for i := len(m.batches) - 1; i >= 0; i-- {
		if m.batches[i].baseOffset >= off {
			keep = i
		} else {
			break
		}
	}
	m.batches = m.batches[:keep]
	m.leo = off
}

func (m *logModel) advanceStart(newStart int64) {
	m.startOffset = newStart
	keep := 0
	for keep < len(m.batches) && m.batches[keep].baseOffset < newStart {
		keep++
	}
	m.batches = m.batches[keep:]
}

func (m *logModel) expectedFrom(offset int64) [][]byte {
	var out [][]byte
	for _, b := range m.batches {
		if b.lastOffset >= offset {
			out = append(out, b.raw)
		}
	}
	return out
}

func TestLogPropertyModel(t *testing.T) {
	const seed = 20261211
	rng := rand.New(rand.NewPCG(seed, 42))

	dir := t.TempDir()
	cfg := log.DefaultConfig()
	cfg.SegmentBytes = 400
	cfg.IndexIntervalBytes = 96
	cfg.RetentionBytes = 900
	cfg.RetentionMs = 0

	l, err := log.Open(dir, cfg)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() {
		if l != nil {
			_ = l.Close()
		}
	}()

	m := &logModel{}
	now := time.Now().UnixMilli()

	const steps = 600
	for step := 0; step < steps; step++ {
		op := rng.IntN(100)

		switch {
		case op < 50: // Append (50%)
			recCount := 1 + rng.IntN(5)
			payloadSize := 8 + rng.IntN(48)
			raw := makeBatch(t, recCount, now+int64(step), payloadSize)
			gotOff, err := l.Append(raw)
			if err != nil {
				t.Fatalf("step %d (seed=%d): Append failed: %v", step, seed, err)
			}
			if gotOff != m.leo {
				t.Fatalf("step %d: Append assigned %d, model LEO=%d", step, gotOff, m.leo)
			}
			m.appendBatch(raw)

		case op < 70: // Read and verify full tail from random offset (20%)
			if m.leo > m.startOffset {
				target := m.startOffset + rng.Int64N(m.leo-m.startOffset)
				maxBytes := 1 + rng.IntN(512)
				verifyStreamFrom(t, step, l, m, target, maxBytes)
			}

		case op < 80: // Roll (10%)
			if err := l.Roll(); err != nil {
				t.Fatalf("step %d: Roll failed: %v", step, err)
			}

		case op < 88: // Truncate (8%)
			if len(m.batches) > 0 && rng.IntN(4) == 0 {
				// Pick a multi-record batch and try mid-batch truncate -> must fail cleanly.
				var midOff int64 = -1
				for _, b := range m.batches {
					if b.lastOffset > b.baseOffset {
						midOff = b.baseOffset + 1
						break
					}
				}
				if midOff >= 0 {
					err := l.Truncate(midOff)
					if !errors.Is(err, log.ErrInvalidTruncateOffset) {
						t.Fatalf("step %d: mid-batch Truncate(%d) expected ErrInvalidTruncateOffset, got %v", step, midOff, err)
					}
					break
				}
			}

			var truncOff int64
			if len(m.batches) == 0 || rng.IntN(10) == 0 {
				truncOff = m.startOffset
			} else {
				idx := rng.IntN(len(m.batches))
				truncOff = m.batches[idx].baseOffset
			}
			if err := l.Truncate(truncOff); err != nil {
				t.Fatalf("step %d: Truncate(%d) failed: %v", step, truncOff, err)
			}
			m.truncate(truncOff)

		case op < 94: // DeleteOldSegments (6%)
			prevStart := m.startOffset
			if _, err := l.DeleteOldSegments(); err != nil {
				t.Fatalf("step %d: DeleteOldSegments failed: %v", step, err)
			}
			newStart := l.LogStartOffset()
			if newStart < prevStart || newStart > m.leo {
				t.Fatalf("step %d: invalid newStart %d (prev=%d, leo=%d)", step, newStart, prevStart, m.leo)
			}
			m.advanceStart(newStart)

		default: // Close + Reopen (6%)
			if err := l.Close(); err != nil {
				t.Fatalf("step %d: Close failed: %v", step, err)
			}
			l, err = log.Open(dir, cfg)
			if err != nil {
				t.Fatalf("step %d: Reopen failed: %v", step, err)
			}
		}

		// Invariants checked after every step.
		if l.LEO() != m.leo {
			t.Fatalf("step %d: LEO mismatch log=%d model=%d", step, l.LEO(), m.leo)
		}
		if l.LogStartOffset() != m.startOffset {
			t.Fatalf("step %d: LogStartOffset mismatch log=%d model=%d", step, l.LogStartOffset(), m.startOffset)
		}
	}

	// Final full-log verification from startOffset.
	verifyStreamFrom(t, steps, l, m, m.startOffset, 256)
}

func verifyStreamFrom(t *testing.T, step int, l *log.Log, m *logModel, startOffset int64, maxBytes int) {
	t.Helper()
	var got [][]byte
	cur := startOffset
	for cur < m.leo {
		res, err := l.Read(cur, maxBytes)
		if err != nil {
			t.Fatalf("step %d: Read(%d, %d) failed: %v", step, cur, maxBytes, err)
		}
		if len(res.Batches) == 0 {
			t.Fatalf("step %d: Read(%d, %d) returned 0 batches before LEO=%d", step, cur, maxBytes, m.leo)
		}
		got = append(got, res.Batches...)
		if res.NextOffset <= cur {
			t.Fatalf("step %d: Read did not advance: cur=%d next=%d", step, cur, res.NextOffset)
		}
		cur = res.NextOffset
	}

	want := m.expectedFrom(startOffset)
	if len(got) != len(want) {
		t.Fatalf("step %d: read from %d got %d batches, want %d", step, startOffset, len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("step %d: batch %d mismatch reading from %d", step, i, startOffset)
		}
	}
}
