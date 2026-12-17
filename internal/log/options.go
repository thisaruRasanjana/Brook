// Package log implements the commit log storage engine, including segments, sparse indexing, recovery, and retention.
package log

import (
	"errors"
	"fmt"
	"math"
	"time"
)

// SyncMode controls how aggressively appended batches are flushed to stable storage.
type SyncMode string

const (
	// SyncOS relies on the OS page cache without explicit fsync on append.
	SyncOS SyncMode = "os"
	// SyncInterval calls fsync periodically on a background interval.
	SyncInterval SyncMode = "interval"
	// SyncAlways calls fsync on every Append.
	SyncAlways SyncMode = "always"
)

// Config configures a partition Log instance.
type Config struct {
	SegmentBytes       int64
	SegmentMs          time.Duration
	IndexIntervalBytes int64
	RetentionBytes     int64
	RetentionMs        time.Duration
	MaxBatchBytes      int64
	SyncMode           SyncMode
	SyncInterval       time.Duration
	OnSync             func(time.Duration)
}

// DefaultConfig returns the default partition log configuration.
func DefaultConfig() Config {
	return Config{
		SegmentBytes:       64 * 1024 * 1024, // 64 MiB
		SegmentMs:          7 * 24 * time.Hour,
		IndexIntervalBytes: 4096, // 4 KiB
		RetentionBytes:     -1,   // unlimited by default
		RetentionMs:        7 * 24 * time.Hour,
		MaxBatchBytes:      1 * 1024 * 1024, // 1 MiB
		SyncMode:           SyncOS,
		SyncInterval:       1000 * time.Millisecond,
	}
}

// Validate checks Config fields for invalid values.
func (c Config) Validate() error {
	if c.SegmentBytes <= 0 || c.SegmentBytes > math.MaxUint32 {
		return fmt.Errorf("log: SegmentBytes must be in (0, %d], got %d", math.MaxUint32, c.SegmentBytes)
	}
	if c.IndexIntervalBytes <= 0 {
		return fmt.Errorf("log: IndexIntervalBytes must be > 0, got %d", c.IndexIntervalBytes)
	}
	if c.MaxBatchBytes <= 0 {
		return fmt.Errorf("log: MaxBatchBytes must be > 0, got %d", c.MaxBatchBytes)
	}
	switch c.SyncMode {
	case SyncOS, SyncAlways:
	case SyncInterval:
		if c.SyncInterval <= 0 {
			return fmt.Errorf("log: SyncInterval must be > 0 for sync=interval, got %v", c.SyncInterval)
		}
	default:
		return fmt.Errorf("log: unknown SyncMode %q", c.SyncMode)
	}
	return nil
}

var (
	// ErrOffsetOutOfRange indicates a requested offset is below LogStartOffset or above LEO.
	ErrOffsetOutOfRange = errors.New("log: offset out of range")
	// ErrInvalidTruncateOffset indicates Truncate was called with an offset inside a multi-record batch.
	ErrInvalidTruncateOffset = errors.New("log: truncate offset falls inside a batch")
	// ErrBatchTooLarge indicates an appended batch exceeds Config.MaxBatchBytes.
	ErrBatchTooLarge = errors.New("log: batch exceeds MaxBatchBytes")
	// ErrClosed indicates an operation was attempted on a closed Log.
	ErrClosed = errors.New("log: closed")
)
