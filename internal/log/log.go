package log

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/brook/internal/batch"
)

// ReadResult holds raw batches read from a single segment along with file-range metadata.
type ReadResult struct {
	Batches     [][]byte
	NextOffset  int64
	Segment     string
	StartPos    int64
	TotalBytes  int64
	RecordCount int64
}

// ReadRangeResult describes a contiguous file slice of complete RecordBatches without
// loading batch payloads into memory.
type ReadRangeResult struct {
	NextOffset  int64
	Segment     string
	StartPos    int64
	TotalBytes  int64
	RecordCount int64
}

// Log is a single-partition, segmented append-only commit log.
// It is safe for concurrent reads and serialized writes.
type Log struct {
	mu             sync.RWMutex
	dir            string
	cfg            Config
	segments       []*segment
	logStartOffset int64
	leo            int64
	leaderEpochs   []EpochEntry
	writeBuf       []byte

	closed   bool
	stopCh   chan struct{}
	tickerWg sync.WaitGroup
}

// Open opens or recovers a partition log in dir using cfg.
func Open(dir string, cfg Config) (*Log, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("log: create dir %s: %w", dir, err)
	}

	segments, startOff, leo, err := recoverLog(dir, cfg)
	if err != nil {
		return nil, err
	}

	epochs, _, epErr := readLeaderEpochCheckpoint(filepath.Join(dir, leaderEpochFile))
	if epErr != nil {
		epochs = nil
	}

	l := &Log{
		dir:            dir,
		cfg:            cfg,
		segments:       segments,
		logStartOffset: startOff,
		leo:            leo,
		leaderEpochs:   epochs,
	}

	if cfg.SyncMode == SyncInterval {
		l.stopCh = make(chan struct{})
		l.tickerWg.Add(1)
		go l.syncLoop(cfg.SyncInterval)
	}

	return l, nil
}

func (l *Log) syncLoop(interval time.Duration) {
	defer l.tickerWg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			_ = l.Sync()
		case <-l.stopCh:
			return
		}
	}
}

// Dir returns the partition directory path.
func (l *Log) Dir() string {
	return l.dir
}

// LogStartOffset returns the lowest offset currently retained in the log.
func (l *Log) LogStartOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.logStartOffset
}

// LEO returns the Log End Offset (the next offset that will be assigned on Append).
func (l *Log) LEO() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.leo
}

// SegmentCount returns the number of segments currently open in the log.
func (l *Log) SegmentCount() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.segments)
}

// Append validates rawBatch, assigns the next sequential BaseOffset, and appends it to the log.
// The caller's rawBatch slice is not mutated.
func (l *Log) Append(rawBatch []byte) (int64, error) {
	return l.AppendWithEpoch(rawBatch, 0)
}

// AppendWithEpoch validates rawBatch, stamps the assigned BaseOffset and leaderEpoch,
// and appends it to the active segment.
func (l *Log) AppendWithEpoch(rawBatch []byte, leaderEpoch int32) (int64, error) {
	if int64(len(rawBatch)) > l.cfg.MaxBatchBytes {
		return 0, fmt.Errorf("%w: %d > %d", ErrBatchTooLarge, len(rawBatch), l.cfg.MaxBatchBytes)
	}
	if err := batch.Validate(rawBatch); err != nil {
		return 0, err
	}
	hdr, err := batch.ParseHeader(rawBatch)
	if err != nil {
		return 0, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return 0, ErrClosed
	}

	active := l.activeSegment()
	if l.shouldRoll(active, int64(len(rawBatch))) {
		if err := l.rollLocked(); err != nil {
			return 0, err
		}
		active = l.activeSegment()
	}

	assignedOffset := l.leo
	l.writeBuf = append(l.writeBuf[:0], rawBatch...)
	if err := batch.Stamp(l.writeBuf, assignedOffset, leaderEpoch); err != nil {
		return 0, err
	}
	hdr.BaseOffset = assignedOffset
	hdr.PartitionLeaderEpoch = leaderEpoch

	if err := active.appendBatch(l.writeBuf, hdr, l.cfg.IndexIntervalBytes); err != nil {
		return 0, err
	}

	l.leo = hdr.NextOffset()

	if l.cfg.SyncMode == SyncAlways {
		syncStart := time.Now()
		if err := active.sync(); err != nil {
			return 0, err
		}
		if err := writeOffsetCheckpoint(filepath.Join(l.dir, recoveryPointFile), l.leo); err != nil {
			return 0, err
		}
		if l.cfg.OnSync != nil {
			l.cfg.OnSync(time.Since(syncStart))
		}
	}

	return assignedOffset, nil
}

func (l *Log) shouldRoll(active *segment, incomingBytes int64) bool {
	if active.size == 0 {
		return false
	}
	if active.size+incomingBytes > l.cfg.SegmentBytes {
		return true
	}
	if l.cfg.SegmentMs > 0 && time.Since(active.createdAt) >= l.cfg.SegmentMs {
		return true
	}
	return false
}

// Read returns complete RecordBatches starting at or containing offset, up to maxBytes.
// If offset equals LEO, an empty ReadResult is returned with NextOffset == LEO.
func (l *Log) Read(offset int64, maxBytes int) (*ReadResult, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if l.closed {
		return nil, ErrClosed
	}
	if offset < l.logStartOffset || offset > l.leo {
		return nil, fmt.Errorf("%w: requested %d outside [%d, %d]", ErrOffsetOutOfRange, offset, l.logStartOffset, l.leo)
	}
	if offset == l.leo {
		return &ReadResult{NextOffset: l.leo}, nil
	}

	seg := l.findSegment(offset)
	if seg == nil {
		return nil, fmt.Errorf("%w: no segment for offset %d", ErrOffsetOutOfRange, offset)
	}

	maxReadPos := seg.size
	startPos, err := seg.findStartPosition(offset, maxReadPos)
	if err != nil {
		return nil, err
	}

	batches, totalBytes, nextOffset, err := seg.readBatches(startPos, maxBytes, maxReadPos)
	if err != nil {
		return nil, err
	}
	var recCount int64
	for _, b := range batches {
		if hdr, hErr := batch.ParseHeader(b); hErr == nil {
			recCount += int64(hdr.RecordCount)
		}
	}
	if len(batches) == 0 {
		nextOffset = offset
	}

	return &ReadResult{
		Batches:     batches,
		NextOffset:  nextOffset,
		Segment:     seg.logPath,
		StartPos:    startPos,
		TotalBytes:  totalBytes,
		RecordCount: recCount,
	}, nil
}

// ReadRange returns the file range covering complete RecordBatches starting at or containing
// offset, up to maxBytes, without allocating or copying batch payloads.
func (l *Log) ReadRange(offset int64, maxBytes int) (ReadRangeResult, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if l.closed {
		return ReadRangeResult{}, ErrClosed
	}
	if offset < l.logStartOffset || offset > l.leo {
		return ReadRangeResult{}, fmt.Errorf("%w: requested %d outside [%d, %d]", ErrOffsetOutOfRange, offset, l.logStartOffset, l.leo)
	}
	if offset == l.leo {
		return ReadRangeResult{NextOffset: l.leo}, nil
	}

	seg := l.findSegment(offset)
	if seg == nil {
		return ReadRangeResult{}, fmt.Errorf("%w: no segment for offset %d", ErrOffsetOutOfRange, offset)
	}

	maxReadPos := seg.size
	startPos, err := seg.findStartPosition(offset, maxReadPos)
	if err != nil {
		return ReadRangeResult{}, err
	}

	totalBytes, recCount, nextOffset, err := seg.readRange(startPos, maxBytes, maxReadPos)
	if err != nil {
		return ReadRangeResult{}, err
	}
	if totalBytes == 0 {
		nextOffset = offset
	}

	return ReadRangeResult{
		NextOffset:  nextOffset,
		Segment:     seg.logPath,
		StartPos:    startPos,
		TotalBytes:  totalBytes,
		RecordCount: recCount,
	}, nil
}

// Roll seals the active segment and opens a new active segment at LEO.
func (l *Log) Roll() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return ErrClosed
	}
	return l.rollLocked()
}

func (l *Log) rollLocked() error {
	active := l.activeSegment()
	if err := active.seal(); err != nil {
		return err
	}
	nextSeg, err := openSegment(l.dir, l.leo, false)
	if err != nil {
		return err
	}
	l.segments = append(l.segments, nextSeg)
	return nil
}

// Truncate discards all records at and after offset, setting LEO to offset.
// If offset <= LogStartOffset (and >= 0), all segments are removed and a fresh
// segment starting at offset is initialized.
func (l *Log) Truncate(offset int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return ErrClosed
	}
	if offset < 0 || offset > l.leo {
		return fmt.Errorf("%w: truncate %d outside [0, %d]", ErrOffsetOutOfRange, offset, l.leo)
	}
	if offset == l.leo {
		return nil
	}

	if offset <= l.logStartOffset {
		for _, seg := range l.segments {
			if err := seg.removeFiles(); err != nil {
				return err
			}
		}
		fresh, err := openSegment(l.dir, offset, false)
		if err != nil {
			return err
		}
		l.segments = []*segment{fresh}
		l.logStartOffset = offset
		l.leo = offset
		l.truncateEpochsLocked(offset)
		return l.writeCheckpointsLocked()
	}

	// Find the segment that contains offset.
	targetIdx := l.findSegmentIndex(offset)
	if targetIdx < 0 {
		return fmt.Errorf("%w: no segment for truncate offset %d", ErrOffsetOutOfRange, offset)
	}

	targetSeg := l.segments[targetIdx]
	// Check boundary before mutating files so ErrInvalidTruncateOffset leaves state intact.
	pos, maxTS, found, err := targetSeg.findTruncatePosition(offset)
	if err != nil {
		return err
	}
	if !found && offset != targetSeg.nextOffset {
		return fmt.Errorf("%w: offset %d not found in segment %d", ErrOffsetOutOfRange, offset, targetSeg.baseOffset)
	}

	// Remove all segments strictly newer than targetSeg.
	for i := len(l.segments) - 1; i > targetIdx; i-- {
		if err := l.segments[i].removeFiles(); err != nil {
			return err
		}
	}
	l.segments = l.segments[:targetIdx+1]

	if err := targetSeg.unseal(); err != nil {
		return err
	}
	if pos < targetSeg.size {
		if err := targetSeg.logFile.Truncate(pos); err != nil {
			return err
		}
		if err := targetSeg.index.truncateBeforePosition(uint32(pos)); err != nil {
			return err
		}
		targetSeg.size = pos
		targetSeg.maxTimestamp = maxTS
	}
	targetSeg.nextOffset = offset
	if targetSeg.size == 0 {
		targetSeg.bytesSinceLastIndex = 0
	} else {
		lastIdx, ok, err := targetSeg.index.lastEntry()
		if err != nil {
			return err
		}
		if ok {
			targetSeg.bytesSinceLastIndex = targetSeg.size - int64(lastIdx.Position)
		} else {
			targetSeg.bytesSinceLastIndex = targetSeg.size
		}
	}

	l.leo = offset
	l.truncateEpochsLocked(offset)
	return l.writeCheckpointsLocked()
}

// DeleteOldSegments deletes a contiguous prefix of sealed segments that violate
// RetentionMs or RetentionBytes. It never deletes the active segment.
func (l *Log) DeleteOldSegments() (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return 0, ErrClosed
	}
	if len(l.segments) <= 1 {
		return 0, nil
	}

	var totalSize int64
	for _, seg := range l.segments {
		totalSize += seg.size
	}

	now := time.Now()
	deleted := 0
	for i := 0; i < len(l.segments)-1; i++ {
		seg := l.segments[i]

		expiredByTime := false
		if l.cfg.RetentionMs > 0 {
			var segTime time.Time
			if seg.maxTimestamp > 0 {
				segTime = time.UnixMilli(seg.maxTimestamp)
			} else {
				segTime = seg.createdAt
			}
			expiredByTime = now.Sub(segTime) > l.cfg.RetentionMs
		}

		exceedsSize := l.cfg.RetentionBytes >= 0 && totalSize > l.cfg.RetentionBytes
		if !expiredByTime && !exceedsSize {
			break
		}

		totalSize -= seg.size
		if err := seg.removeFiles(); err != nil {
			// Advance slice past any already-removed segments before returning.
			if deleted > 0 {
				l.segments = l.segments[deleted:]
				l.logStartOffset = l.segments[0].baseOffset
				_ = writeOffsetCheckpoint(filepath.Join(l.dir, logStartOffsetFile), l.logStartOffset)
			}
			return deleted, err
		}
		deleted++
	}

	if deleted > 0 {
		l.segments = l.segments[deleted:]
		l.logStartOffset = l.segments[0].baseOffset
		if err := writeOffsetCheckpoint(filepath.Join(l.dir, logStartOffsetFile), l.logStartOffset); err != nil {
			return deleted, err
		}
	}

	return deleted, nil
}

// RecordLeaderEpoch appends or updates the start offset for a leader epoch and persists the checkpoint.
func (l *Log) RecordLeaderEpoch(epoch int32, startOffset int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return ErrClosed
	}
	if n := len(l.leaderEpochs); n > 0 && l.leaderEpochs[n-1].Epoch == epoch {
		return nil
	}
	l.leaderEpochs = append(l.leaderEpochs, EpochEntry{
		Epoch:       epoch,
		StartOffset: startOffset,
	})
	return writeLeaderEpochCheckpoint(filepath.Join(l.dir, leaderEpochFile), l.leaderEpochs)
}

// LeaderEpochs returns a copy of the persisted leader-epoch checkpoint entries.
func (l *Log) LeaderEpochs() []EpochEntry {
	l.mu.RLock()
	defer l.mu.RUnlock()

	out := make([]EpochEntry, len(l.leaderEpochs))
	copy(out, l.leaderEpochs)
	return out
}

// EndOffsetForEpoch resolves the exclusive end offset for leader epoch based on the
// persisted leader-epoch-checkpoint entries. If no epochs are recorded yet, it returns
// (-1, l.LEO()).
func (l *Log) EndOffsetForEpoch(epoch int32) (int32, int64) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if len(l.leaderEpochs) == 0 {
		return -1, l.leo
	}
	for i, e := range l.leaderEpochs {
		if e.Epoch > epoch {
			if i == 0 {
				return -1, e.StartOffset
			}
			return l.leaderEpochs[i-1].Epoch, e.StartOffset
		}
	}
	last := l.leaderEpochs[len(l.leaderEpochs)-1]
	return last.Epoch, l.leo
}

// Sync flushes the active segment and updates the recovery-point checkpoint.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return ErrClosed
	}
	start := time.Now()
	if err := l.activeSegment().sync(); err != nil {
		return err
	}
	if err := writeOffsetCheckpoint(filepath.Join(l.dir, recoveryPointFile), l.leo); err != nil {
		return err
	}
	if l.cfg.OnSync != nil {
		l.cfg.OnSync(time.Since(start))
	}
	return nil
}

// Close stops any background sync goroutine, flushes checkpoints, and closes all segment files.
// Calling Close more than once is a safe no-op.
func (l *Log) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	stopCh := l.stopCh
	l.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
		l.tickerWg.Wait()
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	var firstErr error
	if len(l.segments) > 0 {
		if err := l.activeSegment().sync(); err != nil {
			firstErr = err
		}
	}
	if err := l.writeCheckpointsLocked(); err != nil && firstErr == nil {
		firstErr = err
	}
	for _, seg := range l.segments {
		if err := seg.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (l *Log) activeSegment() *segment {
	return l.segments[len(l.segments)-1]
}

func (l *Log) findSegmentIndex(offset int64) int {
	// Find largest index i where segments[i].baseOffset <= offset.
	i := sort.Search(len(l.segments), func(i int) bool {
		return l.segments[i].baseOffset > offset
	})
	return i - 1
}

func (l *Log) findSegment(offset int64) *segment {
	idx := l.findSegmentIndex(offset)
	if idx < 0 {
		return nil
	}
	return l.segments[idx]
}

func (l *Log) truncateEpochsLocked(offset int64) {
	keep := len(l.leaderEpochs)
	for i := len(l.leaderEpochs) - 1; i >= 0; i-- {
		if l.leaderEpochs[i].StartOffset >= offset {
			keep = i
		} else {
			break
		}
	}
	if keep < len(l.leaderEpochs) {
		l.leaderEpochs = l.leaderEpochs[:keep]
	}
}

func (l *Log) writeCheckpointsLocked() error {
	if err := writeOffsetCheckpoint(filepath.Join(l.dir, logStartOffsetFile), l.logStartOffset); err != nil {
		return err
	}
	if err := writeOffsetCheckpoint(filepath.Join(l.dir, recoveryPointFile), l.leo); err != nil {
		return err
	}
	if len(l.leaderEpochs) > 0 {
		if err := writeLeaderEpochCheckpoint(filepath.Join(l.dir, leaderEpochFile), l.leaderEpochs); err != nil {
			return err
		}
	}
	return nil
}
