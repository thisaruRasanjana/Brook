package log

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"github.com/brook/internal/batch"
)

func recoverLog(dir string, cfg Config) (segments []*segment, logStartOffset int64, leo int64, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, 0, 0, err
	}

	var baseOffsets []int64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if off, ok := parseSegmentLogName(entry.Name()); ok {
			baseOffsets = append(baseOffsets, off)
		}
	}
	sort.Slice(baseOffsets, func(i, j int) bool { return baseOffsets[i] < baseOffsets[j] })

	if len(baseOffsets) == 0 {
		startOff := int64(0)
		if cp, ok, cpErr := readOffsetCheckpoint(filepath.Join(dir, logStartOffsetFile)); cpErr == nil && ok && cp >= 0 {
			startOff = cp
		}
		seg, err := openSegment(dir, startOff, false)
		if err != nil {
			return nil, 0, 0, err
		}
		return []*segment{seg}, startOff, startOff, nil
	}

	logStartOffset = baseOffsets[0]

	recoveryPoint, hasRecoveryPoint, cpErr := readOffsetCheckpoint(filepath.Join(dir, recoveryPointFile))
	if cpErr != nil {
		hasRecoveryPoint = false
		recoveryPoint = 0
	}

	segments = make([]*segment, 0, len(baseOffsets))
	closeAll := func() {
		for _, s := range segments {
			_ = s.close()
		}
	}

	for i, baseOff := range baseOffsets {
		isLast := i == len(baseOffsets)-1
		var nextSegBase int64
		hasNextSeg := !isLast
		if hasNextSeg {
			nextSegBase = baseOffsets[i+1]
		}

		// Determine if we can fast-open a sealed segment before the recovery point.
		canFastOpen := !isLast && hasRecoveryPoint && nextSegBase <= recoveryPoint
		var seg *segment
		if canFastOpen {
			seg, err = tryFastOpenSealedSegment(dir, baseOff, nextSegBase)
			if err == nil {
				segments = append(segments, seg)
				continue
			}
			// Fall back to full CRC scan & index rebuild if fast-open finds any issue.
		}

		seg, err = recoverSegment(dir, baseOff, isLast, cfg.IndexIntervalBytes)
		if err != nil {
			closeAll()
			return nil, 0, 0, err
		}
		segments = append(segments, seg)
	}

	last := segments[len(segments)-1]
	leo = last.nextOffset

	if err := writeOffsetCheckpoint(filepath.Join(dir, logStartOffsetFile), logStartOffset); err != nil {
		closeAll()
		return nil, 0, 0, err
	}
	if err := writeOffsetCheckpoint(filepath.Join(dir, recoveryPointFile), leo); err != nil {
		closeAll()
		return nil, 0, 0, err
	}

	return segments, logStartOffset, leo, nil
}

func tryFastOpenSealedSegment(dir string, baseOffset, expectedNextOffset int64) (*segment, error) {
	seg, err := openSegment(dir, baseOffset, true)
	if err != nil {
		return nil, err
	}
	if seg.size == 0 {
		seg.nextOffset = expectedNextOffset
		return seg, nil
	}
	if seg.index.len() == 0 {
		_ = seg.close()
		return nil, errCorruptIndex
	}
	lastIdx, ok, err := seg.index.lastEntry()
	if err != nil || !ok || int64(lastIdx.Position) >= seg.size {
		_ = seg.close()
		return nil, errCorruptIndex
	}

	pos := int64(lastIdx.Position)
	var maxTS int64
	nextOff := baseOffset
	var hdrBuf [batch.HeaderSize]byte
	for pos < seg.size {
		if pos+batch.HeaderSize > seg.size {
			_ = seg.close()
			return nil, batch.ErrBatchTooShort
		}
		if _, err := seg.logFile.ReadAt(hdrBuf[:], pos); err != nil {
			_ = seg.close()
			return nil, err
		}
		hdr, err := batch.ParseHeader(hdrBuf[:])
		if err != nil {
			_ = seg.close()
			return nil, err
		}
		total := int64(hdr.TotalSize())
		if pos+total > seg.size {
			_ = seg.close()
			return nil, batch.ErrInvalidBatchLength
		}
		if hdr.MaxTimestamp > maxTS {
			maxTS = hdr.MaxTimestamp
		}
		nextOff = hdr.NextOffset()
		pos += total
	}
	if nextOff != expectedNextOffset {
		_ = seg.close()
		return nil, fmt.Errorf("log: segment %d ends at %d, expected %d", baseOffset, nextOff, expectedNextOffset)
	}
	seg.nextOffset = nextOff
	seg.maxTimestamp = maxTS
	return seg, nil
}

func recoverSegment(dir string, baseOffset int64, active bool, indexIntervalBytes int64) (*segment, error) {
	logPath := segmentLogPath(dir, baseOffset)
	idxPath := segmentIndexPath(dir, baseOffset)

	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	info, err := logFile.Stat()
	if err != nil {
		_ = logFile.Close()
		return nil, err
	}
	fileSize := info.Size()

	var (
		pos                 int64
		validBytes          int64
		expectedNext        = baseOffset
		maxTS               int64
		bytesSinceLastIndex int64
		entries             []indexEntry
		hdrBuf              [batch.HeaderSize]byte
	)

	for pos+batch.HeaderSize <= fileSize {
		n, err := logFile.ReadAt(hdrBuf[:], pos)
		if err != nil && err != io.EOF {
			_ = logFile.Close()
			return nil, err
		}
		if n < batch.HeaderSize {
			break
		}

		hdr, err := batch.ParseHeader(hdrBuf[:])
		if err != nil {
			break
		}
		total := int64(hdr.TotalSize())
		if total < batch.HeaderSize || pos+total > fileSize {
			break
		}

		frame := make([]byte, total)
		n, err = logFile.ReadAt(frame, pos)
		if err != nil && err != io.EOF {
			_ = logFile.Close()
			return nil, err
		}
		if int64(n) < total {
			break
		}

		if err := batch.Validate(frame); err != nil {
			break
		}
		if hdr.BaseOffset != expectedNext {
			break
		}

		if len(entries) == 0 || bytesSinceLastIndex >= indexIntervalBytes {
			entries = append(entries, indexEntry{
				RelativeOffset: uint32(hdr.BaseOffset - baseOffset),
				Position:       uint32(pos),
			})
			bytesSinceLastIndex = total
		} else {
			bytesSinceLastIndex += total
		}

		if hdr.MaxTimestamp > maxTS {
			maxTS = hdr.MaxTimestamp
		}
		expectedNext = hdr.NextOffset()
		validBytes = pos + total
		pos = validBytes
	}

	if validBytes < fileSize {
		if err := logFile.Truncate(validBytes); err != nil {
			_ = logFile.Close()
			return nil, err
		}
		if err := logFile.Sync(); err != nil {
			_ = logFile.Close()
			return nil, err
		}
	}

	if err := rewriteIndexFile(idxPath, entries); err != nil {
		_ = logFile.Close()
		return nil, err
	}

	if err := logFile.Close(); err != nil {
		return nil, err
	}

	seg, err := openSegment(dir, baseOffset, !active)
	if err != nil {
		return nil, err
	}
	seg.size = validBytes
	seg.nextOffset = expectedNext
	seg.maxTimestamp = maxTS
	seg.bytesSinceLastIndex = bytesSinceLastIndex
	return seg, nil
}

func rewriteIndexFile(path string, entries []indexEntry) error {
	buf := make([]byte, len(entries)*indexEntrySize)
	for i, e := range entries {
		off := i * indexEntrySize
		binary.BigEndian.PutUint32(buf[off:off+4], e.RelativeOffset)
		binary.BigEndian.PutUint32(buf[off+4:off+8], e.Position)
	}
	return writeFileAtomic(path, buf)
}
