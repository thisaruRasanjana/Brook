package log

import (
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/brook/internal/batch"
)

const (
	logFileSuffix   = ".log"
	indexFileSuffix = ".index"
)

func segmentBaseName(baseOffset int64) string {
	return fmt.Sprintf("%020d", baseOffset)
}

func segmentLogPath(dir string, baseOffset int64) string {
	return filepath.Join(dir, segmentBaseName(baseOffset)+logFileSuffix)
}

func segmentIndexPath(dir string, baseOffset int64) string {
	return filepath.Join(dir, segmentBaseName(baseOffset)+indexFileSuffix)
}

func parseSegmentLogName(name string) (int64, bool) {
	if !strings.HasSuffix(name, logFileSuffix) {
		return 0, false
	}
	stem := strings.TrimSuffix(name, logFileSuffix)
	if len(stem) != 20 {
		return 0, false
	}
	off, err := strconv.ParseInt(stem, 10, 64)
	if err != nil || off < 0 {
		return 0, false
	}
	return off, true
}

type segment struct {
	baseOffset          int64
	nextOffset          int64
	logPath             string
	logFile             *os.File
	index               *segmentIndex
	size                int64
	bytesSinceLastIndex int64
	maxTimestamp        int64
	createdAt           time.Time
	readOnly            bool
}

func openSegment(dir string, baseOffset int64, readOnly bool) (*segment, error) {
	logPath := segmentLogPath(dir, baseOffset)
	idxPath := segmentIndexPath(dir, baseOffset)

	var logFile *os.File
	var err error
	if readOnly {
		logFile, err = os.Open(logPath)
	} else {
		logFile, err = os.OpenFile(logPath, os.O_CREATE|os.O_RDWR, 0o644)
	}
	if err != nil {
		return nil, err
	}

	info, err := logFile.Stat()
	if err != nil {
		_ = logFile.Close()
		return nil, err
	}

	idx, err := openIndex(idxPath, readOnly)
	if err != nil {
		_ = logFile.Close()
		return nil, err
	}

	return &segment{
		baseOffset: baseOffset,
		nextOffset: baseOffset,
		logPath:    logPath,
		logFile:    logFile,
		index:      idx,
		size:       info.Size(),
		createdAt:  info.ModTime(),
		readOnly:   readOnly,
	}, nil
}

func (s *segment) appendBatch(raw []byte, hdr batch.BatchHeader, indexIntervalBytes int64) error {
	if s.readOnly {
		return fmt.Errorf("log: cannot append to read-only segment %s", s.logPath)
	}
	pos := s.size
	if pos > math.MaxUint32 {
		return fmt.Errorf("log: segment size %d exceeds uint32 index limit", pos)
	}
	relOff := hdr.BaseOffset - s.baseOffset
	if relOff < 0 || relOff > math.MaxUint32 {
		return fmt.Errorf("log: relative offset %d out of uint32 range", relOff)
	}

	if _, err := s.logFile.WriteAt(raw, pos); err != nil {
		return err
	}

	if s.index.len() == 0 || s.bytesSinceLastIndex >= indexIntervalBytes {
		if err := s.index.append(uint32(relOff), uint32(pos)); err != nil {
			return err
		}
		s.bytesSinceLastIndex = int64(len(raw))
	} else {
		s.bytesSinceLastIndex += int64(len(raw))
	}

	s.size += int64(len(raw))
	s.nextOffset = hdr.NextOffset()
	if hdr.MaxTimestamp > s.maxTimestamp {
		s.maxTimestamp = hdr.MaxTimestamp
	}
	return nil
}

func (s *segment) findStartPosition(targetOffset int64, maxReadPos int64) (int64, error) {
	if maxReadPos == 0 || targetOffset <= s.baseOffset {
		return 0, nil
	}

	rel := targetOffset - s.baseOffset
	var relU32 uint32
	if rel > math.MaxUint32 {
		relU32 = math.MaxUint32
	} else {
		relU32 = uint32(rel)
	}

	indexedPos, ok, err := s.index.lookup(relU32)
	if err != nil {
		return 0, err
	}

	pos := int64(0)
	if ok {
		pos = int64(indexedPos)
	}

	var hdrBuf [batch.HeaderSize]byte
	for pos+batch.HeaderSize <= maxReadPos {
		if _, err := s.logFile.ReadAt(hdrBuf[:], pos); err != nil {
			return 0, err
		}
		hdr, err := batch.ParseHeader(hdrBuf[:])
		if err != nil {
			return 0, err
		}
		if hdr.LastOffset() >= targetOffset {
			return pos, nil
		}
		total := int64(hdr.TotalSize())
		if total <= 0 {
			return 0, batch.ErrInvalidBatchLength
		}
		pos += total
	}
	return maxReadPos, nil
}

func (s *segment) readBatches(startPos int64, maxBytes int, maxReadPos int64) ([][]byte, int64, int64, error) {
	pos := startPos
	var batches [][]byte
	var totalBytes int64
	nextOffset := s.baseOffset

	var hdrBuf [batch.HeaderSize]byte
	for pos+batch.HeaderSize <= maxReadPos {
		if _, err := s.logFile.ReadAt(hdrBuf[:], pos); err != nil {
			if err == io.EOF {
				break
			}
			return nil, 0, 0, err
		}
		hdr, err := batch.ParseHeader(hdrBuf[:])
		if err != nil {
			return nil, 0, 0, err
		}
		total := int64(hdr.TotalSize())
		if pos+total > maxReadPos {
			break
		}
		if len(batches) > 0 && maxBytes > 0 && totalBytes+total > int64(maxBytes) {
			break
		}

		frame := make([]byte, total)
		if _, err := s.logFile.ReadAt(frame, pos); err != nil {
			return nil, 0, 0, err
		}
		batches = append(batches, frame)
		totalBytes += total
		nextOffset = hdr.NextOffset()
		pos += total

		if maxBytes > 0 && totalBytes >= int64(maxBytes) {
			break
		}
	}

	return batches, totalBytes, nextOffset, nil
}

func (s *segment) readRange(startPos int64, maxBytes int, maxReadPos int64) (totalBytes int64, recordCount int64, nextOffset int64, err error) {
	pos := startPos
	nextOffset = s.baseOffset
	var batchCount int

	var hdrBuf [batch.HeaderSize]byte
	for pos+batch.HeaderSize <= maxReadPos {
		if _, err := s.logFile.ReadAt(hdrBuf[:], pos); err != nil {
			if err == io.EOF {
				break
			}
			return 0, 0, 0, err
		}
		hdr, err := batch.ParseHeader(hdrBuf[:])
		if err != nil {
			return 0, 0, 0, err
		}
		total := int64(hdr.TotalSize())
		if pos+total > maxReadPos {
			break
		}
		if batchCount > 0 && maxBytes > 0 && totalBytes+total > int64(maxBytes) {
			break
		}

		batchCount++
		totalBytes += total
		recordCount += int64(hdr.RecordCount)
		nextOffset = hdr.NextOffset()
		pos += total

		if maxBytes > 0 && totalBytes >= int64(maxBytes) {
			break
		}
	}

	return totalBytes, recordCount, nextOffset, nil
}

func (s *segment) findTruncatePosition(targetOffset int64) (pos int64, maxTS int64, found bool, err error) {
	var hdrBuf [batch.HeaderSize]byte
	for pos+batch.HeaderSize <= s.size {
		if _, err := s.logFile.ReadAt(hdrBuf[:], pos); err != nil {
			return 0, 0, false, err
		}
		hdr, err := batch.ParseHeader(hdrBuf[:])
		if err != nil {
			return 0, 0, false, err
		}
		if hdr.BaseOffset == targetOffset {
			return pos, maxTS, true, nil
		}
		if hdr.BaseOffset < targetOffset && hdr.LastOffset() >= targetOffset {
			return 0, 0, false, ErrInvalidTruncateOffset
		}
		if hdr.BaseOffset > targetOffset {
			return pos, maxTS, true, nil
		}
		if hdr.MaxTimestamp > maxTS {
			maxTS = hdr.MaxTimestamp
		}
		pos += int64(hdr.TotalSize())
	}
	return s.size, maxTS, false, nil
}

func (s *segment) seal() error {
	if s.readOnly {
		return nil
	}
	if err := s.logFile.Sync(); err != nil {
		return err
	}
	if err := s.logFile.Close(); err != nil {
		return err
	}
	f, err := os.Open(s.logPath)
	if err != nil {
		return err
	}
	s.logFile = f
	s.readOnly = true
	return s.index.seal()
}

func (s *segment) unseal() error {
	if !s.readOnly {
		return nil
	}
	if err := s.logFile.Close(); err != nil {
		return err
	}
	f, err := os.OpenFile(s.logPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	s.logFile = f
	s.readOnly = false
	return s.index.unseal()
}

func (s *segment) sync() error {
	if s.readOnly {
		return nil
	}
	if err := s.logFile.Sync(); err != nil {
		return err
	}
	return s.index.sync()
}

func (s *segment) close() error {
	var firstErr error
	if s.logFile != nil {
		if err := s.logFile.Close(); err != nil {
			firstErr = err
		}
		s.logFile = nil
	}
	if s.index != nil {
		if err := s.index.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (s *segment) removeFiles() error {
	idxPath := s.index.path
	_ = s.close()
	var firstErr error
	if err := os.Remove(s.logPath); err != nil && !os.IsNotExist(err) {
		firstErr = err
	}
	if err := os.Remove(idxPath); err != nil && !os.IsNotExist(err) && firstErr == nil {
		firstErr = err
	}
	return firstErr
}
