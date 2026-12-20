package raft

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const (
	hardStateFileName = "hard-state.json"
	walFileName       = "raft-wal.bin"
	walMagic          = uint32(0x52414654) // "RAFT"
	walRecordHeader   = 24                 // magic(4) + index(8) + term(8) + dataLen(4)
	walRecordTrailer  = 4                  // crc32c(4)
)

var walCastagnoli = crc32.MakeTable(crc32.Castagnoli)

// MemStorage is an in-memory Storage implementation used for testing and simulation.
type MemStorage struct {
	mu      sync.Mutex
	hs      HardState
	entries []LogEntry
}

// NewMemStorage creates an empty MemStorage.
func NewMemStorage() *MemStorage {
	return &MemStorage{}
}

func (s *MemStorage) Load() (HardState, []LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	cp := make([]LogEntry, len(s.entries))
	for i, e := range s.entries {
		d := make([]byte, len(e.Data))
		copy(d, e.Data)
		cp[i] = LogEntry{Index: e.Index, Term: e.Term, Data: d}
	}
	return s.hs, cp, nil
}

func (s *MemStorage) SaveHardState(hs HardState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hs = hs
	return nil
}

func (s *MemStorage) AppendEntries(entries []LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range entries {
		d := make([]byte, len(e.Data))
		copy(d, e.Data)
		s.entries = append(s.entries, LogEntry{Index: e.Index, Term: e.Term, Data: d})
	}
	return nil
}

func (s *MemStorage) TruncateAndAppend(fromIndex uint64, entries []LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if fromIndex >= 1 && int(fromIndex-1) <= len(s.entries) {
		s.entries = s.entries[:fromIndex-1]
	}
	for _, e := range entries {
		d := make([]byte, len(e.Data))
		copy(d, e.Data)
		s.entries = append(s.entries, LogEntry{Index: e.Index, Term: e.Term, Data: d})
	}
	return nil
}

func (s *MemStorage) Close() error { return nil }

// FileStorage persists Raft HardState atomically and log entries in a CRC-32C protected WAL.
type FileStorage struct {
	mu           sync.Mutex
	dir          string
	walFile      *os.File
	walSize      int64
	entryOffsets []int64 // entryOffsets[i] is byte offset of log index i+1
	closed       bool
}

// OpenFileStorage opens or creates Raft persistence files inside dir.
func OpenFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("raft: create storage dir %s: %w", dir, err)
	}
	walPath := filepath.Join(dir, walFileName)
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("raft: open wal %s: %w", walPath, err)
	}
	return &FileStorage{
		dir:     dir,
		walFile: f,
	}, nil
}

func (s *FileStorage) Load() (HardState, []LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return HardState{}, nil, errors.New("raft: storage closed")
	}

	var hs HardState
	hsPath := filepath.Join(s.dir, hardStateFileName)
	if data, err := os.ReadFile(hsPath); err == nil {
		if err := json.Unmarshal(data, &hs); err != nil {
			return HardState{}, nil, fmt.Errorf("raft: parse %s: %w", hardStateFileName, err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return HardState{}, nil, err
	}

	info, err := s.walFile.Stat()
	if err != nil {
		return HardState{}, nil, err
	}
	fileSize := info.Size()

	var (
		pos     int64
		entries []LogEntry
		offsets []int64
		hdrBuf  [walRecordHeader]byte
	)

	for pos+walRecordHeader+walRecordTrailer <= fileSize {
		n, err := s.walFile.ReadAt(hdrBuf[:], pos)
		if err != nil && err != io.EOF {
			return HardState{}, nil, err
		}
		if n < walRecordHeader {
			break
		}
		magic := binary.BigEndian.Uint32(hdrBuf[0:4])
		if magic != walMagic {
			break
		}
		index := binary.BigEndian.Uint64(hdrBuf[4:12])
		term := binary.BigEndian.Uint64(hdrBuf[12:20])
		dataLen := binary.BigEndian.Uint32(hdrBuf[20:24])

		recSize := int64(walRecordHeader) + int64(dataLen) + walRecordTrailer
		if pos+recSize > fileSize {
			break
		}

		bodyAndCRC := make([]byte, int(dataLen)+walRecordTrailer)
		if _, err := s.walFile.ReadAt(bodyAndCRC, pos+walRecordHeader); err != nil {
			break
		}
		gotCRC := binary.BigEndian.Uint32(bodyAndCRC[dataLen:])

		// Verify CRC over hdrBuf[4:] + payload.
		h := crc32.New(walCastagnoli)
		_, _ = h.Write(hdrBuf[4:])
		_, _ = h.Write(bodyAndCRC[:dataLen])
		if h.Sum32() != gotCRC {
			break
		}

		if index != uint64(len(entries)+1) {
			break
		}

		var data []byte
		if dataLen > 0 {
			data = make([]byte, dataLen)
			copy(data, bodyAndCRC[:dataLen])
		}
		entries = append(entries, LogEntry{Index: index, Term: term, Data: data})
		offsets = append(offsets, pos)
		pos += recSize
	}

	if pos < fileSize {
		if err := s.walFile.Truncate(pos); err != nil {
			return HardState{}, nil, err
		}
		if err := s.walFile.Sync(); err != nil {
			return HardState{}, nil, err
		}
	}

	s.walSize = pos
	s.entryOffsets = offsets
	return hs, entries, nil
}

func (s *FileStorage) SaveHardState(hs HardState) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return errors.New("raft: storage closed")
	}
	data, err := json.Marshal(hs)
	if err != nil {
		return err
	}
	data = append(data, '\n')

	target := filepath.Join(s.dir, hardStateFileName)
	tmp := target + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, target)
}

func (s *FileStorage) AppendEntries(entries []LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return errors.New("raft: storage closed")
	}
	return s.appendLocked(entries)
}

func (s *FileStorage) TruncateAndAppend(fromIndex uint64, entries []LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return errors.New("raft: storage closed")
	}
	if fromIndex >= 1 && int(fromIndex-1) < len(s.entryOffsets) {
		newSize := s.entryOffsets[fromIndex-1]
		if err := s.walFile.Truncate(newSize); err != nil {
			return err
		}
		s.walSize = newSize
		s.entryOffsets = s.entryOffsets[:fromIndex-1]
	}
	if len(entries) > 0 {
		return s.appendLocked(entries)
	}
	return s.walFile.Sync()
}

func (s *FileStorage) appendLocked(entries []LogEntry) error {
	var buf []byte
	pos := s.walSize
	for _, e := range entries {
		s.entryOffsets = append(s.entryOffsets, pos)
		start := len(buf)
		buf = binary.BigEndian.AppendUint32(buf, walMagic)
		buf = binary.BigEndian.AppendUint64(buf, e.Index)
		buf = binary.BigEndian.AppendUint64(buf, e.Term)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(e.Data)))
		buf = append(buf, e.Data...)
		crc := crc32.Checksum(buf[start+4:], walCastagnoli)
		buf = binary.BigEndian.AppendUint32(buf, crc)
		pos += int64(len(buf) - start)
	}

	if _, err := s.walFile.WriteAt(buf, s.walSize); err != nil {
		return err
	}
	s.walSize = pos
	return s.walFile.Sync()
}

func (s *FileStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.walFile != nil {
		return s.walFile.Close()
	}
	return nil
}
