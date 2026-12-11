package log

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sort"
)

const indexEntrySize = 8

var errCorruptIndex = errors.New("log: corrupt index file")

type indexEntry struct {
	RelativeOffset uint32
	Position       uint32
}

// segmentIndex stores sparse (relativeOffset, physicalPosition) mappings for one segment.
// Active segments keep entries in memory for zero-I/O lookups; sealed segments use pread (ReadAt).
type segmentIndex struct {
	path     string
	file     *os.File
	readOnly bool
	count    int64
	entries  []indexEntry // populated only when !readOnly
}

func openIndex(path string, readOnly bool) (*segmentIndex, error) {
	if readOnly {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		info, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		if info.Size()%indexEntrySize != 0 {
			_ = f.Close()
			return nil, fmt.Errorf("%w: size %d not divisible by %d", errCorruptIndex, info.Size(), indexEntrySize)
		}
		return &segmentIndex{
			path:     path,
			file:     f,
			readOnly: true,
			count:    info.Size() / indexEntrySize,
		}, nil
	}

	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if info.Size()%indexEntrySize != 0 {
		_ = f.Close()
		return nil, fmt.Errorf("%w: size %d not divisible by %d", errCorruptIndex, info.Size(), indexEntrySize)
	}

	count := info.Size() / indexEntrySize
	entries := make([]indexEntry, count)
	if count > 0 {
		raw := make([]byte, info.Size())
		if _, err := f.ReadAt(raw, 0); err != nil {
			_ = f.Close()
			return nil, err
		}
		for i := int64(0); i < count; i++ {
			off := i * indexEntrySize
			entries[i] = indexEntry{
				RelativeOffset: binary.BigEndian.Uint32(raw[off : off+4]),
				Position:       binary.BigEndian.Uint32(raw[off+4 : off+8]),
			}
		}
	}

	return &segmentIndex{
		path:     path,
		file:     f,
		readOnly: false,
		count:    count,
		entries:  entries,
	}, nil
}

func (idx *segmentIndex) len() int64 {
	return idx.count
}

func (idx *segmentIndex) append(relOffset, position uint32) error {
	if idx.readOnly {
		return errors.New("log: cannot append to read-only index")
	}
	var buf [indexEntrySize]byte
	binary.BigEndian.PutUint32(buf[0:4], relOffset)
	binary.BigEndian.PutUint32(buf[4:8], position)

	if _, err := idx.file.WriteAt(buf[:], idx.count*indexEntrySize); err != nil {
		return err
	}
	idx.entries = append(idx.entries, indexEntry{
		RelativeOffset: relOffset,
		Position:       position,
	})
	idx.count++
	return nil
}

// lookup returns the physical file position of the largest entry with RelativeOffset <= target.
func (idx *segmentIndex) lookup(target uint32) (uint32, bool, error) {
	if idx.count == 0 {
		return 0, false, nil
	}

	if !idx.readOnly {
		// Find first index i where entries[i].RelativeOffset > target; answer is i-1.
		i := sort.Search(len(idx.entries), func(i int) bool {
			return idx.entries[i].RelativeOffset > target
		})
		if i == 0 {
			return 0, false, nil
		}
		return idx.entries[i-1].Position, true, nil
	}

	var readErr error
	n := int(idx.count)
	i := sort.Search(n, func(i int) bool {
		if readErr != nil {
			return false
		}
		e, err := idx.readEntryAt(int64(i))
		if err != nil {
			readErr = err
			return false
		}
		return e.RelativeOffset > target
	})
	if readErr != nil {
		return 0, false, readErr
	}
	if i == 0 {
		return 0, false, nil
	}
	e, err := idx.readEntryAt(int64(i - 1))
	if err != nil {
		return 0, false, err
	}
	return e.Position, true, nil
}

func (idx *segmentIndex) lastEntry() (indexEntry, bool, error) {
	if idx.count == 0 {
		return indexEntry{}, false, nil
	}
	if !idx.readOnly {
		return idx.entries[len(idx.entries)-1], true, nil
	}
	e, err := idx.readEntryAt(idx.count - 1)
	if err != nil {
		return indexEntry{}, false, err
	}
	return e, true, nil
}

func (idx *segmentIndex) readEntryAt(i int64) (indexEntry, error) {
	var buf [indexEntrySize]byte
	if _, err := idx.file.ReadAt(buf[:], i*indexEntrySize); err != nil {
		return indexEntry{}, err
	}
	return indexEntry{
		RelativeOffset: binary.BigEndian.Uint32(buf[0:4]),
		Position:       binary.BigEndian.Uint32(buf[4:8]),
	}, nil
}

func (idx *segmentIndex) truncateBeforePosition(pos uint32) error {
	if idx.readOnly {
		return errors.New("log: cannot truncate read-only index")
	}
	keep := sort.Search(len(idx.entries), func(i int) bool {
		return idx.entries[i].Position >= pos
	})
	idx.entries = idx.entries[:keep]
	idx.count = int64(keep)
	return idx.file.Truncate(idx.count * indexEntrySize)
}

func (idx *segmentIndex) seal() error {
	if idx.readOnly {
		return nil
	}
	if err := idx.file.Sync(); err != nil {
		return err
	}
	if err := idx.file.Close(); err != nil {
		return err
	}
	f, err := os.Open(idx.path)
	if err != nil {
		return err
	}
	idx.file = f
	idx.readOnly = true
	idx.entries = nil
	return nil
}

func (idx *segmentIndex) unseal() error {
	if !idx.readOnly {
		return nil
	}
	if err := idx.file.Close(); err != nil {
		return err
	}
	reopened, err := openIndex(idx.path, false)
	if err != nil {
		return err
	}
	*idx = *reopened
	return nil
}

func (idx *segmentIndex) sync() error {
	if idx.file == nil || idx.readOnly {
		return nil
	}
	return idx.file.Sync()
}

func (idx *segmentIndex) close() error {
	if idx.file == nil {
		return nil
	}
	err := idx.file.Close()
	idx.file = nil
	idx.entries = nil
	return err
}
