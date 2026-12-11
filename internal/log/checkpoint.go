package log

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	recoveryPointFile   = "recovery-point-checkpoint"
	logStartOffsetFile  = "log-start-offset-checkpoint"
	leaderEpochFile     = "leader-epoch-checkpoint"
	checkpointVersionV1 = "v1"
)

// EpochEntry records the start offset at which a partition leader epoch began.
type EpochEntry struct {
	Epoch       int32
	StartOffset int64
}

func writeOffsetCheckpoint(path string, offset int64) error {
	content := fmt.Sprintf("%s\n%d\n", checkpointVersionV1, offset)
	return writeFileAtomic(path, []byte(content))
}

func readOffsetCheckpoint(path string) (int64, bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, err
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 || strings.TrimSpace(lines[0]) != checkpointVersionV1 {
		return 0, false, fmt.Errorf("log: invalid checkpoint format in %s", path)
	}
	val, err := strconv.ParseInt(strings.TrimSpace(lines[1]), 10, 64)
	if err != nil {
		return 0, false, fmt.Errorf("log: parse checkpoint %s: %w", path, err)
	}
	return val, true, nil
}

func writeLeaderEpochCheckpoint(path string, entries []EpochEntry) error {
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n%d\n", checkpointVersionV1, len(entries))
	for _, e := range entries {
		fmt.Fprintf(&b, "%d %d\n", e.Epoch, e.StartOffset)
	}
	return writeFileAtomic(path, []byte(b.String()))
}

func readLeaderEpochCheckpoint(path string) ([]EpochEntry, bool, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	if !scanner.Scan() {
		return nil, false, fmt.Errorf("log: empty leader-epoch checkpoint %s", path)
	}
	if strings.TrimSpace(scanner.Text()) != checkpointVersionV1 {
		return nil, false, fmt.Errorf("log: unsupported leader-epoch checkpoint version in %s", path)
	}
	if !scanner.Scan() {
		return nil, false, fmt.Errorf("log: missing count in leader-epoch checkpoint %s", path)
	}
	count, err := strconv.Atoi(strings.TrimSpace(scanner.Text()))
	if err != nil || count < 0 {
		return nil, false, fmt.Errorf("log: invalid count in leader-epoch checkpoint %s", path)
	}

	entries := make([]EpochEntry, 0, count)
	for i := 0; i < count; i++ {
		if !scanner.Scan() {
			return nil, false, fmt.Errorf("log: truncated leader-epoch checkpoint %s", path)
		}
		parts := strings.Fields(scanner.Text())
		if len(parts) != 2 {
			return nil, false, fmt.Errorf("log: malformed leader-epoch entry in %s", path)
		}
		epoch, err1 := strconv.ParseInt(parts[0], 10, 32)
		startOff, err2 := strconv.ParseInt(parts[1], 10, 64)
		if err1 != nil || err2 != nil {
			return nil, false, fmt.Errorf("log: invalid leader-epoch entry numbers in %s", path)
		}
		entries = append(entries, EpochEntry{Epoch: int32(epoch), StartOffset: startOff})
	}
	if err := scanner.Err(); err != nil {
		return nil, false, err
	}
	return entries, true, nil
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmpPath := path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	// Ignore unsupported fsync on directories if a filesystem rejects it, though macOS/Linux support it.
	_ = d.Sync()
	return nil
}
