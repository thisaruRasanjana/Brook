package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const topicsManifestFile = "topics.json"

var (
	errInvalidTopicName = errors.New("broker: invalid topic name")
)

type topicMeta struct {
	Name          string `json:"name"`
	NumPartitions int32  `json:"num_partitions"`
}

type topicsManifest struct {
	Topics []topicMeta `json:"topics"`
}

func validateTopicName(name string) error {
	if name == "" || len(name) > 249 {
		return fmt.Errorf("%w: length must be 1..249", errInvalidTopicName)
	}
	if name == "." || name == ".." {
		return fmt.Errorf("%w: %q is reserved", errInvalidTopicName, name)
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		valid := (c >= 'a' && c <= 'z') ||
			(c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == '-'
		if !valid {
			return fmt.Errorf("%w: invalid character %q", errInvalidTopicName, c)
		}
	}
	return nil
}

func partitionDir(dataDir, topic string, partition int32) string {
	return filepath.Join(dataDir, fmt.Sprintf("%s-%d", topic, partition))
}

func loadTopicsManifest(dataDir string) (topicsManifest, error) {
	path := filepath.Join(dataDir, topicsManifestFile)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return topicsManifest{}, nil
		}
		return topicsManifest{}, err
	}
	var m topicsManifest
	if err := json.Unmarshal(data, &m); err != nil {
		return topicsManifest{}, fmt.Errorf("broker: parse %s: %w", topicsManifestFile, err)
	}
	return m, nil
}

func saveTopicsManifest(dataDir string, m topicsManifest) error {
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')

	path := filepath.Join(dataDir, topicsManifestFile)
	tmp := path + ".tmp"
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
	return os.Rename(tmp, path)
}

func parseHostPort(advertised, listen string, fallbackPort int32) (string, int32) {
	addr := strings.TrimSpace(advertised)
	if addr == "" {
		addr = strings.TrimSpace(listen)
	}
	if addr == "" {
		return "127.0.0.1", fallbackPort
	}
	host, portStr, ok := strings.Cut(addr, ":")
	if !ok {
		return addr, fallbackPort
	}
	if host == "" || host == "0.0.0.0" || host == "::" || host == "[::]" {
		host = "127.0.0.1"
	}
	var port int32
	if _, err := fmt.Sscanf(portStr, "%d", &port); err != nil || port <= 0 {
		port = fallbackPort
	}
	return host, port
}
