package config_test

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/brook/internal/config"
)

func TestDefaults(t *testing.T) {
	cfg := config.Defaults()
	if cfg.NodeID != 1 {
		t.Errorf("expected NodeID 1, got %d", cfg.NodeID)
	}
	if cfg.DataDir != "./data" {
		t.Errorf("expected DataDir './data', got %q", cfg.DataDir)
	}
	if cfg.ListenAddr != ":9092" {
		t.Errorf("expected ListenAddr ':9092', got %q", cfg.ListenAddr)
	}
	if cfg.AdminAddr != ":9093" {
		t.Errorf("expected AdminAddr ':9093', got %q", cfg.AdminAddr)
	}
	if cfg.LogLevel != "info" {
		t.Errorf("expected LogLevel 'info', got %q", cfg.LogLevel)
	}
	if cfg.MaxFrameSize != 16*1024*1024 {
		t.Errorf("expected MaxFrameSize 16MiB, got %d", cfg.MaxFrameSize)
	}
	if cfg.SegmentBytes != 64*1024*1024 {
		t.Errorf("expected SegmentBytes 64MiB, got %d", cfg.SegmentBytes)
	}
	if cfg.SyncMode != "os" {
		t.Errorf("expected SyncMode 'os', got %q", cfg.SyncMode)
	}
	if cfg.OffsetsTopicPartitions != 4 {
		t.Errorf("expected OffsetsTopicPartitions 4, got %d", cfg.OffsetsTopicPartitions)
	}
	if cfg.DefaultReplicationFactor != 1 || cfg.BrokerSessionTimeoutMs != 2000 {
		t.Errorf("unexpected cluster defaults: rf=%d timeout=%d", cfg.DefaultReplicationFactor, cfg.BrokerSessionTimeoutMs)
	}
}

func TestLoadEmptyPath(t *testing.T) {
	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defaults := config.Defaults()
	if !reflect.DeepEqual(cfg, defaults) {
		t.Errorf("expected loaded empty config to match defaults, got %+v", cfg)
	}
}

func TestLoadFile(t *testing.T) {
	yamlContent := `
node.id: 42
data.dir: "/var/lib/brook"
listen.addr: ":9094"
admin.addr: ":9095"
log.level: "debug"
`
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "brook.yaml")
	if err := os.WriteFile(configPath, []byte(yamlContent), 0600); err != nil {
		t.Fatalf("failed to write temp config file: %v", err)
	}

	cfg, err := config.Load(configPath)
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}

	if cfg.NodeID != 42 {
		t.Errorf("expected NodeID 42, got %d", cfg.NodeID)
	}
	if cfg.DataDir != "/var/lib/brook" {
		t.Errorf("expected DataDir '/var/lib/brook', got %q", cfg.DataDir)
	}
	if cfg.ListenAddr != ":9094" {
		t.Errorf("expected ListenAddr ':9094', got %q", cfg.ListenAddr)
	}
	if cfg.AdminAddr != ":9095" {
		t.Errorf("expected AdminAddr ':9095', got %q", cfg.AdminAddr)
	}
	if cfg.LogLevel != "debug" {
		t.Errorf("expected LogLevel 'debug', got %q", cfg.LogLevel)
	}
}

func TestLoadPartialFileKeepsDefaults(t *testing.T) {
	yamlContent := `
node.id: 7
log.level: "warn"
`
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "brook_partial.yaml")
	if err := os.WriteFile(configPath, []byte(yamlContent), 0600); err != nil {
		t.Fatalf("failed to write temp config file: %v", err)
	}

	cfg, err := config.Load(configPath)
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}

	if cfg.NodeID != 7 {
		t.Errorf("expected NodeID 7, got %d", cfg.NodeID)
	}
	if cfg.LogLevel != "warn" {
		t.Errorf("expected LogLevel 'warn', got %q", cfg.LogLevel)
	}
	// Omitted fields should retain defaults
	if cfg.DataDir != "./data" {
		t.Errorf("expected default DataDir './data', got %q", cfg.DataDir)
	}
	if cfg.ListenAddr != ":9092" {
		t.Errorf("expected default ListenAddr ':9092', got %q", cfg.ListenAddr)
	}
	if cfg.AdminAddr != ":9093" {
		t.Errorf("expected default AdminAddr ':9093', got %q", cfg.AdminAddr)
	}
}

func TestLoadFileNotFound(t *testing.T) {
	_, err := config.Load("/nonexistent/path/to/config.yaml")
	if err == nil {
		t.Fatal("expected error for nonexistent file, got nil")
	}
}

func TestLoadInvalidYAML(t *testing.T) {
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "bad.yaml")
	if err := os.WriteFile(configPath, []byte("node.id: [not, a, number"), 0600); err != nil {
		t.Fatalf("failed to write bad config: %v", err)
	}

	_, err := config.Load(configPath)
	if err == nil {
		t.Fatal("expected error for malformed YAML, got nil")
	}
}
