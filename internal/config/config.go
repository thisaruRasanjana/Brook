// Package config provides configuration loading and defaults for Brook.
package config

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// PeerConfig describes a static cluster member for Raft and broker-to-broker RPCs.
type PeerConfig struct {
	NodeID   int32  `yaml:"id"`
	Addr     string `yaml:"addr"`
	RaftAddr string `yaml:"raft.addr"`
}

// Config represents the broker configuration options.
type Config struct {
	NodeID                   int32        `yaml:"node.id"`
	DataDir                  string       `yaml:"data.dir"`
	ListenAddr               string       `yaml:"listen.addr"`
	KafkaAddr                string       `yaml:"kafka.addr"`
	AdvertisedAddr           string       `yaml:"advertised.addr"`
	AdminAddr                string       `yaml:"admin.addr"`
	RaftAddr                 string       `yaml:"raft.addr"`
	ClusterPeers             []PeerConfig `yaml:"cluster.peers"`
	LogLevel                 string       `yaml:"log.level"`
	MaxFrameSize             int32        `yaml:"max.frame.size"`
	DefaultPartitions        int32        `yaml:"default.partitions"`
	DefaultReplicationFactor int16        `yaml:"default.replication.factor"`
	MinInsyncReplicas        int          `yaml:"min.insync.replicas"`
	ReplicaLagTimeMaxMs      int64        `yaml:"replica.lag.time.max.ms"`
	BrokerSessionTimeoutMs   int64        `yaml:"broker.session.timeout.ms"`
	SegmentBytes             int64        `yaml:"segment.bytes"`
	SegmentMs                int64        `yaml:"segment.ms"`
	IndexIntervalBytes       int64        `yaml:"index.interval.bytes"`
	RetentionBytes           int64        `yaml:"retention.bytes"`
	RetentionMs              int64        `yaml:"retention.ms"`
	MaxBatchBytes            int64        `yaml:"max.batch.bytes"`
	SyncMode                 string       `yaml:"sync.mode"`
	SyncIntervalMs           int64        `yaml:"sync.interval.ms"`
	OffsetsTopicPartitions   int32        `yaml:"offsets.topic.partitions"`
	GroupMinSessionTimeoutMs int32        `yaml:"group.min.session.timeout.ms"`
	GroupMaxSessionTimeoutMs int32        `yaml:"group.max.session.timeout.ms"`
	PprofEnabled             bool         `yaml:"pprof.enabled"`
}

// Defaults returns a Config struct populated with default settings.
func Defaults() *Config {
	return &Config{
		NodeID:                   1,
		DataDir:                  "./data",
		ListenAddr:               ":9092",
		KafkaAddr:                "",
		AdvertisedAddr:           "",
		AdminAddr:                ":9093",
		RaftAddr:                 ":9094",
		LogLevel:                 "info",
		MaxFrameSize:             16 * 1024 * 1024,
		DefaultPartitions:        1,
		DefaultReplicationFactor: 1,
		MinInsyncReplicas:        1,
		ReplicaLagTimeMaxMs:      1500,
		BrokerSessionTimeoutMs:   2000,
		SegmentBytes:             64 * 1024 * 1024,
		SegmentMs:                7 * 24 * 3600 * 1000,
		IndexIntervalBytes:       4096,
		RetentionBytes:           -1,
		RetentionMs:              7 * 24 * 3600 * 1000,
		MaxBatchBytes:            1 * 1024 * 1024,
		SyncMode:                 "os",
		SyncIntervalMs:           1000,
		OffsetsTopicPartitions:   4,
		GroupMinSessionTimeoutMs: 100,
		GroupMaxSessionTimeoutMs: 300000,
		PprofEnabled:             false,
	}
}

// Load reads a YAML configuration file from path.
// If path is empty, it returns the default configuration.
// Defaults are applied for any fields omitted in the file.
func Load(path string) (*Config, error) {
	cfg := Defaults()
	if path == "" {
		return cfg, nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config file: %w", err)
	}

	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("unmarshal config: %w", err)
	}

	return cfg, nil
}
