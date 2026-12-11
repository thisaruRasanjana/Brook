// Package config provides configuration loading and defaults for Brook.
package config

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// Config represents the broker configuration options.
type Config struct {
	NodeID     int    `yaml:"node.id"`
	DataDir    string `yaml:"data.dir"`
	ListenAddr string `yaml:"listen.addr"`
	AdminAddr  string `yaml:"admin.addr"`
	LogLevel   string `yaml:"log.level"`
}

// Defaults returns a Config struct populated with default settings.
func Defaults() *Config {
	return &Config{
		NodeID:     1,
		DataDir:    "./data",
		ListenAddr: ":9092",
		AdminAddr:  ":9093",
		LogLevel:   "info",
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
