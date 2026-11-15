// Package main provides the entrypoint for the Brook broker daemon.
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/brook/internal/config"
)

var (
	version   = "0.1.0-dev (phase-0)"
	buildTime = "unknown"
)

func parseLogLevel(levelStr string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(levelStr)) {
	case "debug":
		return slog.LevelDebug
	case "info":
		return slog.LevelInfo
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func main() {
	versionFlag := flag.Bool("version", false, "print version information and exit")
	configPath := flag.String("config", "", "path to YAML configuration file")
	flag.Parse()

	if *versionFlag {
		fmt.Printf("brook version %s\n", version)
		return
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load config: %v\n", err)
		os.Exit(1)
	}

	level := parseLogLevel(cfg.LogLevel)
	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})
	logger := slog.New(handler)
	slog.SetDefault(logger)

	slog.Info("starting brook",
		"version", version,
		"node_id", cfg.NodeID,
		"listen", cfg.ListenAddr,
	)
}
