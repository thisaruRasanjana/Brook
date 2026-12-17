// Package main provides the entrypoint for the Brook broker daemon.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/brook/internal/broker"
	"github.com/brook/internal/config"
	"github.com/brook/internal/group"
	"github.com/brook/internal/log"
	"github.com/brook/internal/metrics"
	"github.com/brook/internal/server"
)

var (
	version   = "0.1.0-dev (phase-4)"
	buildTime = "unknown"
)

func parseLogLevel(levelStr string) slog.Level {
	switch levelStr {
	case "debug", "DEBUG":
		return slog.LevelDebug
	case "warn", "WARN", "warning", "WARNING":
		return slog.LevelWarn
	case "error", "ERROR":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func main() {
	versionFlag := flag.Bool("version", false, "print version information and exit")
	configPath := flag.String("config", "", "path to YAML configuration file")
	pprofFlag := flag.Bool("pprof", false, "enable net/http/pprof endpoints on admin port")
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

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: parseLogLevel(cfg.LogLevel),
	}))
	slog.SetDefault(logger)

	m := metrics.New()
	pprofEnabled := cfg.PprofEnabled || *pprofFlag

	logCfg := log.Config{
		SegmentBytes:       cfg.SegmentBytes,
		SegmentMs:          time.Duration(cfg.SegmentMs) * time.Millisecond,
		IndexIntervalBytes: cfg.IndexIntervalBytes,
		RetentionBytes:     cfg.RetentionBytes,
		RetentionMs:        time.Duration(cfg.RetentionMs) * time.Millisecond,
		MaxBatchBytes:      cfg.MaxBatchBytes,
		SyncMode:           log.SyncMode(cfg.SyncMode),
		SyncInterval:       time.Duration(cfg.SyncIntervalMs) * time.Millisecond,
	}

	groupCfg := group.DefaultConfig()
	groupCfg.MinSessionTimeout = time.Duration(cfg.GroupMinSessionTimeoutMs) * time.Millisecond
	groupCfg.MaxSessionTimeout = time.Duration(cfg.GroupMaxSessionTimeoutMs) * time.Millisecond

	b, err := broker.Open(broker.Config{
		NodeID:                 cfg.NodeID,
		DataDir:                cfg.DataDir,
		AdvertisedAddr:         cfg.AdvertisedAddr,
		ListenAddr:             cfg.ListenAddr,
		DefaultPartitions:      cfg.DefaultPartitions,
		OffsetsTopicPartitions: cfg.OffsetsTopicPartitions,
		LogConfig:              logCfg,
		GroupConfig:            groupCfg,
		Metrics:                m,
	})
	if err != nil {
		logger.Error("failed to open broker", "err", err)
		os.Exit(1)
	}

	srvCfg := server.DefaultConfig()
	srvCfg.ListenAddr = cfg.ListenAddr
	srvCfg.MaxFrameSize = cfg.MaxFrameSize
	srvCfg.Observer = m
	srv := server.New(srvCfg, b, logger)

	var adminSrv *metrics.AdminServer
	adminErrCh := make(chan error, 1)
	if cfg.AdminAddr != "" {
		adminSrv = metrics.NewAdminServer(metrics.AdminConfig{
			Addr:         cfg.AdminAddr,
			PprofEnabled: pprofEnabled,
		}, m)
		go func() {
			adminErrCh <- adminSrv.Start()
		}()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Start(ctx)
	}()

	logger.Info("brook listening",
		"version", version,
		"build_time", buildTime,
		"node_id", cfg.NodeID,
		"listen", cfg.ListenAddr,
		"admin", cfg.AdminAddr,
		"pprof", pprofEnabled,
		"data_dir", cfg.DataDir,
	)

	select {
	case <-ctx.Done():
		logger.Info("shutting down brook")
	case err := <-errCh:
		if err != nil {
			logger.Error("server exited with error", "err", err)
			_ = b.Close()
			os.Exit(1)
		}
	case err := <-adminErrCh:
		if err != nil {
			logger.Error("admin server exited with error", "err", err)
			_ = srv.Shutdown(context.Background())
			_ = b.Close()
			os.Exit(1)
		}
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if adminSrv != nil {
		if err := adminSrv.Shutdown(shutCtx); err != nil {
			logger.Warn("admin server shutdown incomplete", "err", err)
		}
	}
	if err := srv.Shutdown(shutCtx); err != nil {
		logger.Warn("server shutdown incomplete", "err", err)
	}
	if err := b.Close(); err != nil {
		logger.Error("broker close failed", "err", err)
		os.Exit(1)
	}
	logger.Info("brook stopped")
}
