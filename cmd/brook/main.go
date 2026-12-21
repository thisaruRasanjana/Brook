// Package main provides the entrypoint for the Brook broker daemon.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/broker"
	"github.com/brook/internal/config"
	"github.com/brook/internal/controller"
	"github.com/brook/internal/group"
	"github.com/brook/internal/log"
	"github.com/brook/internal/metrics"
	"github.com/brook/internal/raft"
	"github.com/brook/internal/server"
	"github.com/brook/internal/wire/kafka"
	"github.com/brook/pkg/client"
)

var (
	version   = "0.1.0-dev (phase-7)"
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
	kafkaAddrFlag := flag.String("kafka-addr", "", "optional Kafka wire protocol listen address (e.g. :9095)")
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
	if *kafkaAddrFlag != "" {
		cfg.KafkaAddr = *kafkaAddrFlag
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

	sessionTimeout := time.Duration(cfg.BrokerSessionTimeoutMs) * time.Millisecond
	if sessionTimeout <= 0 {
		sessionTimeout = 2 * time.Second
	}

	var (
		raftNode *raft.Node
		ctrl     *controller.Controller
		peerMap  map[int32]string
		peerCall broker.PeerCaller
	)

	if len(cfg.ClusterPeers) > 0 {
		peers := make([]int32, 0, len(cfg.ClusterPeers))
		raftAddrs := make(map[int32]string, len(cfg.ClusterPeers))
		peerMap = make(map[int32]string, len(cfg.ClusterPeers))
		for _, p := range cfg.ClusterPeers {
			peers = append(peers, p.NodeID)
			raftAddrs[p.NodeID] = p.RaftAddr
			peerMap[p.NodeID] = p.Addr
		}

		raftListen := cfg.RaftAddr
		if raftListen == "" {
			raftListen = raftAddrs[cfg.NodeID]
		}
		st, err := raft.OpenFileStorage(filepath.Join(cfg.DataDir, "raft"))
		if err != nil {
			logger.Error("failed to open raft storage", "err", err)
			os.Exit(1)
		}
		tr, err := raft.NewTCPTransport(cfg.NodeID, raftListen, raftAddrs)
		if err != nil {
			_ = st.Close()
			logger.Error("failed to start raft transport", "err", err)
			os.Exit(1)
		}
		raftNode, err = raft.StartNode(raft.NodeConfig{
			ID:             cfg.NodeID,
			Peers:          peers,
			ElectionTicks:  10,
			HeartbeatTicks: 2,
			TickInterval:   50 * time.Millisecond,
		}, st, tr, nil)
		if err != nil {
			_ = tr.Close()
			_ = st.Close()
			logger.Error("failed to start raft node", "err", err)
			os.Exit(1)
		}

		peerCall = func(ctx context.Context, addr string, req api.Request) (api.Response, error) {
			return client.CallAddr(ctx, addr, req, client.WithClientID(fmt.Sprintf("broker-%d", cfg.NodeID)))
		}

		ctrl = controller.Start(controller.Config{
			NodeID:               cfg.NodeID,
			ClusterNodes:         peers,
			BrokerSessionTimeout: sessionTimeout,
		}, raftNode)
	}

	b, err := broker.Open(broker.Config{
		NodeID:                   cfg.NodeID,
		DataDir:                  cfg.DataDir,
		AdvertisedAddr:           cfg.AdvertisedAddr,
		ListenAddr:               cfg.ListenAddr,
		DefaultPartitions:        cfg.DefaultPartitions,
		DefaultReplicationFactor: cfg.DefaultReplicationFactor,
		MinInsyncReplicas:        cfg.MinInsyncReplicas,
		ReplicaLagTimeMax:        time.Duration(cfg.ReplicaLagTimeMaxMs) * time.Millisecond,
		OffsetsTopicPartitions:   cfg.OffsetsTopicPartitions,
		BrokerSessionTimeout:     sessionTimeout,
		LogConfig:                logCfg,
		GroupConfig:              groupCfg,
		Metrics:                  m,
		Controller:               ctrl,
		PeerAddrs:                peerMap,
		PeerCall:                 peerCall,
	})
	if err != nil {
		if ctrl != nil {
			_ = ctrl.Close()
		}
		if raftNode != nil {
			_ = raftNode.Shutdown(context.Background())
		}
		logger.Error("failed to open broker", "err", err)
		os.Exit(1)
	}

	srvCfg := server.DefaultConfig()
	srvCfg.ListenAddr = cfg.ListenAddr
	srvCfg.MaxFrameSize = cfg.MaxFrameSize
	srvCfg.Observer = m
	srv := server.New(srvCfg, b, logger)

	var kafkaSrv *server.Server
	kafkaErrCh := make(chan error, 1)
	if cfg.KafkaAddr != "" {
		kCfg := server.DefaultConfig()
		kCfg.ListenAddr = cfg.KafkaAddr
		kCfg.MaxFrameSize = cfg.MaxFrameSize
		kCfg.Observer = m
		kCfg.Codec = kafka.NewCodec()
		kafkaSrv = server.New(kCfg, b, logger)
	}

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
	if kafkaSrv != nil {
		go func() {
			kafkaErrCh <- kafkaSrv.Start(ctx)
		}()
	}

	logger.Info("brook listening",
		"version", version,
		"build_time", buildTime,
		"node_id", cfg.NodeID,
		"listen", cfg.ListenAddr,
		"kafka", cfg.KafkaAddr,
		"admin", cfg.AdminAddr,
		"cluster_nodes", len(cfg.ClusterPeers),
		"pprof", pprofEnabled,
		"data_dir", cfg.DataDir,
	)

	select {
	case <-ctx.Done():
		logger.Info("shutting down brook")
	case err := <-errCh:
		if err != nil {
			logger.Error("server exited with error", "err", err)
			if kafkaSrv != nil {
				_ = kafkaSrv.Shutdown(context.Background())
			}
			_ = b.Close()
			if ctrl != nil {
				_ = ctrl.Close()
			}
			if raftNode != nil {
				_ = raftNode.Shutdown(context.Background())
			}
			os.Exit(1)
		}
	case err := <-kafkaErrCh:
		if err != nil {
			logger.Error("kafka server exited with error", "err", err)
			_ = srv.Shutdown(context.Background())
			_ = b.Close()
			if ctrl != nil {
				_ = ctrl.Close()
			}
			if raftNode != nil {
				_ = raftNode.Shutdown(context.Background())
			}
			os.Exit(1)
		}
	case err := <-adminErrCh:
		if err != nil {
			logger.Error("admin server exited with error", "err", err)
			if kafkaSrv != nil {
				_ = kafkaSrv.Shutdown(context.Background())
			}
			_ = srv.Shutdown(context.Background())
			_ = b.Close()
			if ctrl != nil {
				_ = ctrl.Close()
			}
			if raftNode != nil {
				_ = raftNode.Shutdown(context.Background())
			}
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
	if kafkaSrv != nil {
		if err := kafkaSrv.Shutdown(shutCtx); err != nil {
			logger.Warn("kafka server shutdown incomplete", "err", err)
		}
	}
	if err := srv.Shutdown(shutCtx); err != nil {
		logger.Warn("server shutdown incomplete", "err", err)
	}
	if err := b.Close(); err != nil {
		logger.Error("broker close failed", "err", err)
		os.Exit(1)
	}
	if ctrl != nil {
		_ = ctrl.Close()
	}
	if raftNode != nil {
		if err := raftNode.Shutdown(shutCtx); err != nil {
			logger.Warn("raft shutdown incomplete", "err", err)
		}
	}
	logger.Info("brook stopped")
}
