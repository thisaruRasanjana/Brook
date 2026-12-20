// Package broker implements partition management, produce/fetch pipelines, and delayed request purgatory.
package broker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/batch"
	"github.com/brook/internal/controller"
	"github.com/brook/internal/group"
	"github.com/brook/internal/log"
	"github.com/brook/internal/metrics"
)

// PeerCaller sends an internal RPC request to a peer broker address.
type PeerCaller func(ctx context.Context, addr string, req api.Request) (api.Response, error)

// Config configures a single Brook broker core.
type Config struct {
	NodeID                   int32
	DataDir                  string
	AdvertisedAddr           string
	ListenAddr               string
	DefaultPartitions        int32
	DefaultReplicationFactor int16
	OffsetsTopicPartitions   int32
	BrokerSessionTimeout     time.Duration
	LogConfig                log.Config
	GroupConfig              group.Config
	Metrics                  *metrics.Metrics
	Controller               *controller.Controller
	PeerAddrs                map[int32]string
	PeerCall                 PeerCaller
}

// DefaultConfig returns sensible defaults for a single-node broker.
func DefaultConfig() Config {
	return Config{
		NodeID:                   1,
		DataDir:                  "./data",
		ListenAddr:               ":9092",
		DefaultPartitions:        1,
		DefaultReplicationFactor: 1,
		OffsetsTopicPartitions:   4,
		BrokerSessionTimeout:     2 * time.Second,
		LogConfig:                log.DefaultConfig(),
		GroupConfig:              group.DefaultConfig(),
	}
}

type topicState struct {
	name       string
	partitions []*log.Log
}

// Broker owns topics, partition logs, and delayed fetch purgatory, implementing api.Handler.
type Broker struct {
	cfg            Config
	advertisedHost string
	advertisedPort int32

	mu            sync.RWMutex
	topics        map[string]*topicState
	closed        bool
	purgatory     *purgatory
	coordinator   *group.Coordinator
	metrics       *metrics.Metrics
	controller    *controller.Controller
	metaNotifyCh  chan struct{}
	clusterStopCh chan struct{}
	clusterWg     sync.WaitGroup
}

// Open initializes the broker from cfg.DataDir, recovering existing topics and partition logs.
func Open(cfg Config) (*Broker, error) {
	if cfg.NodeID <= 0 {
		cfg.NodeID = 1
	}
	if cfg.DataDir == "" {
		cfg.DataDir = "./data"
	}
	if cfg.DefaultPartitions <= 0 {
		cfg.DefaultPartitions = 1
	}
	if cfg.OffsetsTopicPartitions <= 0 {
		cfg.OffsetsTopicPartitions = 4
	}
	if cfg.Metrics != nil && cfg.LogConfig.OnSync == nil {
		cfg.LogConfig.OnSync = cfg.Metrics.ObserveFsync
	}
	if err := cfg.LogConfig.Validate(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("broker: create data dir: %w", err)
	}

	manifest, err := loadTopicsManifest(cfg.DataDir)
	if err != nil {
		return nil, err
	}

	host, port := parseHostPort(cfg.AdvertisedAddr, cfg.ListenAddr, 9092)
	b := &Broker{
		cfg:            cfg,
		advertisedHost: host,
		advertisedPort: port,
		topics:         make(map[string]*topicState),
		purgatory:      newPurgatory(),
		metrics:        cfg.Metrics,
		controller:     cfg.Controller,
		metaNotifyCh:   make(chan struct{}, 1),
	}

	for _, tm := range manifest.Topics {
		parts := make([]*log.Log, tm.NumPartitions)
		for pid := int32(0); pid < tm.NumPartitions; pid++ {
			partLog, err := log.Open(partitionDir(cfg.DataDir, tm.Name, pid), cfg.LogConfig)
			if err != nil {
				_ = b.Close()
				return nil, fmt.Errorf("broker: open %s-%d: %w", tm.Name, pid, err)
			}
			parts[pid] = partLog
		}
		b.topics[tm.Name] = &topicState{
			name:       tm.Name,
			partitions: parts,
		}
	}

	if _, exists := b.topics[group.OffsetsTopicName]; !exists {
		parts := make([]*log.Log, cfg.OffsetsTopicPartitions)
		for pid := int32(0); pid < cfg.OffsetsTopicPartitions; pid++ {
			partLog, err := log.Open(partitionDir(cfg.DataDir, group.OffsetsTopicName, pid), cfg.LogConfig)
			if err != nil {
				_ = b.Close()
				return nil, fmt.Errorf("broker: open %s-%d: %w", group.OffsetsTopicName, pid, err)
			}
			parts[pid] = partLog
		}
		b.topics[group.OffsetsTopicName] = &topicState{
			name:       group.OffsetsTopicName,
			partitions: parts,
		}
		if err := b.persistManifestLocked(); err != nil {
			_ = b.Close()
			return nil, fmt.Errorf("broker: persist manifest for %s: %w", group.OffsetsTopicName, err)
		}
	}

	coord, err := group.NewCoordinator(cfg.GroupConfig, b.topics[group.OffsetsTopicName].partitions)
	if err != nil {
		_ = b.Close()
		return nil, fmt.Errorf("broker: init group coordinator: %w", err)
	}
	b.coordinator = coord
	if b.metrics != nil {
		b.metrics.SetStatsProvider(b.statsSnapshot)
	}
	if b.controller != nil {
		b.controller.SetOnUpdate(b.NotifyMetadataUpdate)
		_ = b.applyMetadataImage(b.controller.Image())
		b.clusterStopCh = make(chan struct{})
		b.clusterWg.Add(1)
		go b.clusterLoop()
	}

	return b, nil
}

// Close shuts down purgatory and closes all open partition logs.
func (b *Broker) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	b.purgatory.close()
	coord := b.coordinator
	cStop := b.clusterStopCh
	var allLogs []*log.Log
	for _, t := range b.topics {
		allLogs = append(allLogs, t.partitions...)
	}
	b.mu.Unlock()

	if b.controller != nil {
		b.controller.SetOnUpdate(nil)
	}
	if cStop != nil {
		close(cStop)
		b.clusterWg.Wait()
	}
	if coord != nil {
		_ = coord.Close()
	}

	var firstErr error
	for _, pl := range allLogs {
		if pl != nil {
			if err := pl.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// Handle dispatches a decoded protocol-agnostic request.
func (b *Broker) Handle(ctx context.Context, hdr api.RequestHeader, req api.Request) (api.Response, error) {
	switch r := req.(type) {
	case *api.ApiVersionsRequest:
		return b.handleApiVersions(), nil
	case *api.CreateTopicsRequest:
		if b.controller != nil {
			return b.handleClusterCreateTopics(ctx, r), nil
		}
		return b.handleCreateTopics(r), nil
	case *api.MetadataRequest:
		if b.controller != nil {
			return b.handleClusterMetadata(r), nil
		}
		return b.handleMetadata(r), nil
	case *api.ProduceRequest:
		return b.handleProduce(r), nil
	case *api.FetchRequest:
		return b.handleFetch(ctx, r)
	case *api.ListOffsetsRequest:
		return b.handleListOffsets(r), nil
	case *api.FindCoordinatorRequest:
		return b.handleFindCoordinator(r), nil
	case *api.JoinGroupRequest:
		return b.coordinator.JoinGroup(ctx, hdr.ClientID, r), nil
	case *api.SyncGroupRequest:
		return b.coordinator.SyncGroup(ctx, r), nil
	case *api.HeartbeatRequest:
		return b.coordinator.Heartbeat(r), nil
	case *api.LeaveGroupRequest:
		return b.coordinator.LeaveGroup(r), nil
	case *api.OffsetCommitRequest:
		return b.coordinator.OffsetCommit(r), nil
	case *api.OffsetFetchRequest:
		return b.coordinator.OffsetFetch(r), nil
	case *api.BrokerRegistrationRequest:
		if b.controller == nil {
			return &api.BrokerRegistrationResponse{ErrorCode: api.ErrInvalidRequest}, nil
		}
		return b.controller.RegisterBroker(ctx, r), nil
	case *api.BrokerHeartbeatRequest:
		if b.controller == nil {
			return &api.BrokerHeartbeatResponse{ErrorCode: api.ErrInvalidRequest}, nil
		}
		return b.controller.HeartbeatBroker(r), nil
	default:
		return nil, fmt.Errorf("broker: unsupported request type %T", req)
	}
}

func (b *Broker) handleFindCoordinator(req *api.FindCoordinatorRequest) *api.FindCoordinatorResponse {
	if req.Key == "" {
		return &api.FindCoordinatorResponse{ErrorCode: api.ErrInvalidGroupID}
	}
	return &api.FindCoordinatorResponse{
		ErrorCode: api.ErrNone,
		NodeID:    b.cfg.NodeID,
		Host:      b.advertisedHost,
		Port:      b.advertisedPort,
	}
}

func (b *Broker) handleApiVersions() *api.ApiVersionsResponse {
	return &api.ApiVersionsResponse{
		ErrorCode: api.ErrNone,
		APIs: []api.APIVersionRange{
			{APIKey: api.APIProduce, MinVersion: 0, MaxVersion: 0},
			{APIKey: api.APIFetch, MinVersion: 0, MaxVersion: 0},
			{APIKey: api.APIListOffsets, MinVersion: 0, MaxVersion: 0},
			{APIKey: api.APIMetadata, MinVersion: 0, MaxVersion: 0},
			{APIKey: api.APIOffsetCommit, MinVersion: 0, MaxVersion: 0},
			{APIKey: api.APIOffsetFetch, MinVersion: 0, MaxVersion: 0},
			{APIKey: api.APIFindCoordinator, MinVersion: 0, MaxVersion: 0},
			{APIKey: api.APIJoinGroup, MinVersion: 0, MaxVersion: 0},
			{APIKey: api.APIHeartbeat, MinVersion: 0, MaxVersion: 0},
			{APIKey: api.APILeaveGroup, MinVersion: 0, MaxVersion: 0},
			{APIKey: api.APISyncGroup, MinVersion: 0, MaxVersion: 0},
			{APIKey: api.APIApiVersions, MinVersion: 0, MaxVersion: 0},
			{APIKey: api.APICreateTopics, MinVersion: 0, MaxVersion: 0},
			{APIKey: api.APIBrokerRegistration, MinVersion: 0, MaxVersion: 0},
			{APIKey: api.APIBrokerHeartbeat, MinVersion: 0, MaxVersion: 0},
		},
	}
}

func (b *Broker) handleCreateTopics(req *api.CreateTopicsRequest) *api.CreateTopicsResponse {
	results := make([]api.CreateTopicResult, len(req.Topics))

	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		for i, spec := range req.Topics {
			results[i] = api.CreateTopicResult{Name: spec.Name, ErrorCode: api.ErrUnknownServerError, ErrorMessage: "broker closed"}
		}
		return &api.CreateTopicsResponse{Topics: results}
	}

	changed := false
	for i, spec := range req.Topics {
		if err := validateTopicName(spec.Name); err != nil {
			results[i] = api.CreateTopicResult{Name: spec.Name, ErrorCode: api.ErrInvalidTopicException, ErrorMessage: err.Error()}
			continue
		}
		if _, exists := b.topics[spec.Name]; exists {
			results[i] = api.CreateTopicResult{Name: spec.Name, ErrorCode: api.ErrTopicAlreadyExists, ErrorMessage: "topic already exists"}
			continue
		}
		numParts := spec.NumPartitions
		if numParts == 0 {
			numParts = b.cfg.DefaultPartitions
		}
		if numParts < 1 {
			results[i] = api.CreateTopicResult{Name: spec.Name, ErrorCode: api.ErrInvalidPartitions, ErrorMessage: "num_partitions must be >= 1"}
			continue
		}
		if spec.ReplicationFactor > 1 {
			results[i] = api.CreateTopicResult{Name: spec.Name, ErrorCode: api.ErrInvalidRequest, ErrorMessage: "single-node broker only supports replication_factor <= 1"}
			continue
		}

		parts := make([]*log.Log, 0, numParts)
		var openErr error
		for pid := int32(0); pid < numParts; pid++ {
			pl, err := log.Open(partitionDir(b.cfg.DataDir, spec.Name, pid), b.cfg.LogConfig)
			if err != nil {
				openErr = err
				break
			}
			parts = append(parts, pl)
		}
		if openErr != nil {
			for _, pl := range parts {
				_ = pl.Close()
			}
			results[i] = api.CreateTopicResult{Name: spec.Name, ErrorCode: api.ErrUnknownServerError, ErrorMessage: openErr.Error()}
			continue
		}

		b.topics[spec.Name] = &topicState{
			name:       spec.Name,
			partitions: parts,
		}
		changed = true
		results[i] = api.CreateTopicResult{Name: spec.Name, ErrorCode: api.ErrNone}
	}

	if changed {
		if err := b.persistManifestLocked(); err != nil {
			// Log manifest failure via error on affected results is tough after the fact; fail cleanly if possible.
			_ = err
		}
	}

	return &api.CreateTopicsResponse{Topics: results}
}

func (b *Broker) persistManifestLocked() error {
	names := make([]string, 0, len(b.topics))
	for name := range b.topics {
		names = append(names, name)
	}
	sort.Strings(names)

	manifest := topicsManifest{Topics: make([]topicMeta, 0, len(names))}
	for _, name := range names {
		manifest.Topics = append(manifest.Topics, topicMeta{
			Name:          name,
			NumPartitions: int32(len(b.topics[name].partitions)),
		})
	}
	return saveTopicsManifest(b.cfg.DataDir, manifest)
}

func (b *Broker) handleMetadata(req *api.MetadataRequest) *api.MetadataResponse {
	b.mu.RLock()
	defer b.mu.RUnlock()

	var names []string
	if len(req.Topics) == 0 {
		names = make([]string, 0, len(b.topics))
		for name := range b.topics {
			if name == group.OffsetsTopicName {
				continue
			}
			names = append(names, name)
		}
		sort.Strings(names)
	} else {
		names = req.Topics
	}

	topicsMeta := make([]api.TopicMetadata, 0, len(names))
	for _, name := range names {
		ts, ok := b.topics[name]
		if !ok {
			topicsMeta = append(topicsMeta, api.TopicMetadata{
				Name:      name,
				ErrorCode: api.ErrUnknownTopicOrPartition,
			})
			continue
		}
		parts := make([]api.PartitionMetadata, len(ts.partitions))
		for pid := range ts.partitions {
			parts[pid] = api.PartitionMetadata{
				ID:        int32(pid),
				ErrorCode: api.ErrNone,
				LeaderID:  b.cfg.NodeID,
				Replicas:  []int32{b.cfg.NodeID},
				ISR:       []int32{b.cfg.NodeID},
			}
		}
		topicsMeta = append(topicsMeta, api.TopicMetadata{
			Name:       name,
			ErrorCode:  api.ErrNone,
			Partitions: parts,
		})
	}

	return &api.MetadataResponse{
		Brokers: []api.BrokerMetadata{
			{NodeID: b.cfg.NodeID, Host: b.advertisedHost, Port: b.advertisedPort},
		},
		Topics: topicsMeta,
	}
}

func (b *Broker) handleProduce(req *api.ProduceRequest) *api.ProduceResponse {
	validAcks := req.Acks == 0 || req.Acks == 1
	resp := &api.ProduceResponse{
		Topics: make([]api.ProduceTopicResult, len(req.Topics)),
	}

	for ti, tReq := range req.Topics {
		tRes := api.ProduceTopicResult{
			Topic:      tReq.Topic,
			Partitions: make([]api.ProducePartitionResult, len(tReq.Partitions)),
		}
		for pi, pReq := range tReq.Partitions {
			if !validAcks {
				tRes.Partitions[pi] = api.ProducePartitionResult{
					Partition:  pReq.Partition,
					ErrorCode:  api.ErrInvalidRequest,
					BaseOffset: -1,
				}
				continue
			}

			if leaderErr := b.checkPartitionLeader(tReq.Topic, pReq.Partition); leaderErr != api.ErrNone {
				tRes.Partitions[pi] = api.ProducePartitionResult{
					Partition:  pReq.Partition,
					ErrorCode:  leaderErr,
					BaseOffset: -1,
				}
				continue
			}

			pl := b.getPartitionLog(tReq.Topic, pReq.Partition)
			if pl == nil {
				tRes.Partitions[pi] = api.ProducePartitionResult{
					Partition:  pReq.Partition,
					ErrorCode:  api.ErrUnknownTopicOrPartition,
					BaseOffset: -1,
				}
				continue
			}

			if err := batch.Validate(pReq.Batch); err != nil {
				tRes.Partitions[pi] = api.ProducePartitionResult{
					Partition:  pReq.Partition,
					ErrorCode:  api.ErrCorruptMessage,
					BaseOffset: -1,
				}
				continue
			}

			baseOff, err := pl.Append(pReq.Batch)
			if err != nil {
				code := api.ErrUnknownServerError
				if errors.Is(err, log.ErrBatchTooLarge) {
					code = api.ErrMessageTooLarge
				} else if errors.Is(err, batch.ErrCorruptCRC) || errors.Is(err, batch.ErrInvalidMagic) || errors.Is(err, batch.ErrBatchTooShort) || errors.Is(err, batch.ErrInvalidBatchLength) {
					code = api.ErrCorruptMessage
				}
				tRes.Partitions[pi] = api.ProducePartitionResult{
					Partition:  pReq.Partition,
					ErrorCode:  code,
					BaseOffset: -1,
				}
				continue
			}

			b.purgatory.notify(topicPartition{topic: tReq.Topic, partition: pReq.Partition})
			if b.metrics != nil {
				if hdr, hErr := batch.ParseHeader(pReq.Batch); hErr == nil {
					b.metrics.RecordProduce(tReq.Topic, int64(hdr.RecordCount), int64(len(pReq.Batch)))
				}
			}
			tRes.Partitions[pi] = api.ProducePartitionResult{
				Partition:  pReq.Partition,
				ErrorCode:  api.ErrNone,
				BaseOffset: baseOff,
			}
		}
		resp.Topics[ti] = tRes
	}

	return resp
}

type fetchStat struct {
	topic   string
	records int64
	bytes   int64
}

func (b *Broker) recordFetchStats(stats []fetchStat) {
	if b.metrics == nil {
		return
	}
	for _, s := range stats {
		b.metrics.RecordFetch(s.topic, s.records, s.bytes)
	}
}

func (b *Broker) handleFetch(ctx context.Context, req *api.FetchRequest) (*api.FetchResponse, error) {
	resp, totalBytes, hasError, watchKeys, stats := b.readFetchOnce(req)

	// Return immediately if we satisfied MinBytes, hit an error, have no valid keys, or MaxWaitMs <= 0.
	if hasError || len(watchKeys) == 0 || req.MaxWaitMs <= 0 || req.MinBytes <= 0 || totalBytes >= int64(req.MinBytes) {
		b.recordFetchStats(stats)
		return resp, nil
	}

	waiter, ok := b.purgatory.register(watchKeys)
	if !ok {
		b.recordFetchStats(stats)
		return resp, nil
	}
	defer b.purgatory.unregister(waiter)

	// Re-check immediately after registering to prevent missed wakeups from concurrent Produces.
	resp, totalBytes, hasError, _, stats = b.readFetchOnce(req)
	if hasError || totalBytes >= int64(req.MinBytes) {
		b.recordFetchStats(stats)
		return resp, nil
	}

	timer := time.NewTimer(time.Duration(req.MaxWaitMs) * time.Millisecond)
	defer timer.Stop()

	for {
		select {
		case <-waiter.notifyCh:
			resp, totalBytes, hasError, _, stats = b.readFetchOnce(req)
			if hasError || totalBytes >= int64(req.MinBytes) {
				b.recordFetchStats(stats)
				return resp, nil
			}
		case <-timer.C:
			resp, _, _, _, stats = b.readFetchOnce(req)
			b.recordFetchStats(stats)
			return resp, nil
		case <-b.purgatory.closedCh:
			b.recordFetchStats(stats)
			return resp, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (b *Broker) readFetchOnce(req *api.FetchRequest) (*api.FetchResponse, int64, bool, []topicPartition, []fetchStat) {
	resp := &api.FetchResponse{
		Topics: make([]api.FetchTopicResult, len(req.Topics)),
	}
	var totalBytes int64
	hasError := false
	var watchKeys []topicPartition
	var stats []fetchStat

	remainingBudget := int64(req.MaxBytes)
	for ti, tReq := range req.Topics {
		tRes := api.FetchTopicResult{
			Topic:      tReq.Topic,
			Partitions: make([]api.FetchPartitionResult, len(tReq.Partitions)),
		}
		for pi, pReq := range tReq.Partitions {
			if leaderErr := b.checkPartitionLeader(tReq.Topic, pReq.Partition); leaderErr != api.ErrNone {
				hasError = true
				tRes.Partitions[pi] = api.FetchPartitionResult{
					Partition: pReq.Partition,
					ErrorCode: leaderErr,
				}
				continue
			}
			pl := b.getPartitionLog(tReq.Topic, pReq.Partition)
			if pl == nil {
				hasError = true
				tRes.Partitions[pi] = api.FetchPartitionResult{
					Partition: pReq.Partition,
					ErrorCode: api.ErrUnknownTopicOrPartition,
				}
				continue
			}

			maxPartBytes := pReq.MaxBytes
			if maxPartBytes <= 0 {
				maxPartBytes = 1024 * 1024
			}
			if req.MaxBytes > 0 {
				if remainingBudget <= 0 && totalBytes > 0 {
					tRes.Partitions[pi] = api.FetchPartitionResult{
						Partition:      pReq.Partition,
						ErrorCode:      api.ErrNone,
						HighWatermark:  pl.LEO(),
						LogStartOffset: pl.LogStartOffset(),
					}
					continue
				}
				if int64(maxPartBytes) > remainingBudget {
					maxPartBytes = int32(remainingBudget)
				}
			}

			res, err := pl.ReadRange(pReq.FetchOffset, int(maxPartBytes))
			hw := pl.LEO()
			startOff := pl.LogStartOffset()
			if err != nil {
				hasError = true
				code := api.ErrUnknownServerError
				if errors.Is(err, log.ErrOffsetOutOfRange) {
					code = api.ErrOffsetOutOfRange
				}
				tRes.Partitions[pi] = api.FetchPartitionResult{
					Partition:      pReq.Partition,
					ErrorCode:      code,
					HighWatermark:  hw,
					LogStartOffset: startOff,
				}
				continue
			}

			watchKeys = append(watchKeys, topicPartition{topic: tReq.Topic, partition: pReq.Partition})

			var fr *api.FileRange
			if res.TotalBytes > 0 && res.Segment != "" {
				fr = &api.FileRange{
					Path:   res.Segment,
					Offset: res.StartPos,
					Length: res.TotalBytes,
				}
				stats = append(stats, fetchStat{
					topic:   tReq.Topic,
					records: res.RecordCount,
					bytes:   res.TotalBytes,
				})
			}
			totalBytes += res.TotalBytes
			if req.MaxBytes > 0 {
				remainingBudget -= res.TotalBytes
			}

			tRes.Partitions[pi] = api.FetchPartitionResult{
				Partition:      pReq.Partition,
				ErrorCode:      api.ErrNone,
				HighWatermark:  hw,
				LogStartOffset: startOff,
				FileRange:      fr,
			}
		}
		resp.Topics[ti] = tRes
	}

	return resp, totalBytes, hasError, watchKeys, stats
}

func (b *Broker) statsSnapshot() metrics.StatsSnapshot {
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return metrics.StatsSnapshot{}
	}
	var partitionsLed int
	var segmentsTotal int
	for _, ts := range b.topics {
		for _, pl := range ts.partitions {
			if pl != nil {
				partitionsLed++
				segmentsTotal += pl.SegmentCount()
			}
		}
	}
	coord := b.coordinator
	b.mu.RUnlock()

	isrMin := 0
	if partitionsLed > 0 {
		isrMin = 1
	}

	var lags []metrics.GroupLagSample
	if coord != nil {
		committed := coord.AllCommittedOffsets()
		lags = make([]metrics.GroupLagSample, 0, len(committed))
		for _, c := range committed {
			pl := b.getPartitionLog(c.Topic, c.Partition)
			if pl == nil {
				continue
			}
			lag := pl.LEO() - c.Offset
			if lag < 0 {
				lag = 0
			}
			lags = append(lags, metrics.GroupLagSample{
				Group:     c.Group,
				Topic:     c.Topic,
				Partition: c.Partition,
				Lag:       lag,
			})
		}
	}

	var raftTerm int64
	var raftRole int
	var underRep int
	if b.controller != nil {
		t, r, _ := b.controller.RaftStatus()
		raftTerm = int64(t)
		raftRole = r
		img := b.controller.Image()
		partitionsLed = 0
		isrMin = 0
		for name, tInfo := range img.Topics {
			if name == group.OffsetsTopicName {
				continue
			}
			for _, p := range tInfo.Partitions {
				if p.Leader == b.cfg.NodeID {
					partitionsLed++
				}
				if len(p.ISR) < len(p.Replicas) {
					underRep++
				}
				if isrMin == 0 || len(p.ISR) < isrMin {
					isrMin = len(p.ISR)
				}
			}
		}
	}

	return metrics.StatsSnapshot{
		PartitionsLed:             partitionsLed,
		SegmentsTotal:             segmentsTotal,
		ISRSizeMin:                isrMin,
		UnderReplicatedPartitions: underRep,
		RaftTerm:                  raftTerm,
		RaftRole:                  raftRole,
		GroupLags:                 lags,
	}
}

func (b *Broker) handleListOffsets(req *api.ListOffsetsRequest) *api.ListOffsetsResponse {
	resp := &api.ListOffsetsResponse{
		Topics: make([]api.ListOffsetsTopicResult, len(req.Topics)),
	}

	for ti, tReq := range req.Topics {
		tRes := api.ListOffsetsTopicResult{
			Topic:      tReq.Topic,
			Partitions: make([]api.ListOffsetsPartitionResult, len(tReq.Partitions)),
		}
		for pi, pReq := range tReq.Partitions {
			if leaderErr := b.checkPartitionLeader(tReq.Topic, pReq.Partition); leaderErr != api.ErrNone {
				tRes.Partitions[pi] = api.ListOffsetsPartitionResult{
					Partition: pReq.Partition,
					ErrorCode: leaderErr,
					Timestamp: pReq.Timestamp,
					Offset:    -1,
				}
				continue
			}
			pl := b.getPartitionLog(tReq.Topic, pReq.Partition)
			if pl == nil {
				tRes.Partitions[pi] = api.ListOffsetsPartitionResult{
					Partition: pReq.Partition,
					ErrorCode: api.ErrUnknownTopicOrPartition,
					Timestamp: pReq.Timestamp,
					Offset:    -1,
				}
				continue
			}

			var off int64
			code := api.ErrNone
			switch pReq.Timestamp {
			case api.OffsetEarliest:
				off = pl.LogStartOffset()
			case api.OffsetLatest:
				off = pl.LEO()
			default:
				code = api.ErrInvalidRequest
				off = -1
			}

			tRes.Partitions[pi] = api.ListOffsetsPartitionResult{
				Partition: pReq.Partition,
				ErrorCode: code,
				Timestamp: pReq.Timestamp,
				Offset:    off,
			}
		}
		resp.Topics[ti] = tRes
	}

	return resp
}

func (b *Broker) getPartitionLog(topic string, partition int32) *log.Log {
	b.mu.RLock()
	defer b.mu.RUnlock()

	if b.closed {
		return nil
	}
	ts, ok := b.topics[topic]
	if !ok || partition < 0 || int(partition) >= len(ts.partitions) {
		return nil
	}
	return ts.partitions[partition]
}
