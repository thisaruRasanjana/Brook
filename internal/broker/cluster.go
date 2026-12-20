package broker

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/controller"
	"github.com/brook/internal/group"
	"github.com/brook/internal/log"
)

// NotifyMetadataUpdate signals the broker to reconcile local partition logs with the latest
// controller MetadataImage. Intended to be wired into controller.Config.OnUpdate.
func (b *Broker) NotifyMetadataUpdate(img controller.MetadataImage) {
	_ = b.applyMetadataImage(img)
	select {
	case b.metaNotifyCh <- struct{}{}:
	default:
	}
}

func (b *Broker) applyMetadataImage(img controller.MetadataImage) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return nil
	}

	changed := false
	for name, tInfo := range img.Topics {
		if name == group.OffsetsTopicName {
			continue
		}
		maxPID := int32(-1)
		for pid := range tInfo.Partitions {
			if pid > maxPID {
				maxPID = pid
			}
		}
		if maxPID < 0 {
			continue
		}

		ts, exists := b.topics[name]
		if !exists {
			ts = &topicState{
				name:       name,
				partitions: make([]*log.Log, maxPID+1),
			}
			b.topics[name] = ts
			changed = true
		} else if int32(len(ts.partitions)) <= maxPID {
			grown := make([]*log.Log, maxPID+1)
			copy(grown, ts.partitions)
			ts.partitions = grown
		}

		for pid, pInfo := range tInfo.Partitions {
			if ts.partitions[pid] != nil {
				continue
			}
			if !containsNode(pInfo.Replicas, b.cfg.NodeID) {
				continue
			}
			pl, err := log.Open(partitionDir(b.cfg.DataDir, name, pid), b.cfg.LogConfig)
			if err != nil {
				return fmt.Errorf("broker: open replica %s-%d: %w", name, pid, err)
			}
			ts.partitions[pid] = pl
		}
	}

	if changed {
		_ = b.persistManifestLocked()
	}
	return nil
}

func (b *Broker) clusterLoop() {
	defer b.clusterWg.Done()

	sessionTimeout := b.cfg.BrokerSessionTimeout
	if sessionTimeout <= 0 {
		sessionTimeout = 2 * time.Second
	}
	hbInterval := sessionTimeout / 3
	if hbInterval < 30*time.Millisecond {
		hbInterval = 30 * time.Millisecond
	}

	var (
		registered  bool
		brokerEpoch int64
	)

	ticker := time.NewTicker(hbInterval)
	defer ticker.Stop()

	tryStep := func() {
		// Keep local replicas synced with applied controller state.
		_ = b.applyMetadataImage(b.controller.Image())

		leaderID := b.controller.LeaderID()
		if leaderID == 0 {
			return
		}

		ctx, cancel := context.WithTimeout(context.Background(), sessionTimeout)
		defer cancel()

		if !registered {
			resp, err := b.sendToController(ctx, &api.BrokerRegistrationRequest{
				NodeID: b.cfg.NodeID,
				Host:   b.advertisedHost,
				Port:   b.advertisedPort,
			})
			if err != nil {
				return
			}
			regResp := resp.(*api.BrokerRegistrationResponse)
			if regResp.ErrorCode == api.ErrNone {
				registered = true
				brokerEpoch = regResp.BrokerEpoch
			}
			return
		}

		resp, err := b.sendToController(ctx, &api.BrokerHeartbeatRequest{
			NodeID:      b.cfg.NodeID,
			BrokerEpoch: brokerEpoch,
		})
		if err != nil {
			registered = false
			return
		}
		hbResp := resp.(*api.BrokerHeartbeatResponse)
		if hbResp.ErrorCode == api.ErrNotController {
			// Re-register or heartbeat against new controller on next cycle.
			return
		}
		if hbResp.ErrorCode != api.ErrNone || hbResp.Fenced {
			registered = false
		}
	}

	tryStep()
	for {
		select {
		case <-b.clusterStopCh:
			return
		case <-b.metaNotifyCh:
			_ = b.applyMetadataImage(b.controller.Image())
		case <-ticker.C:
			tryStep()
		}
	}
}

func (b *Broker) sendToController(ctx context.Context, req api.Request) (api.Response, error) {
	if b.controller.IsLeader() {
		switch r := req.(type) {
		case *api.BrokerRegistrationRequest:
			return b.controller.RegisterBroker(ctx, r), nil
		case *api.BrokerHeartbeatRequest:
			return b.controller.HeartbeatBroker(r), nil
		case *api.CreateTopicsRequest:
			return b.createTopicsAsController(ctx, r), nil
		}
	}

	leaderID := b.controller.LeaderID()
	if leaderID == 0 {
		return nil, api.ErrCoordinatorNotAvailable
	}
	addr := b.peerBrokerAddr(leaderID)
	if addr == "" || b.cfg.PeerCall == nil {
		return nil, fmt.Errorf("broker: no peer address/caller for controller %d", leaderID)
	}
	return b.cfg.PeerCall(ctx, addr, req)
}

func (b *Broker) peerBrokerAddr(nodeID int32) string {
	if b.cfg.PeerAddrs != nil {
		if addr, ok := b.cfg.PeerAddrs[nodeID]; ok && addr != "" {
			return addr
		}
	}
	img := b.controller.Image()
	if info, ok := img.Brokers[nodeID]; ok && info.Host != "" && info.Port > 0 {
		return fmt.Sprintf("%s:%d", info.Host, info.Port)
	}
	return ""
}

func (b *Broker) createTopicsAsController(ctx context.Context, req *api.CreateTopicsRequest) *api.CreateTopicsResponse {
	results := make([]api.CreateTopicResult, len(req.Topics))
	for i, spec := range req.Topics {
		if err := validateTopicName(spec.Name); err != nil {
			results[i] = api.CreateTopicResult{Name: spec.Name, ErrorCode: api.ErrInvalidTopicException, ErrorMessage: err.Error()}
			continue
		}
		numParts := spec.NumPartitions
		if numParts == 0 {
			numParts = b.cfg.DefaultPartitions
		}
		rf := spec.ReplicationFactor
		if rf <= 0 {
			rf = b.cfg.DefaultReplicationFactor
			if rf <= 0 {
				rf = 1
			}
		}
		results[i] = b.controller.CreateTopic(ctx, spec.Name, numParts, rf)
	}
	_ = b.applyMetadataImage(b.controller.Image())
	return &api.CreateTopicsResponse{Topics: results}
}

func (b *Broker) handleClusterCreateTopics(ctx context.Context, req *api.CreateTopicsRequest) *api.CreateTopicsResponse {
	// Retry forwarding across brief controller elections until ctx expires.
	deadlineCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		deadlineCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}

	for {
		if b.controller.IsLeader() {
			return b.createTopicsAsController(deadlineCtx, req)
		}

		resp, err := b.sendToController(deadlineCtx, req)
		if err == nil {
			ctResp := resp.(*api.CreateTopicsResponse)
			retryNotController := false
			for _, res := range ctResp.Topics {
				if res.ErrorCode == api.ErrNotController {
					retryNotController = true
					break
				}
			}
			if !retryNotController {
				// Wait briefly for the local Raft applyLoop to apply created topics.
				for _, res := range ctResp.Topics {
					if res.ErrorCode == api.ErrNone {
						b.waitTopicApplied(deadlineCtx, res.Name)
					}
				}
				_ = b.applyMetadataImage(b.controller.Image())
				return ctResp
			}
		}

		if deadlineCtx.Err() != nil {
			results := make([]api.CreateTopicResult, len(req.Topics))
			for i, spec := range req.Topics {
				msg := "controller unavailable"
				if err != nil {
					msg = err.Error()
				}
				results[i] = api.CreateTopicResult{
					Name:         spec.Name,
					ErrorCode:    api.ErrNotController,
					ErrorMessage: msg,
				}
			}
			return &api.CreateTopicsResponse{Topics: results}
		}
		time.Sleep(30 * time.Millisecond)
	}
}

func (b *Broker) waitTopicApplied(ctx context.Context, topic string) {
	for ctx.Err() == nil {
		img := b.controller.Image()
		if _, ok := img.Topics[topic]; ok {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func (b *Broker) handleClusterMetadata(req *api.MetadataRequest) *api.MetadataResponse {
	img := b.controller.Image()

	// Collect unfenced registered brokers; fall back to local broker if none registered yet.
	var brokers []api.BrokerMetadata
	var brokerIDs []int32
	for id, br := range img.Brokers {
		if !br.Fenced {
			brokerIDs = append(brokerIDs, id)
		}
	}
	sort.Slice(brokerIDs, func(i, j int) bool { return brokerIDs[i] < brokerIDs[j] })
	for _, id := range brokerIDs {
		br := img.Brokers[id]
		brokers = append(brokers, api.BrokerMetadata{NodeID: br.NodeID, Host: br.Host, Port: br.Port})
	}
	if len(brokers) == 0 {
		brokers = []api.BrokerMetadata{{NodeID: b.cfg.NodeID, Host: b.advertisedHost, Port: b.advertisedPort}}
	}

	var names []string
	if len(req.Topics) == 0 {
		for name := range img.Topics {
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
		tInfo, ok := img.Topics[name]
		if !ok {
			topicsMeta = append(topicsMeta, api.TopicMetadata{
				Name:      name,
				ErrorCode: api.ErrUnknownTopicOrPartition,
			})
			continue
		}
		pids := make([]int32, 0, len(tInfo.Partitions))
		for pid := range tInfo.Partitions {
			pids = append(pids, pid)
		}
		sort.Slice(pids, func(i, j int) bool { return pids[i] < pids[j] })

		parts := make([]api.PartitionMetadata, len(pids))
		for i, pid := range pids {
			p := tInfo.Partitions[pid]
			pErr := api.ErrNone
			if p.Leader < 0 {
				pErr = api.ErrNotLeaderForPartition
			}
			parts[i] = api.PartitionMetadata{
				ID:        p.ID,
				ErrorCode: pErr,
				LeaderID:  p.Leader,
				Replicas:  append([]int32(nil), p.Replicas...),
				ISR:       append([]int32(nil), p.ISR...),
			}
		}
		topicsMeta = append(topicsMeta, api.TopicMetadata{
			Name:       name,
			ErrorCode:  api.ErrNone,
			Partitions: parts,
		})
	}

	return &api.MetadataResponse{
		Brokers: brokers,
		Topics:  topicsMeta,
	}
}

func (b *Broker) checkPartitionLeader(topic string, partition int32) api.ErrorCode {
	if b.controller == nil || topic == group.OffsetsTopicName {
		return api.ErrNone
	}
	img := b.controller.Image()
	tInfo, ok := img.Topics[topic]
	if !ok {
		return api.ErrUnknownTopicOrPartition
	}
	pInfo, ok := tInfo.Partitions[partition]
	if !ok {
		return api.ErrUnknownTopicOrPartition
	}
	if pInfo.Leader != b.cfg.NodeID {
		return api.ErrNotLeaderForPartition
	}
	return api.ErrNone
}

func containsNode(nodes []int32, id int32) bool {
	for _, n := range nodes {
		if n == id {
			return true
		}
	}
	return false
}
