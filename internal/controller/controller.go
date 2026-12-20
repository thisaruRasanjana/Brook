// Package controller implements the metadata state machine, broker registry, and partition leader elections.
package controller

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/raft"
)

// Config configures the KRaft-style replicated metadata controller.
type Config struct {
	NodeID               int32
	ClusterNodes         []int32
	BrokerSessionTimeout time.Duration
	OnUpdate             func(MetadataImage)
}

func (c Config) withDefaults() Config {
	if c.BrokerSessionTimeout <= 0 {
		c.BrokerSessionTimeout = 2 * time.Second
	}
	if len(c.ClusterNodes) == 0 && c.NodeID > 0 {
		c.ClusterNodes = []int32{c.NodeID}
	}
	return c
}

// Controller manages cluster metadata consensus over a Raft Node.
type Controller struct {
	cfg  Config
	raft *raft.Node

	mu           sync.RWMutex
	image        MetadataImage
	lastSeen     map[int32]time.Time
	wasLeader    bool
	applyCond    *sync.Cond
	closed       bool
	nextTopicIdx int

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// Start creates a Controller attached to raftNode and starts its apply and liveness loops.
func Start(cfg Config, raftNode *raft.Node) *Controller {
	cfg = cfg.withDefaults()
	c := &Controller{
		cfg:      cfg,
		raft:     raftNode,
		image:    newMetadataImage(),
		lastSeen: make(map[int32]time.Time),
		stopCh:   make(chan struct{}),
	}
	c.applyCond = sync.NewCond(&c.mu)

	c.wg.Add(2)
	go c.applyLoop()
	go c.livenessLoop()

	return c
}

// Close stops the controller background loops cleanly.
func (c *Controller) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.applyCond.Broadcast()
	c.mu.Unlock()

	close(c.stopCh)
	c.wg.Wait()
	return nil
}

// SetOnUpdate registers a callback invoked whenever a committed Raft entry updates MetadataImage.
func (c *Controller) SetOnUpdate(fn func(MetadataImage)) {
	c.mu.Lock()
	c.cfg.OnUpdate = fn
	c.mu.Unlock()
}

// Image returns a consistent snapshot of the locally applied metadata image.
func (c *Controller) Image() MetadataImage {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.image.Clone()
}

// IsLeader returns true if this controller node is currently the active Raft leader.
func (c *Controller) IsLeader() bool {
	_, role, _ := c.raft.Status()
	return role == raft.RoleLeader
}

// LeaderID returns the current controller leader's NodeID, or 0 if unknown.
func (c *Controller) LeaderID() int32 {
	_, _, leaderID := c.raft.Status()
	return leaderID
}

// RaftStatus returns the underlying Raft term and role integer for observability.
func (c *Controller) RaftStatus() (term uint64, role int, leaderID int32) {
	t, r, lid := c.raft.Status()
	return t, int(r), lid
}

// RegisterBroker handles BrokerRegistration requests on the active controller.
func (c *Controller) RegisterBroker(ctx context.Context, req *api.BrokerRegistrationRequest) *api.BrokerRegistrationResponse {
	_, role, leaderID := c.raft.Status()
	if role != raft.RoleLeader {
		return &api.BrokerRegistrationResponse{
			ErrorCode:    api.ErrNotController,
			ControllerID: leaderID,
		}
	}

	epoch := time.Now().UnixNano()
	payload, err := encodeCommand(Command{
		Type: cmdTypeRegisterBroker,
		RegisterBroker: &CmdRegisterBroker{
			NodeID: req.NodeID,
			Host:   req.Host,
			Port:   req.Port,
			Epoch:  epoch,
		},
	})
	if err != nil {
		return &api.BrokerRegistrationResponse{ErrorCode: api.ErrUnknownServerError, ControllerID: leaderID}
	}

	idx, err := c.raft.Propose(ctx, payload)
	if err != nil {
		code := api.ErrUnknownServerError
		if errors.Is(err, raft.ErrNotLeader) {
			code = api.ErrNotController
		}
		_, _, lid := c.raft.Status()
		return &api.BrokerRegistrationResponse{ErrorCode: code, ControllerID: lid}
	}

	if err := c.waitApplied(ctx, idx); err != nil {
		return &api.BrokerRegistrationResponse{ErrorCode: api.ErrUnknownServerError, ControllerID: c.LeaderID()}
	}

	c.mu.Lock()
	c.lastSeen[req.NodeID] = time.Now()
	c.mu.Unlock()

	return &api.BrokerRegistrationResponse{
		ErrorCode:    api.ErrNone,
		ControllerID: c.cfg.NodeID,
		BrokerEpoch:  epoch,
	}
}

// HeartbeatBroker handles BrokerHeartbeat requests on the active controller.
func (c *Controller) HeartbeatBroker(req *api.BrokerHeartbeatRequest) *api.BrokerHeartbeatResponse {
	_, role, leaderID := c.raft.Status()
	if role != raft.RoleLeader {
		return &api.BrokerHeartbeatResponse{
			ErrorCode:    api.ErrNotController,
			ControllerID: leaderID,
		}
	}

	c.mu.Lock()
	b, exists := c.image.Brokers[req.NodeID]
	fenced := !exists || b.Fenced || (req.BrokerEpoch != 0 && b.Epoch != req.BrokerEpoch)
	if !fenced {
		c.lastSeen[req.NodeID] = time.Now()
	}
	c.mu.Unlock()

	return &api.BrokerHeartbeatResponse{
		ErrorCode:    api.ErrNone,
		ControllerID: c.cfg.NodeID,
		Fenced:       fenced,
	}
}

// CreateTopic proposes balanced replica assignments for a new topic through Raft.
func (c *Controller) CreateTopic(ctx context.Context, name string, numPartitions int32, replicationFactor int16) api.CreateTopicResult {
	_, role, _ := c.raft.Status()
	if role != raft.RoleLeader {
		return api.CreateTopicResult{
			Name:         name,
			ErrorCode:    api.ErrNotController,
			ErrorMessage: fmt.Sprintf("not controller (leader=%d)", c.LeaderID()),
		}
	}
	if numPartitions < 1 {
		return api.CreateTopicResult{
			Name:         name,
			ErrorCode:    api.ErrInvalidPartitions,
			ErrorMessage: "num_partitions must be >= 1",
		}
	}

	c.mu.RLock()
	if _, exists := c.image.Topics[name]; exists {
		c.mu.RUnlock()
		return api.CreateTopicResult{
			Name:         name,
			ErrorCode:    api.ErrTopicAlreadyExists,
			ErrorMessage: "topic already exists",
		}
	}
	candidates := c.candidateBrokersLocked()
	startIdx := c.nextTopicIdx
	c.mu.RUnlock()

	rf := int(replicationFactor)
	if rf <= 0 {
		rf = 1
	}
	if rf > len(candidates) {
		return api.CreateTopicResult{
			Name:         name,
			ErrorCode:    api.ErrInvalidRequest,
			ErrorMessage: fmt.Sprintf("replication factor %d exceeds available brokers %d", rf, len(candidates)),
		}
	}

	assignments := make(map[int32][]int32, numPartitions)
	for p := int32(0); p < numPartitions; p++ {
		reps := make([]int32, rf)
		for r := 0; r < rf; r++ {
			reps[r] = candidates[(startIdx+int(p)+r)%len(candidates)]
		}
		assignments[p] = reps
	}

	payload, err := encodeCommand(Command{
		Type: cmdTypeCreateTopic,
		CreateTopic: &CmdCreateTopic{
			Name:       name,
			Partitions: assignments,
		},
	})
	if err != nil {
		return api.CreateTopicResult{Name: name, ErrorCode: api.ErrUnknownServerError, ErrorMessage: err.Error()}
	}

	idx, err := c.raft.Propose(ctx, payload)
	if err != nil {
		code := api.ErrUnknownServerError
		if errors.Is(err, raft.ErrNotLeader) {
			code = api.ErrNotController
		}
		return api.CreateTopicResult{Name: name, ErrorCode: code, ErrorMessage: err.Error()}
	}

	if err := c.waitApplied(ctx, idx); err != nil {
		return api.CreateTopicResult{Name: name, ErrorCode: api.ErrUnknownServerError, ErrorMessage: err.Error()}
	}

	c.mu.Lock()
	c.nextTopicIdx += int(numPartitions)
	c.mu.Unlock()

	return api.CreateTopicResult{Name: name, ErrorCode: api.ErrNone}
}

// AlterPartition updates a partition's ISR set through Raft if LeaderEpoch matches.
func (c *Controller) AlterPartition(ctx context.Context, req *api.AlterPartitionRequest) *api.AlterPartitionResponse {
	_, role, leaderID := c.raft.Status()
	if role != raft.RoleLeader {
		return &api.AlterPartitionResponse{
			ErrorCode:    api.ErrNotController,
			ControllerID: leaderID,
		}
	}
	if len(req.NewISR) == 0 {
		return &api.AlterPartitionResponse{
			ErrorCode:    api.ErrInvalidRequest,
			ControllerID: c.cfg.NodeID,
		}
	}

	c.mu.RLock()
	tInfo, ok := c.image.Topics[req.Topic]
	if !ok {
		c.mu.RUnlock()
		return &api.AlterPartitionResponse{
			ErrorCode:    api.ErrUnknownTopicOrPartition,
			ControllerID: c.cfg.NodeID,
		}
	}
	pInfo, ok := tInfo.Partitions[req.Partition]
	if !ok {
		c.mu.RUnlock()
		return &api.AlterPartitionResponse{
			ErrorCode:    api.ErrUnknownTopicOrPartition,
			ControllerID: c.cfg.NodeID,
		}
	}
	if pInfo.LeaderEpoch != req.LeaderEpoch {
		ep := pInfo.LeaderEpoch
		isr := append([]int32(nil), pInfo.ISR...)
		c.mu.RUnlock()
		return &api.AlterPartitionResponse{
			ErrorCode:    api.ErrFencedLeaderEpoch,
			ControllerID: c.cfg.NodeID,
			LeaderEpoch:  ep,
			ISR:          isr,
		}
	}
	curLeader := pInfo.Leader
	c.mu.RUnlock()

	payload, err := encodeCommand(Command{
		Type: cmdTypeAlterPartition,
		AlterPartition: &CmdAlterPartition{
			Topic:       req.Topic,
			Partition:   req.Partition,
			LeaderEpoch: req.LeaderEpoch,
			NewLeader:   curLeader,
			NewISR:      append([]int32(nil), req.NewISR...),
		},
	})
	if err != nil {
		return &api.AlterPartitionResponse{ErrorCode: api.ErrUnknownServerError, ControllerID: c.cfg.NodeID}
	}

	idx, err := c.raft.Propose(ctx, payload)
	if err != nil {
		code := api.ErrUnknownServerError
		if errors.Is(err, raft.ErrNotLeader) {
			code = api.ErrNotController
		}
		return &api.AlterPartitionResponse{ErrorCode: code, ControllerID: c.LeaderID()}
	}
	if err := c.waitApplied(ctx, idx); err != nil {
		return &api.AlterPartitionResponse{ErrorCode: api.ErrUnknownServerError, ControllerID: c.LeaderID()}
	}

	img := c.Image()
	updated := img.Topics[req.Topic].Partitions[req.Partition]
	return &api.AlterPartitionResponse{
		ErrorCode:    api.ErrNone,
		ControllerID: c.cfg.NodeID,
		LeaderEpoch:  updated.LeaderEpoch,
		ISR:          append([]int32(nil), updated.ISR...),
	}
}

func (c *Controller) candidateBrokersLocked() []int32 {
	var alive []int32
	for id, b := range c.image.Brokers {
		if !b.Fenced {
			alive = append(alive, id)
		}
	}
	if len(alive) > 0 {
		sort.Slice(alive, func(i, j int) bool { return alive[i] < alive[j] })
		return alive
	}
	out := append([]int32(nil), c.cfg.ClusterNodes...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (c *Controller) applyLoop() {
	defer c.wg.Done()
	applyCh := c.raft.ApplyCh()
	for {
		select {
		case <-c.stopCh:
			return
		case entry := <-applyCh:
			var cmd Command
			hasCmd := len(entry.Data) > 0
			if hasCmd {
				decoded, err := decodeCommand(entry.Data)
				if err != nil {
					continue
				}
				cmd = decoded
			}

			c.mu.Lock()
			if hasCmd {
				c.image.Apply(entry.Index, cmd)
			} else if entry.Index > c.image.Offset {
				c.image.Offset = entry.Index
			}
			snap := c.image.Clone()
			onUpdate := c.cfg.OnUpdate
			c.applyCond.Broadcast()
			c.mu.Unlock()

			if hasCmd && onUpdate != nil {
				onUpdate(snap)
			}
		}
	}
}

func (c *Controller) livenessLoop() {
	defer c.wg.Done()
	interval := c.cfg.BrokerSessionTimeout / 3
	if interval < 25*time.Millisecond {
		interval = 25 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-c.stopCh:
			return
		case <-ticker.C:
			_, role, _ := c.raft.Status()
			isLeader := role == raft.RoleLeader

			now := time.Now()
			var toFence []int32

			c.mu.Lock()
			if !isLeader {
				c.wasLeader = false
				c.mu.Unlock()
				continue
			}
			if !c.wasLeader {
				// Fresh controller term: grant all live brokers a full session window from now.
				c.wasLeader = true
				for id, b := range c.image.Brokers {
					if !b.Fenced {
						c.lastSeen[id] = now
					}
				}
				c.mu.Unlock()
				continue
			}

			for id, b := range c.image.Brokers {
				if b.Fenced {
					continue
				}
				seen, ok := c.lastSeen[id]
				if !ok {
					c.lastSeen[id] = now
					continue
				}
				if now.Sub(seen) > c.cfg.BrokerSessionTimeout {
					toFence = append(toFence, id)
				}
			}
			c.mu.Unlock()

			for _, id := range toFence {
				payload, err := encodeCommand(Command{
					Type:        cmdTypeFenceBroker,
					FenceBroker: &CmdFenceBroker{NodeID: id},
				})
				if err != nil {
					continue
				}
				pCtx, cancel := context.WithTimeout(context.Background(), time.Second)
				_, _ = c.raft.Propose(pCtx, payload)
				cancel()
			}
		}
	}
}

func (c *Controller) waitApplied(ctx context.Context, target uint64) error {
	stopCancel := context.AfterFunc(ctx, func() {
		c.mu.Lock()
		c.applyCond.Broadcast()
		c.mu.Unlock()
	})
	defer stopCancel()

	c.mu.Lock()
	defer c.mu.Unlock()
	for !c.closed && c.image.Offset < target {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		c.applyCond.Wait()
	}
	if c.closed {
		return errors.New("controller: closed")
	}
	return nil
}
