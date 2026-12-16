package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/group"
)

// GroupRecord pairs a ConsumedRecord with the topic and partition it came from.
type GroupRecord struct {
	Topic     string
	Partition int32
	ConsumedRecord
}

// GroupConfig configures a GroupConsumer.
type GroupConfig struct {
	GroupID           string
	Topics            []string
	Assignor          string        // "range" (default) or "roundrobin"
	SessionTimeout    time.Duration // default 6s
	RebalanceTimeout  time.Duration // default 10s
	HeartbeatInterval time.Duration // default 1s
	InitialOffset     int64         // OffsetEarliest (default) or OffsetLatest
}

func (c GroupConfig) withDefaults() GroupConfig {
	if c.Assignor == "" {
		c.Assignor = "range"
	}
	if c.SessionTimeout <= 0 {
		c.SessionTimeout = 6 * time.Second
	}
	if c.RebalanceTimeout <= 0 {
		c.RebalanceTimeout = 10 * time.Second
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 1 * time.Second
	}
	if c.InitialOffset != OffsetEarliest && c.InitialOffset != OffsetLatest {
		c.InitialOffset = OffsetEarliest
	}
	return c
}

type topicPartition struct {
	topic     string
	partition int32
}

// --- Low-level Group RPC helpers on Client ---

// FindCoordinator queries the coordinator endpoint for groupID.
func (c *Client) FindCoordinator(ctx context.Context, groupID string) (*api.FindCoordinatorResponse, error) {
	resp, err := c.do(ctx, 0, &api.FindCoordinatorRequest{Key: groupID})
	if err != nil {
		return nil, err
	}
	return resp.(*api.FindCoordinatorResponse), nil
}

// JoinGroup sends a JoinGroupRequest to the coordinator.
func (c *Client) JoinGroup(ctx context.Context, req *api.JoinGroupRequest) (*api.JoinGroupResponse, error) {
	extra := time.Duration(req.RebalanceTimeoutMs) * time.Millisecond
	resp, err := c.do(ctx, extra, req)
	if err != nil {
		return nil, err
	}
	return resp.(*api.JoinGroupResponse), nil
}

// SyncGroup sends a SyncGroupRequest to the coordinator.
func (c *Client) SyncGroup(ctx context.Context, req *api.SyncGroupRequest) (*api.SyncGroupResponse, error) {
	resp, err := c.do(ctx, 5*time.Second, req)
	if err != nil {
		return nil, err
	}
	return resp.(*api.SyncGroupResponse), nil
}

// Heartbeat sends a HeartbeatRequest to the coordinator.
func (c *Client) Heartbeat(ctx context.Context, req *api.HeartbeatRequest) (*api.HeartbeatResponse, error) {
	resp, err := c.do(ctx, 0, req)
	if err != nil {
		return nil, err
	}
	return resp.(*api.HeartbeatResponse), nil
}

// LeaveGroup sends a LeaveGroupRequest to the coordinator.
func (c *Client) LeaveGroup(ctx context.Context, req *api.LeaveGroupRequest) (*api.LeaveGroupResponse, error) {
	resp, err := c.do(ctx, 0, req)
	if err != nil {
		return nil, err
	}
	return resp.(*api.LeaveGroupResponse), nil
}

// OffsetCommit commits partition offsets for a consumer group.
func (c *Client) OffsetCommit(ctx context.Context, req *api.OffsetCommitRequest) (*api.OffsetCommitResponse, error) {
	resp, err := c.do(ctx, 0, req)
	if err != nil {
		return nil, err
	}
	return resp.(*api.OffsetCommitResponse), nil
}

// OffsetFetch retrieves committed offsets for a consumer group.
func (c *Client) OffsetFetch(ctx context.Context, req *api.OffsetFetchRequest) (*api.OffsetFetchResponse, error) {
	resp, err := c.do(ctx, 0, req)
	if err != nil {
		return nil, err
	}
	return resp.(*api.OffsetFetchResponse), nil
}

// --- High-level GroupConsumer ---

// GroupConsumer manages consumer group membership, rebalancing, heartbeating,
// partition fetching, and offset commits.
type GroupConsumer struct {
	addr string
	cfg  GroupConfig
	opts []Option

	mu           sync.Mutex
	coordClient  *Client
	dataClient   *Client
	joined       bool
	memberID     string
	generationID int32
	assignment   map[string][]int32
	cursors      map[topicPartition]int64
	closed       bool

	hbStop chan struct{}
	hbWg   sync.WaitGroup

	needsRejoin atomic.Bool
}

// NewGroupConsumer constructs a GroupConsumer targeting addr with cfg.
func NewGroupConsumer(addr string, cfg GroupConfig, opts ...Option) (*GroupConsumer, error) {
	if cfg.GroupID == "" {
		return nil, errors.New("client: GroupID is required")
	}
	if len(cfg.Topics) == 0 {
		return nil, errors.New("client: at least one topic is required")
	}
	cfg = cfg.withDefaults()
	if _, ok := group.LookupAssignor(cfg.Assignor); !ok {
		return nil, fmt.Errorf("client: unknown assignor %q", cfg.Assignor)
	}
	return &GroupConsumer{
		addr:       addr,
		cfg:        cfg,
		opts:       opts,
		assignment: make(map[string][]int32),
		cursors:    make(map[topicPartition]int64),
	}, nil
}

// Join joins or rejoins the consumer group, syncs assignments, resolves committed offsets,
// and starts the background heartbeat loop.
func (gc *GroupConsumer) Join(ctx context.Context) error {
	gc.stopHeartbeat()

	gc.mu.Lock()
	if gc.closed {
		gc.mu.Unlock()
		return errors.New("client: GroupConsumer closed")
	}
	if err := gc.ensureClientsLocked(ctx); err != nil {
		gc.mu.Unlock()
		return err
	}
	coord := gc.coordClient
	dataCli := gc.dataClient
	memberID := gc.memberID
	gc.mu.Unlock()

	subMeta := group.EncodeSubscription(group.Subscription{Topics: gc.cfg.Topics})
	protocols := []api.GroupProtocol{{Name: gc.cfg.Assignor, Metadata: subMeta}}

	var (
		genID       int32
		assigned    group.Assignment
		assignReady bool
	)

	for attempt := 0; attempt < 5; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		jResp, err := coord.JoinGroup(ctx, &api.JoinGroupRequest{
			GroupID:            gc.cfg.GroupID,
			SessionTimeoutMs:   int32(gc.cfg.SessionTimeout.Milliseconds()),
			RebalanceTimeoutMs: int32(gc.cfg.RebalanceTimeout.Milliseconds()),
			MemberID:           memberID,
			ProtocolType:       "consumer",
			Protocols:          protocols,
		})
		if err != nil {
			return err
		}
		if jResp.ErrorCode == api.ErrUnknownMemberID {
			memberID = ""
			continue
		}
		if jResp.ErrorCode == api.ErrRebalanceInProgress {
			continue
		}
		if jResp.ErrorCode != api.ErrNone {
			return jResp.ErrorCode
		}

		memberID = jResp.MemberID
		genID = jResp.GenerationID

		syncReq := &api.SyncGroupRequest{
			GroupID:      gc.cfg.GroupID,
			GenerationID: genID,
			MemberID:     memberID,
		}
		if jResp.LeaderID == memberID {
			assigns, err := gc.computeLeaderAssignments(ctx, dataCli, jResp.ProtocolName, jResp.Members)
			if err != nil {
				return err
			}
			syncReq.Assignments = assigns
		}

		sResp, err := coord.SyncGroup(ctx, syncReq)
		if err != nil {
			return err
		}
		if sResp.ErrorCode == api.ErrRebalanceInProgress {
			continue
		}
		if sResp.ErrorCode == api.ErrUnknownMemberID {
			memberID = ""
			continue
		}
		if sResp.ErrorCode != api.ErrNone {
			return sResp.ErrorCode
		}

		decoded, err := group.DecodeAssignment(sResp.Assignment)
		if err != nil {
			return err
		}
		assigned = decoded
		assignReady = true
		break
	}

	if !assignReady {
		return errors.New("client: failed to complete consumer group rebalance")
	}

	// Resolve committed offsets (or InitialOffset) for newly assigned partitions.
	fetchReqTopics := make([]api.OffsetFetchTopic, len(assigned.Topics))
	for i, t := range assigned.Topics {
		fetchReqTopics[i] = api.OffsetFetchTopic{Topic: t.Topic, Partitions: t.Partitions}
	}
	var ofResp *api.OffsetFetchResponse
	if len(fetchReqTopics) > 0 {
		var err error
		ofResp, err = coord.OffsetFetch(ctx, &api.OffsetFetchRequest{
			GroupID: gc.cfg.GroupID,
			Topics:  fetchReqTopics,
		})
		if err != nil {
			return err
		}
		if ofResp.ErrorCode != api.ErrNone {
			return ofResp.ErrorCode
		}
	}

	newAssign := make(map[string][]int32, len(assigned.Topics))
	newCursors := make(map[topicPartition]int64)
	if ofResp != nil {
		for _, t := range ofResp.Topics {
			parts := make([]int32, 0, len(t.Partitions))
			for _, p := range t.Partitions {
				if p.ErrorCode != api.ErrNone {
					return p.ErrorCode
				}
				off := p.Offset
				if off < 0 {
					resolved, err := dataCli.ListOffsets(ctx, t.Topic, p.Partition, gc.cfg.InitialOffset)
					if err != nil {
						return err
					}
					off = resolved
				}
				parts = append(parts, p.Partition)
				newCursors[topicPartition{topic: t.Topic, partition: p.Partition}] = off
			}
			sort.Slice(parts, func(i, j int) bool { return parts[i] < parts[j] })
			newAssign[t.Topic] = parts
		}
	}

	gc.mu.Lock()
	if gc.closed {
		gc.mu.Unlock()
		return errors.New("client: GroupConsumer closed")
	}
	gc.joined = true
	gc.memberID = memberID
	gc.generationID = genID
	gc.assignment = newAssign
	gc.cursors = newCursors
	gc.needsRejoin.Store(false)

	stopCh := make(chan struct{})
	gc.hbStop = stopCh
	gc.hbWg.Add(1)
	go gc.heartbeatLoop(stopCh, coord, memberID, genID)
	gc.mu.Unlock()

	return nil
}

func (gc *GroupConsumer) computeLeaderAssignments(ctx context.Context, dataCli *Client, protoName string, members []api.JoinedMember) ([]api.GroupAssignment, error) {
	assignor, ok := group.LookupAssignor(protoName)
	if !ok {
		return nil, fmt.Errorf("client: unsupported assignor %q", protoName)
	}

	subs := make(map[string]group.Subscription, len(members))
	topicSet := make(map[string]struct{})
	for _, m := range members {
		sub, err := group.DecodeSubscription(m.Metadata)
		if err != nil {
			return nil, err
		}
		subs[m.MemberID] = sub
		for _, t := range sub.Topics {
			topicSet[t] = struct{}{}
		}
	}

	topics := make([]string, 0, len(topicSet))
	for t := range topicSet {
		topics = append(topics, t)
	}
	sort.Strings(topics)

	meta, err := dataCli.Metadata(ctx, topics...)
	if err != nil {
		return nil, err
	}
	topicPartitions := make(map[string][]int32, len(meta.Topics))
	for _, tm := range meta.Topics {
		if tm.ErrorCode != api.ErrNone {
			continue
		}
		pids := make([]int32, len(tm.Partitions))
		for i, pm := range tm.Partitions {
			pids[i] = pm.ID
		}
		topicPartitions[tm.Name] = pids
	}

	plan := assignor.Assign(subs, topicPartitions)
	out := make([]api.GroupAssignment, 0, len(members))
	for _, m := range members {
		out = append(out, api.GroupAssignment{
			MemberID:   m.MemberID,
			Assignment: group.EncodeAssignment(plan[m.MemberID]),
		})
	}
	return out, nil
}

func (gc *GroupConsumer) heartbeatLoop(stopCh chan struct{}, coord *Client, memberID string, genID int32) {
	defer gc.hbWg.Done()
	ticker := time.NewTicker(gc.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			hbCtx, cancel := context.WithTimeout(context.Background(), gc.cfg.SessionTimeout)
			resp, err := coord.Heartbeat(hbCtx, &api.HeartbeatRequest{
				GroupID:      gc.cfg.GroupID,
				GenerationID: genID,
				MemberID:     memberID,
			})
			cancel()

			if err != nil {
				select {
				case <-stopCh:
					return
				default:
					gc.needsRejoin.Store(true)
					return
				}
			}
			if resp.ErrorCode == api.ErrRebalanceInProgress || resp.ErrorCode == api.ErrIllegalGeneration || resp.ErrorCode == api.ErrUnknownMemberID {
				if resp.ErrorCode == api.ErrUnknownMemberID {
					gc.mu.Lock()
					if gc.memberID == memberID {
						gc.memberID = ""
					}
					gc.mu.Unlock()
				}
				gc.needsRejoin.Store(true)
				return
			}
		}
	}
}

// Poll ensures the consumer has an active group assignment (rejoining if a rebalance occurred)
// and fetches records from all assigned partitions.
func (gc *GroupConsumer) Poll(ctx context.Context, maxWait time.Duration) ([]GroupRecord, error) {
	gc.mu.Lock()
	needJoin := !gc.joined || gc.needsRejoin.Load()
	gc.mu.Unlock()

	if needJoin {
		if err := gc.Join(ctx); err != nil {
			return nil, err
		}
	}

	gc.mu.Lock()
	if gc.closed {
		gc.mu.Unlock()
		return nil, errors.New("client: GroupConsumer closed")
	}
	if err := gc.ensureClientsLocked(ctx); err != nil {
		gc.mu.Unlock()
		return nil, err
	}
	dataCli := gc.dataClient
	cursors := make(map[topicPartition]int64, len(gc.cursors))
	for k, v := range gc.cursors {
		cursors[k] = v
	}
	gc.mu.Unlock()

	if len(cursors) == 0 {
		if maxWait > 0 {
			timer := time.NewTimer(maxWait)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return nil, nil
	}

	keys := make([]topicPartition, 0, len(cursors))
	for k := range cursors {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].topic != keys[j].topic {
			return keys[i].topic < keys[j].topic
		}
		return keys[i].partition < keys[j].partition
	})

	perPartWait := maxWait / time.Duration(len(keys))
	var out []GroupRecord
	for _, tp := range keys {
		res, err := dataCli.Fetch(ctx, tp.topic, tp.partition, cursors[tp], 1024*1024, 1, perPartWait)
		if err != nil {
			return out, err
		}
		for _, rec := range res.Records {
			out = append(out, GroupRecord{
				Topic:          tp.topic,
				Partition:      tp.partition,
				ConsumedRecord: rec,
			})
		}
		gc.mu.Lock()
		if _, ok := gc.cursors[tp]; ok && res.NextOffset > gc.cursors[tp] {
			gc.cursors[tp] = res.NextOffset
		}
		gc.mu.Unlock()
	}

	return out, nil
}

// Commit persists the current next-to-fetch offsets for all assigned partitions.
func (gc *GroupConsumer) Commit(ctx context.Context) error {
	gc.mu.Lock()
	if gc.closed {
		gc.mu.Unlock()
		return errors.New("client: GroupConsumer closed")
	}
	if !gc.joined {
		gc.mu.Unlock()
		return errors.New("client: cannot commit before joining group")
	}
	coord := gc.coordClient
	memberID := gc.memberID
	genID := gc.generationID

	byTopic := make(map[string][]api.OffsetCommitPartition)
	for tp, off := range gc.cursors {
		byTopic[tp.topic] = append(byTopic[tp.topic], api.OffsetCommitPartition{
			Partition: tp.partition,
			Offset:    off,
		})
	}
	gc.mu.Unlock()

	if len(byTopic) == 0 {
		return nil
	}

	topics := make([]api.OffsetCommitTopic, 0, len(byTopic))
	for name, parts := range byTopic {
		sort.Slice(parts, func(i, j int) bool { return parts[i].Partition < parts[j].Partition })
		topics = append(topics, api.OffsetCommitTopic{Topic: name, Partitions: parts})
	}
	sort.Slice(topics, func(i, j int) bool { return topics[i].Topic < topics[j].Topic })

	resp, err := coord.OffsetCommit(ctx, &api.OffsetCommitRequest{
		GroupID:      gc.cfg.GroupID,
		GenerationID: genID,
		MemberID:     memberID,
		Topics:       topics,
	})
	if err != nil {
		return err
	}
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			if p.ErrorCode != api.ErrNone {
				if p.ErrorCode == api.ErrRebalanceInProgress || p.ErrorCode == api.ErrIllegalGeneration {
					gc.needsRejoin.Store(true)
				}
				return p.ErrorCode
			}
		}
	}
	return nil
}

// Assignment returns a copy of the consumer's currently assigned partitions per topic.
func (gc *GroupConsumer) Assignment() map[string][]int32 {
	gc.mu.Lock()
	defer gc.mu.Unlock()
	out := make(map[string][]int32, len(gc.assignment))
	for t, parts := range gc.assignment {
		cp := make([]int32, len(parts))
		copy(cp, parts)
		out[t] = cp
	}
	return out
}

// Kill abruptly closes the consumer without sending LeaveGroup (simulates process crash).
func (gc *GroupConsumer) Kill() error {
	gc.stopHeartbeat()

	gc.mu.Lock()
	if gc.closed {
		gc.mu.Unlock()
		return nil
	}
	gc.closed = true
	coord := gc.coordClient
	dataCli := gc.dataClient
	gc.coordClient = nil
	gc.dataClient = nil
	gc.mu.Unlock()

	var firstErr error
	if coord != nil {
		firstErr = coord.Close()
	}
	if dataCli != nil {
		if err := dataCli.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Close stops heartbeating, sends LeaveGroup, and closes underlying connections.
func (gc *GroupConsumer) Close() error {
	gc.stopHeartbeat()

	gc.mu.Lock()
	if gc.closed {
		gc.mu.Unlock()
		return nil
	}
	gc.closed = true
	coord := gc.coordClient
	dataCli := gc.dataClient
	joined := gc.joined
	memberID := gc.memberID
	gc.coordClient = nil
	gc.dataClient = nil
	gc.mu.Unlock()

	if joined && coord != nil && memberID != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, _ = coord.LeaveGroup(ctx, &api.LeaveGroupRequest{
			GroupID:  gc.cfg.GroupID,
			MemberID: memberID,
		})
		cancel()
	}

	var firstErr error
	if coord != nil {
		firstErr = coord.Close()
	}
	if dataCli != nil {
		if err := dataCli.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (gc *GroupConsumer) stopHeartbeat() {
	gc.mu.Lock()
	stopCh := gc.hbStop
	gc.hbStop = nil
	gc.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
		gc.hbWg.Wait()
	}
}

func (gc *GroupConsumer) ensureClientsLocked(ctx context.Context) error {
	if gc.dataClient != nil && gc.dataClient.isClosed() {
		gc.dataClient = nil
	}
	if gc.coordClient != nil && gc.coordClient.isClosed() {
		gc.coordClient = nil
	}
	if gc.dataClient == nil {
		cli, err := Dial(ctx, gc.addr, gc.opts...)
		if err != nil {
			return err
		}
		gc.dataClient = cli
	}
	if gc.coordClient == nil {
		fcResp, err := gc.dataClient.FindCoordinator(ctx, gc.cfg.GroupID)
		if err != nil {
			return err
		}
		if fcResp.ErrorCode != api.ErrNone {
			return fcResp.ErrorCode
		}
		coordAddr := gc.addr
		if fcResp.Host != "" && fcResp.Port > 0 {
			coordAddr = net.JoinHostPort(fcResp.Host, strconv.Itoa(int(fcResp.Port)))
		}
		coordCli, err := Dial(ctx, coordAddr, gc.opts...)
		if err != nil {
			return err
		}
		gc.coordClient = coordCli
	}
	return nil
}
