package group

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/log"
)

// State represents the lifecycle state of a consumer group.
type State int

const (
	StateEmpty State = iota
	StatePreparingRebalance
	StateCompletingRebalance
	StateStable
	StateDead
)

func (s State) String() string {
	switch s {
	case StateEmpty:
		return "Empty"
	case StatePreparingRebalance:
		return "PreparingRebalance"
	case StateCompletingRebalance:
		return "CompletingRebalance"
	case StateStable:
		return "Stable"
	case StateDead:
		return "Dead"
	default:
		return fmt.Sprintf("State(%d)", int(s))
	}
}

// Config configures the consumer group coordinator.
type Config struct {
	MinSessionTimeout     time.Duration
	MaxSessionTimeout     time.Duration
	RebalanceTimeout      time.Duration
	InitialRebalanceDelay time.Duration
}

// DefaultConfig returns sensible coordinator defaults.
func DefaultConfig() Config {
	return Config{
		MinSessionTimeout:     100 * time.Millisecond,
		MaxSessionTimeout:     5 * time.Minute,
		RebalanceTimeout:      10 * time.Second,
		InitialRebalanceDelay: 50 * time.Millisecond,
	}
}

func (c Config) withDefaults() Config {
	d := DefaultConfig()
	if c.MinSessionTimeout <= 0 {
		c.MinSessionTimeout = d.MinSessionTimeout
	}
	if c.MaxSessionTimeout <= 0 {
		c.MaxSessionTimeout = d.MaxSessionTimeout
	}
	if c.RebalanceTimeout <= 0 {
		c.RebalanceTimeout = d.RebalanceTimeout
	}
	if c.InitialRebalanceDelay < 0 {
		c.InitialRebalanceDelay = 0
	}
	return c
}

type memberState struct {
	memberID         string
	clientID         string
	sessionTimeout   time.Duration
	rebalanceTimeout time.Duration
	protocols        map[string][]byte
	protocolOrder    []string
	assignment       []byte

	sessionTimer *time.Timer
	sessionGen   uint64
}

func (m *memberState) supports(proto string) bool {
	_, ok := m.protocols[proto]
	return ok
}

type joinOutcome struct {
	resp *api.JoinGroupResponse
}

type syncOutcome struct {
	err        api.ErrorCode
	assignment []byte
}

type groupState struct {
	coord *Coordinator
	id    string

	mu                sync.Mutex
	state             State
	generationID      int32
	protocolType      string
	protocolName      string
	leaderID          string
	members           map[string]*memberState
	pendingJoins      map[string]chan joinOutcome
	pendingSyncs      map[string]chan syncOutcome
	rebalanceTimer    *time.Timer
	rebalanceGen      uint64
	initialWaitActive bool
	syncTimer         *time.Timer
	syncTimerGen      uint64
}

// Coordinator manages consumer groups, rebalancing, heartbeats, and offset commits.
type Coordinator struct {
	cfg           Config
	offsets       *offsetStore
	mu            sync.RWMutex
	groups        map[string]*groupState
	closed        bool
	nextMemberSeq atomic.Uint64
}

// NewCoordinator constructs a Coordinator backed by __consumer_offsets partition logs.
func NewCoordinator(cfg Config, offsetLogs []*log.Log) (*Coordinator, error) {
	store, err := newOffsetStore(offsetLogs)
	if err != nil {
		return nil, err
	}
	return &Coordinator{
		cfg:     cfg.withDefaults(),
		offsets: store,
		groups:  make(map[string]*groupState),
	}, nil
}

// Close shuts down the coordinator, stopping all timers and unblocking pending requests.
func (c *Coordinator) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	groups := make([]*groupState, 0, len(c.groups))
	for _, g := range c.groups {
		groups = append(groups, g)
	}
	c.mu.Unlock()

	for _, g := range groups {
		g.close()
	}
	return nil
}

// GroupState returns the current state and generation of groupID (useful for diagnostics and tests).
func (c *Coordinator) GroupState(groupID string) (State, int32, int) {
	c.mu.RLock()
	g, ok := c.groups[groupID]
	c.mu.RUnlock()
	if !ok {
		return StateEmpty, 0, 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.state, g.generationID, len(g.members)
}

// AllCommittedOffsets returns a snapshot of all latest committed offsets held by the coordinator.
func (c *Coordinator) AllCommittedOffsets() []CommittedOffsetSnapshot {
	if c == nil || c.offsets == nil {
		return nil
	}
	return c.offsets.snapshot()
}

func (c *Coordinator) getOrCreateGroup(groupID string) (*groupState, bool) {
	c.mu.RLock()
	if c.closed {
		c.mu.RUnlock()
		return nil, false
	}
	g, ok := c.groups[groupID]
	c.mu.RUnlock()
	if ok {
		return g, true
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, false
	}
	if g, ok := c.groups[groupID]; ok {
		return g, true
	}
	g = &groupState{
		coord:        c,
		id:           groupID,
		state:        StateEmpty,
		members:      make(map[string]*memberState),
		pendingJoins: make(map[string]chan joinOutcome),
		pendingSyncs: make(map[string]chan syncOutcome),
	}
	c.groups[groupID] = g
	return g, true
}

func (c *Coordinator) getGroup(groupID string) (*groupState, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return nil, false
	}
	g, ok := c.groups[groupID]
	return g, ok
}

// JoinGroup handles a member joining or rejoining a consumer group.
func (c *Coordinator) JoinGroup(ctx context.Context, clientID string, req *api.JoinGroupRequest) *api.JoinGroupResponse {
	if req.GroupID == "" {
		return &api.JoinGroupResponse{ErrorCode: api.ErrInvalidGroupID}
	}
	sessTimeout := time.Duration(req.SessionTimeoutMs) * time.Millisecond
	if sessTimeout < c.cfg.MinSessionTimeout || sessTimeout > c.cfg.MaxSessionTimeout {
		return &api.JoinGroupResponse{ErrorCode: api.ErrInvalidSessionTimeout}
	}
	if len(req.Protocols) == 0 {
		return &api.JoinGroupResponse{ErrorCode: api.ErrInconsistentGroupProtocol}
	}

	g, ok := c.getOrCreateGroup(req.GroupID)
	if !ok {
		return &api.JoinGroupResponse{ErrorCode: api.ErrCoordinatorNotAvailable}
	}

	rebalTimeout := time.Duration(req.RebalanceTimeoutMs) * time.Millisecond
	if rebalTimeout <= 0 || rebalTimeout > c.cfg.RebalanceTimeout {
		rebalTimeout = c.cfg.RebalanceTimeout
	}

	protoMap := make(map[string][]byte, len(req.Protocols))
	protoOrder := make([]string, 0, len(req.Protocols))
	for _, p := range req.Protocols {
		if _, dup := protoMap[p.Name]; !dup {
			protoOrder = append(protoOrder, p.Name)
		}
		meta := make([]byte, len(p.Metadata))
		copy(meta, p.Metadata)
		protoMap[p.Name] = meta
	}

	g.mu.Lock()
	if g.state == StateDead {
		g.mu.Unlock()
		return &api.JoinGroupResponse{ErrorCode: api.ErrCoordinatorNotAvailable}
	}

	memberID := req.MemberID
	if memberID == "" {
		prefix := clientID
		if prefix == "" {
			prefix = "consumer"
		}
		memberID = fmt.Sprintf("%s-%d", prefix, c.nextMemberSeq.Add(1))
	} else if _, exists := g.members[memberID]; !exists {
		g.mu.Unlock()
		return &api.JoinGroupResponse{ErrorCode: api.ErrUnknownMemberID}
	}

	if g.protocolType != "" && req.ProtocolType != "" && g.protocolType != req.ProtocolType {
		g.mu.Unlock()
		return &api.JoinGroupResponse{ErrorCode: api.ErrInconsistentGroupProtocol}
	}

	// Verify this member shares at least one protocol with existing members.
	if !g.protocolsCompatibleLocked(memberID, protoMap) {
		g.mu.Unlock()
		return &api.JoinGroupResponse{ErrorCode: api.ErrInconsistentGroupProtocol}
	}

	if g.protocolType == "" {
		g.protocolType = req.ProtocolType
	}

	m, exists := g.members[memberID]
	if !exists {
		m = &memberState{memberID: memberID}
		g.members[memberID] = m
	}
	m.clientID = clientID
	m.sessionTimeout = sessTimeout
	m.rebalanceTimeout = rebalTimeout
	m.protocols = protoMap
	m.protocolOrder = protoOrder
	g.stopMemberTimerLocked(m)

	// Cancel any prior pending join from this member if it retried.
	if prevCh, ok := g.pendingJoins[memberID]; ok {
		select {
		case prevCh <- joinOutcome{resp: &api.JoinGroupResponse{ErrorCode: api.ErrRebalanceInProgress}}:
		default:
		}
	}
	waitCh := make(chan joinOutcome, 1)
	g.pendingJoins[memberID] = waitCh

	wasEmpty := g.state == StateEmpty
	if g.state != StatePreparingRebalance {
		g.prepareRebalanceLocked(wasEmpty)
	}

	// Complete immediately once all members are waiting (unless still in initial join window).
	if !g.initialWaitActive && len(g.pendingJoins) == len(g.members) {
		g.completeJoinLocked()
	}
	g.mu.Unlock()

	select {
	case out := <-waitCh:
		return out.resp
	case <-ctx.Done():
		g.mu.Lock()
		if cur, ok := g.pendingJoins[memberID]; ok && cur == waitCh {
			delete(g.pendingJoins, memberID)
		}
		g.mu.Unlock()
		return &api.JoinGroupResponse{ErrorCode: api.ErrUnknownServerError}
	}
}

// SyncGroup distributes or retrieves partition assignments for the current generation.
func (c *Coordinator) SyncGroup(ctx context.Context, req *api.SyncGroupRequest) *api.SyncGroupResponse {
	if req.GroupID == "" {
		return &api.SyncGroupResponse{ErrorCode: api.ErrInvalidGroupID}
	}
	g, ok := c.getGroup(req.GroupID)
	if !ok {
		return &api.SyncGroupResponse{ErrorCode: api.ErrCoordinatorNotAvailable}
	}

	g.mu.Lock()
	if g.state == StateDead {
		g.mu.Unlock()
		return &api.SyncGroupResponse{ErrorCode: api.ErrCoordinatorNotAvailable}
	}
	m, exists := g.members[req.MemberID]
	if !exists {
		g.mu.Unlock()
		return &api.SyncGroupResponse{ErrorCode: api.ErrUnknownMemberID}
	}
	if req.GenerationID != g.generationID {
		g.mu.Unlock()
		return &api.SyncGroupResponse{ErrorCode: api.ErrIllegalGeneration}
	}

	switch g.state {
	case StatePreparingRebalance, StateEmpty:
		g.mu.Unlock()
		return &api.SyncGroupResponse{ErrorCode: api.ErrRebalanceInProgress}
	case StateStable:
		// Leader already completed SyncGroup before this follower arrived.
		g.resetMemberTimerLocked(m)
		assign := append([]byte(nil), m.assignment...)
		g.mu.Unlock()
		return &api.SyncGroupResponse{ErrorCode: api.ErrNone, Assignment: assign}
	case StateCompletingRebalance:
		// Handled below.
	}

	if req.MemberID == g.leaderID {
		assignByMember := make(map[string][]byte, len(req.Assignments))
		for _, a := range req.Assignments {
			cp := make([]byte, len(a.Assignment))
			copy(cp, a.Assignment)
			assignByMember[a.MemberID] = cp
		}

		g.stopSyncTimerLocked()
		g.state = StateStable
		for id, member := range g.members {
			member.assignment = assignByMember[id]
			g.resetMemberTimerLocked(member)
		}
		for id, ch := range g.pendingSyncs {
			var a []byte
			if mem, ok := g.members[id]; ok {
				a = append([]byte(nil), mem.assignment...)
			}
			select {
			case ch <- syncOutcome{err: api.ErrNone, assignment: a}:
			default:
			}
		}
		g.pendingSyncs = make(map[string]chan syncOutcome)
		leaderAssign := append([]byte(nil), m.assignment...)
		g.mu.Unlock()
		return &api.SyncGroupResponse{ErrorCode: api.ErrNone, Assignment: leaderAssign}
	}

	if prevCh, ok := g.pendingSyncs[req.MemberID]; ok {
		select {
		case prevCh <- syncOutcome{err: api.ErrRebalanceInProgress}:
		default:
		}
	}
	waitCh := make(chan syncOutcome, 1)
	g.pendingSyncs[req.MemberID] = waitCh
	g.mu.Unlock()

	select {
	case out := <-waitCh:
		return &api.SyncGroupResponse{ErrorCode: out.err, Assignment: out.assignment}
	case <-ctx.Done():
		g.mu.Lock()
		if cur, ok := g.pendingSyncs[req.MemberID]; ok && cur == waitCh {
			delete(g.pendingSyncs, req.MemberID)
		}
		g.mu.Unlock()
		return &api.SyncGroupResponse{ErrorCode: api.ErrUnknownServerError}
	}
}

// Heartbeat validates a member's session and triggers rebalance signaling if needed.
func (c *Coordinator) Heartbeat(req *api.HeartbeatRequest) *api.HeartbeatResponse {
	if req.GroupID == "" {
		return &api.HeartbeatResponse{ErrorCode: api.ErrInvalidGroupID}
	}
	g, ok := c.getGroup(req.GroupID)
	if !ok {
		return &api.HeartbeatResponse{ErrorCode: api.ErrUnknownMemberID}
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if g.state == StateDead {
		return &api.HeartbeatResponse{ErrorCode: api.ErrCoordinatorNotAvailable}
	}
	m, exists := g.members[req.MemberID]
	if !exists {
		return &api.HeartbeatResponse{ErrorCode: api.ErrUnknownMemberID}
	}
	if req.GenerationID != g.generationID {
		return &api.HeartbeatResponse{ErrorCode: api.ErrIllegalGeneration}
	}
	if g.state == StatePreparingRebalance || g.state == StateCompletingRebalance {
		return &api.HeartbeatResponse{ErrorCode: api.ErrRebalanceInProgress}
	}
	if g.state != StateStable {
		return &api.HeartbeatResponse{ErrorCode: api.ErrUnknownMemberID}
	}

	g.resetMemberTimerLocked(m)
	return &api.HeartbeatResponse{ErrorCode: api.ErrNone}
}

// LeaveGroup removes a member cleanly and triggers an immediate rebalance if other members remain.
func (c *Coordinator) LeaveGroup(req *api.LeaveGroupRequest) *api.LeaveGroupResponse {
	if req.GroupID == "" {
		return &api.LeaveGroupResponse{ErrorCode: api.ErrInvalidGroupID}
	}
	g, ok := c.getGroup(req.GroupID)
	if !ok {
		return &api.LeaveGroupResponse{ErrorCode: api.ErrUnknownMemberID}
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if g.state == StateDead {
		return &api.LeaveGroupResponse{ErrorCode: api.ErrCoordinatorNotAvailable}
	}
	m, exists := g.members[req.MemberID]
	if !exists {
		return &api.LeaveGroupResponse{ErrorCode: api.ErrUnknownMemberID}
	}

	g.removeMemberLocked(m)
	if len(g.members) == 0 {
		g.transitionEmptyLocked()
		return &api.LeaveGroupResponse{ErrorCode: api.ErrNone}
	}

	if g.state == StatePreparingRebalance {
		if !g.initialWaitActive && len(g.pendingJoins) == len(g.members) {
			g.completeJoinLocked()
		}
	} else {
		g.prepareRebalanceLocked(false)
	}
	return &api.LeaveGroupResponse{ErrorCode: api.ErrNone}
}

// OffsetCommit validates group membership (when GenerationID >= 0) and persists offsets to __consumer_offsets.
func (c *Coordinator) OffsetCommit(req *api.OffsetCommitRequest) *api.OffsetCommitResponse {
	if req.GroupID == "" {
		return commitErrorResponse(req.Topics, api.ErrInvalidGroupID)
	}

	if req.GenerationID >= 0 {
		g, ok := c.getGroup(req.GroupID)
		if !ok {
			return commitErrorResponse(req.Topics, api.ErrUnknownMemberID)
		}
		g.mu.Lock()
		if g.state == StateDead {
			g.mu.Unlock()
			return commitErrorResponse(req.Topics, api.ErrCoordinatorNotAvailable)
		}
		m, exists := g.members[req.MemberID]
		if !exists {
			g.mu.Unlock()
			return commitErrorResponse(req.Topics, api.ErrUnknownMemberID)
		}
		if req.GenerationID != g.generationID {
			g.mu.Unlock()
			return commitErrorResponse(req.Topics, api.ErrIllegalGeneration)
		}
		if g.state == StatePreparingRebalance {
			g.mu.Unlock()
			return commitErrorResponse(req.Topics, api.ErrRebalanceInProgress)
		}
		if g.state == StateStable {
			g.resetMemberTimerLocked(m)
		}
		g.mu.Unlock()
	}

	res, err := c.offsets.commit(req.GroupID, req.Topics)
	if err != nil {
		return commitErrorResponse(req.Topics, api.ErrUnknownServerError)
	}
	return &api.OffsetCommitResponse{Topics: res}
}

// OffsetFetch returns the latest committed offsets for req.GroupID.
func (c *Coordinator) OffsetFetch(req *api.OffsetFetchRequest) *api.OffsetFetchResponse {
	if req.GroupID == "" {
		return &api.OffsetFetchResponse{ErrorCode: api.ErrInvalidGroupID}
	}
	c.mu.RLock()
	closed := c.closed
	c.mu.RUnlock()
	if closed {
		return &api.OffsetFetchResponse{ErrorCode: api.ErrCoordinatorNotAvailable}
	}
	return &api.OffsetFetchResponse{
		ErrorCode: api.ErrNone,
		Topics:    c.offsets.fetch(req.GroupID, req.Topics),
	}
}

func commitErrorResponse(topics []api.OffsetCommitTopic, code api.ErrorCode) *api.OffsetCommitResponse {
	out := make([]api.OffsetCommitTopicResult, len(topics))
	for i, t := range topics {
		parts := make([]api.OffsetCommitPartitionResult, len(t.Partitions))
		for j, p := range t.Partitions {
			parts[j] = api.OffsetCommitPartitionResult{Partition: p.Partition, ErrorCode: code}
		}
		out[i] = api.OffsetCommitTopicResult{Topic: t.Topic, Partitions: parts}
	}
	return &api.OffsetCommitResponse{Topics: out}
}

// --- groupState internal helpers (must hold g.mu) ---

func (g *groupState) protocolsCompatibleLocked(joiningID string, incoming map[string][]byte) bool {
	if len(g.members) == 0 {
		return true
	}
	for id, m := range g.members {
		if id == joiningID {
			continue
		}
		overlap := false
		for proto := range incoming {
			if m.supports(proto) {
				overlap = true
				break
			}
		}
		if !overlap {
			return false
		}
	}
	return true
}

func (g *groupState) selectProtocolLocked() string {
	leader := g.members[g.leaderID]
	if leader == nil {
		return ""
	}
	for _, candidate := range leader.protocolOrder {
		supportedByAll := true
		for _, m := range g.members {
			if !m.supports(candidate) {
				supportedByAll = false
				break
			}
		}
		if supportedByAll {
			return candidate
		}
	}
	return ""
}

func (g *groupState) prepareRebalanceLocked(wasEmpty bool) {
	if g.state == StateCompletingRebalance {
		g.abortPendingSyncsLocked(api.ErrRebalanceInProgress)
		g.stopSyncTimerLocked()
	}
	for _, m := range g.members {
		g.stopMemberTimerLocked(m)
	}

	g.state = StatePreparingRebalance
	g.stopRebalanceTimerLocked()

	delay := g.maxRebalanceTimeoutLocked()
	if wasEmpty && g.coord.cfg.InitialRebalanceDelay > 0 {
		g.initialWaitActive = true
		delay = g.coord.cfg.InitialRebalanceDelay
	} else {
		g.initialWaitActive = false
	}

	g.rebalanceGen++
	gen := g.rebalanceGen
	g.rebalanceTimer = time.AfterFunc(delay, func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.state != StatePreparingRebalance || g.rebalanceGen != gen {
			return
		}
		g.initialWaitActive = false
		g.completeJoinLocked()
	})
}

func (g *groupState) maxRebalanceTimeoutLocked() time.Duration {
	maxD := g.coord.cfg.RebalanceTimeout
	for _, m := range g.members {
		if m.rebalanceTimeout > 0 && m.rebalanceTimeout < maxD {
			maxD = m.rebalanceTimeout
		}
	}
	if maxD <= 0 {
		return 10 * time.Second
	}
	return maxD
}

func (g *groupState) completeJoinLocked() {
	g.stopRebalanceTimerLocked()
	g.initialWaitActive = false

	// Evict members that failed to rejoin before the rebalance deadline.
	for id, m := range g.members {
		if _, rejoined := g.pendingJoins[id]; !rejoined {
			g.removeMemberLocked(m)
		}
	}

	if len(g.members) == 0 {
		g.transitionEmptyLocked()
		return
	}

	g.generationID++
	if _, leaderOK := g.members[g.leaderID]; !leaderOK {
		g.leaderID = g.pickLeaderLocked()
	}
	g.protocolName = g.selectProtocolLocked()
	if g.protocolName == "" {
		// Defensive fallback if incompatible protocol crept in during concurrent joins.
		for id, ch := range g.pendingJoins {
			select {
			case ch <- joinOutcome{resp: &api.JoinGroupResponse{ErrorCode: api.ErrInconsistentGroupProtocol}}:
			default:
			}
			delete(g.pendingJoins, id)
		}
		g.transitionEmptyLocked()
		return
	}

	g.state = StateCompletingRebalance

	memberIDs := make([]string, 0, len(g.members))
	for id := range g.members {
		memberIDs = append(memberIDs, id)
	}
	sort.Strings(memberIDs)

	joined := make([]api.JoinedMember, 0, len(memberIDs))
	for _, id := range memberIDs {
		m := g.members[id]
		meta := m.protocols[g.protocolName]
		cp := make([]byte, len(meta))
		copy(cp, meta)
		joined = append(joined, api.JoinedMember{MemberID: id, Metadata: cp})
	}

	for id, ch := range g.pendingJoins {
		resp := &api.JoinGroupResponse{
			ErrorCode:    api.ErrNone,
			GenerationID: g.generationID,
			ProtocolName: g.protocolName,
			LeaderID:     g.leaderID,
			MemberID:     id,
		}
		if id == g.leaderID {
			resp.Members = joined
		}
		select {
		case ch <- joinOutcome{resp: resp}:
		default:
		}
	}
	g.pendingJoins = make(map[string]chan joinOutcome)

	// Start timer waiting for leader SyncGroup.
	g.syncTimerGen++
	gen := g.syncTimerGen
	syncTimeout := g.maxRebalanceTimeoutLocked()
	g.syncTimer = time.AfterFunc(syncTimeout, func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.state != StateCompletingRebalance || g.syncTimerGen != gen {
			return
		}
		// Leader timed out syncing; evict leader and rebalance remaining members.
		if leader, ok := g.members[g.leaderID]; ok {
			g.removeMemberLocked(leader)
		}
		if len(g.members) == 0 {
			g.transitionEmptyLocked()
			return
		}
		g.prepareRebalanceLocked(false)
	})
}

func (g *groupState) pickLeaderLocked() string {
	var best string
	for id := range g.members {
		if best == "" || id < best {
			best = id
		}
	}
	return best
}

func (g *groupState) resetMemberTimerLocked(m *memberState) {
	g.stopMemberTimerLocked(m)
	m.sessionGen++
	expectedGen := m.sessionGen
	memberID := m.memberID
	m.sessionTimer = time.AfterFunc(m.sessionTimeout, func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.state != StateStable || m.sessionGen != expectedGen || g.members[memberID] != m {
			return
		}
		g.removeMemberLocked(m)
		if len(g.members) == 0 {
			g.transitionEmptyLocked()
			return
		}
		g.prepareRebalanceLocked(false)
	})
}

func (g *groupState) stopMemberTimerLocked(m *memberState) {
	m.sessionGen++
	if m.sessionTimer != nil {
		m.sessionTimer.Stop()
		m.sessionTimer = nil
	}
}

func (g *groupState) removeMemberLocked(m *memberState) {
	g.stopMemberTimerLocked(m)
	delete(g.members, m.memberID)
	if ch, ok := g.pendingJoins[m.memberID]; ok {
		select {
		case ch <- joinOutcome{resp: &api.JoinGroupResponse{ErrorCode: api.ErrUnknownMemberID}}:
		default:
		}
		delete(g.pendingJoins, m.memberID)
	}
	if ch, ok := g.pendingSyncs[m.memberID]; ok {
		select {
		case ch <- syncOutcome{err: api.ErrUnknownMemberID}:
		default:
		}
		delete(g.pendingSyncs, m.memberID)
	}
}

func (g *groupState) transitionEmptyLocked() {
	g.stopRebalanceTimerLocked()
	g.stopSyncTimerLocked()
	g.abortPendingSyncsLocked(api.ErrUnknownMemberID)
	g.state = StateEmpty
	g.leaderID = ""
	g.protocolName = ""
	g.protocolType = ""
}

func (g *groupState) abortPendingSyncsLocked(code api.ErrorCode) {
	for _, ch := range g.pendingSyncs {
		select {
		case ch <- syncOutcome{err: code}:
		default:
		}
	}
	g.pendingSyncs = make(map[string]chan syncOutcome)
}

func (g *groupState) stopRebalanceTimerLocked() {
	g.rebalanceGen++
	if g.rebalanceTimer != nil {
		g.rebalanceTimer.Stop()
		g.rebalanceTimer = nil
	}
}

func (g *groupState) stopSyncTimerLocked() {
	g.syncTimerGen++
	if g.syncTimer != nil {
		g.syncTimer.Stop()
		g.syncTimer = nil
	}
}

func (g *groupState) close() {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.state = StateDead
	g.stopRebalanceTimerLocked()
	g.stopSyncTimerLocked()
	for _, m := range g.members {
		g.stopMemberTimerLocked(m)
	}
	for _, ch := range g.pendingJoins {
		select {
		case ch <- joinOutcome{resp: &api.JoinGroupResponse{ErrorCode: api.ErrCoordinatorNotAvailable}}:
		default:
		}
	}
	g.pendingJoins = nil
	g.abortPendingSyncsLocked(api.ErrCoordinatorNotAvailable)
}
