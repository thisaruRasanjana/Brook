package raft

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

var (
	// ErrNotLeader indicates a proposal was sent to a non-leader Raft node.
	ErrNotLeader = errors.New("raft: not leader")
	// ErrStopped indicates the Raft node has shut down.
	ErrStopped = errors.New("raft: stopped")
)

type tickerClock struct {
	t *time.Ticker
}

func newTickerClock(interval time.Duration) Clock {
	return &tickerClock{t: time.NewTicker(interval)}
}

func (c *tickerClock) TickChan() <-chan time.Time { return c.t.C }
func (c *tickerClock) Stop()                      { c.t.Stop() }

type stdRNG struct {
	r *rand.Rand
}

func (s *stdRNG) Intn(n int) int {
	if n <= 0 {
		return 0
	}
	return s.r.IntN(n)
}

// NodeConfig configures a running Raft Node.
type NodeConfig struct {
	ID             int32
	Peers          []int32
	ElectionTicks  int
	HeartbeatTicks int
	TickInterval   time.Duration
}

func (c NodeConfig) withDefaults() NodeConfig {
	if c.ElectionTicks <= 0 {
		c.ElectionTicks = 10
	}
	if c.HeartbeatTicks <= 0 {
		c.HeartbeatTicks = 2
	}
	if c.TickInterval <= 0 {
		c.TickInterval = 50 * time.Millisecond
	}
	return c
}

type proposeReq struct {
	data []byte
	resp chan proposeResp
}

type proposeResp struct {
	index  uint64
	term   uint64
	waitCh <-chan error
	err    error
}

type statusSnapshot struct {
	term     uint64
	role     Role
	leaderID int32
}

// Node drives a deterministic Raft Core using Storage, Transport, and Clock.
type Node struct {
	id        int32
	core      *Core
	storage   Storage
	transport Transport
	clock     Clock

	inboundCh chan Message
	proposeCh chan proposeReq
	applyCh   chan CommittedEntry
	stopCh    chan struct{}
	doneCh    chan struct{}

	statusMu sync.RWMutex
	status   statusSnapshot

	waiters map[uint64]chan error
	stopOne sync.Once
}

// StartNode loads persisted Raft state from storage and starts the consensus event loop.
func StartNode(cfg NodeConfig, storage Storage, transport Transport, clock Clock) (*Node, error) {
	cfg = cfg.withDefaults()
	hs, entries, err := storage.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: load storage: %w", err)
	}
	if clock == nil {
		clock = newTickerClock(cfg.TickInterval)
	}

	rng := &stdRNG{r: rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), uint64(cfg.ID)*0x9e3779b97f4a7c15))}
	core, err := NewCore(cfg.ID, cfg.Peers, hs, entries, cfg.ElectionTicks, cfg.HeartbeatTicks, rng)
	if err != nil {
		return nil, err
	}

	n := &Node{
		id:        cfg.ID,
		core:      core,
		storage:   storage,
		transport: transport,
		clock:     clock,
		inboundCh: make(chan Message, 256),
		proposeCh: make(chan proposeReq, 64),
		applyCh:   make(chan CommittedEntry, 256),
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
		waiters:   make(map[uint64]chan error),
	}
	term, role, leaderID := core.Status()
	n.status = statusSnapshot{term: term, role: role, leaderID: leaderID}

	if transport != nil {
		transport.SetHandler(func(msg Message) {
			select {
			case n.inboundCh <- msg:
			case <-n.stopCh:
			default:
			}
		})
	}

	go n.run()
	return n, nil
}

// ApplyCh delivers committed log entries in strictly increasing index order.
func (n *Node) ApplyCh() <-chan CommittedEntry {
	return n.applyCh
}

// Status returns the node's latest term, role, and known leader ID.
func (n *Node) Status() (term uint64, role Role, leaderID int32) {
	n.statusMu.RLock()
	defer n.statusMu.RUnlock()
	return n.status.term, n.status.role, n.status.leaderID
}

// Propose replicates data through Raft and blocks until its log index is committed
// (or leadership is lost / ctx is cancelled).
func (n *Node) Propose(ctx context.Context, data []byte) (uint64, error) {
	req := proposeReq{
		data: data,
		resp: make(chan proposeResp, 1),
	}
	select {
	case n.proposeCh <- req:
	case <-n.stopCh:
		return 0, ErrStopped
	case <-ctx.Done():
		return 0, ctx.Err()
	}

	var pResp proposeResp
	select {
	case pResp = <-req.resp:
	case <-n.stopCh:
		return 0, ErrStopped
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	if pResp.err != nil {
		return 0, pResp.err
	}

	select {
	case err := <-pResp.waitCh:
		return pResp.index, err
	case <-n.stopCh:
		return 0, ErrStopped
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// Shutdown stops the Raft node, clock, and transport cleanly.
func (n *Node) Shutdown(ctx context.Context) error {
	n.stopOne.Do(func() {
		close(n.stopCh)
	})
	select {
	case <-n.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (n *Node) run() {
	defer close(n.doneCh)
	defer func() {
		n.clock.Stop()
		if n.transport != nil {
			_ = n.transport.Close()
		}
		_ = n.storage.Close()
		n.failAllWaiters(ErrStopped)
	}()

	var pendingApply []CommittedEntry

	for {
		var outCh chan CommittedEntry
		var nextEntry CommittedEntry
		if len(pendingApply) > 0 {
			outCh = n.applyCh
			nextEntry = pendingApply[0]
		}

		select {
		case <-n.stopCh:
			return
		case outCh <- nextEntry:
			pendingApply = pendingApply[1:]
		case <-n.clock.TickChan():
			res := n.core.Tick()
			n.execResult(res, &pendingApply)
		case msg := <-n.inboundCh:
			res := n.core.Step(msg)
			n.execResult(res, &pendingApply)
		case req := <-n.proposeCh:
			idx, term, ok, res := n.core.Propose(req.data)
			if !ok {
				req.resp <- proposeResp{err: ErrNotLeader}
				continue
			}
			ch := make(chan error, 1)
			n.waiters[idx] = ch

			req.resp <- proposeResp{index: idx, term: term, waitCh: ch}
			n.execResult(res, &pendingApply)
		}
	}
}

func (n *Node) execResult(res StepResult, pendingApply *[]CommittedEntry) {
	if res.SaveHardState {
		if err := n.storage.SaveHardState(res.HardState); err != nil {
			return
		}
	}
	if res.TruncateFrom > 0 {
		if err := n.storage.TruncateAndAppend(res.TruncateFrom, res.AppendEntries); err != nil {
			return
		}
		n.failWaitersFrom(res.TruncateFrom, ErrNotLeader)
	} else if len(res.AppendEntries) > 0 {
		if err := n.storage.AppendEntries(res.AppendEntries); err != nil {
			return
		}
	}

	term, role, leaderID := n.core.Status()
	n.statusMu.Lock()
	n.status = statusSnapshot{term: term, role: role, leaderID: leaderID}
	n.statusMu.Unlock()

	if n.transport != nil {
		for _, m := range res.Messages {
			n.transport.Send(m)
		}
	}

	for _, entry := range res.Committed {
		*pendingApply = append(*pendingApply, entry)
		if ch, ok := n.waiters[entry.Index]; ok {
			delete(n.waiters, entry.Index)
			ch <- nil
		}
	}
}

func (n *Node) failWaitersFrom(fromIndex uint64, err error) {
	for idx, ch := range n.waiters {
		if idx >= fromIndex {
			delete(n.waiters, idx)
			ch <- err
		}
	}
}

func (n *Node) failAllWaiters(err error) {
	for idx, ch := range n.waiters {
		delete(n.waiters, idx)
		ch <- err
	}
}
