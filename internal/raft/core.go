package raft

import "fmt"

// Core is a deterministic, single-threaded Raft consensus state machine.
// Callers persist returned state updates before sending outbound messages.
type Core struct {
	id    int32
	peers []int32
	rng   IntnSource

	electionTicks    int
	heartbeatTicks   int
	electionElapsed  int
	electionDeadline int
	heartbeatElapsed int

	role     Role
	leaderID int32
	state    HardState
	log      []LogEntry // 1-based; log[0] is sentinel {Index: 0, Term: 0}

	commitIndex uint64
	lastApplied uint64

	votes      map[int32]bool
	nextIndex  map[int32]uint64
	matchIndex map[int32]uint64
}

// StepResult holds side effects produced by a single Core transition.
// Storage updates MUST be persisted before Messages are dispatched over Transport.
type StepResult struct {
	SaveHardState bool
	HardState     HardState
	TruncateFrom  uint64 // > 0 indicates truncate existing log from this index before appending
	AppendEntries []LogEntry
	Messages      []Message
	Committed     []CommittedEntry
}

// NewCore constructs a Raft Core initialized from persisted HardState and log entries.
func NewCore(id int32, peers []int32, hs HardState, entries []LogEntry, electionTicks, heartbeatTicks int, rng IntnSource) (*Core, error) {
	if electionTicks <= 0 {
		electionTicks = 10
	}
	if heartbeatTicks <= 0 {
		heartbeatTicks = 2
	}
	if len(peers) == 0 {
		peers = []int32{id}
	}

	logSlice := make([]LogEntry, 1, 1+len(entries))
	logSlice[0] = LogEntry{Index: 0, Term: 0}
	for i, e := range entries {
		wantIdx := uint64(i + 1)
		if e.Index != wantIdx {
			return nil, fmt.Errorf("raft: non-contiguous persisted log index %d (want %d)", e.Index, wantIdx)
		}
		cp := make([]byte, len(e.Data))
		copy(cp, e.Data)
		logSlice = append(logSlice, LogEntry{Index: e.Index, Term: e.Term, Data: cp})
	}

	c := &Core{
		id:             id,
		peers:          append([]int32(nil), peers...),
		rng:            rng,
		electionTicks:  electionTicks,
		heartbeatTicks: heartbeatTicks,
		role:           RoleFollower,
		state:          hs,
		log:            logSlice,
		votes:          make(map[int32]bool),
		nextIndex:      make(map[int32]uint64),
		matchIndex:     make(map[int32]uint64),
	}
	c.resetElectionTimer()
	return c, nil
}

// Status returns the node's current term, role, and known leader ID.
func (c *Core) Status() (term uint64, role Role, leaderID int32) {
	return c.state.CurrentTerm, c.role, c.leaderID
}

// CommitIndex returns the highest committed log index.
func (c *Core) CommitIndex() uint64 {
	return c.commitIndex
}

// LastIndexAndTerm returns the last index and term currently in the log.
func (c *Core) LastIndexAndTerm() (uint64, uint64) {
	return c.lastIndex(), c.lastTerm()
}

// Tick advances the logical clock by one tick and returns any resulting actions.
func (c *Core) Tick() StepResult {
	var res StepResult
	if c.role == RoleLeader {
		c.heartbeatElapsed++
		if c.heartbeatElapsed >= c.heartbeatTicks {
			c.heartbeatElapsed = 0
			c.broadcastAppendEntries(&res)
		}
		return res
	}

	c.electionElapsed++
	if c.electionElapsed >= c.electionDeadline {
		c.startElection(&res)
	}
	return res
}

// Propose appends a new client command to the leader's log.
// Returns ok=false if this node is not currently the leader.
func (c *Core) Propose(data []byte) (index uint64, term uint64, ok bool, res StepResult) {
	if c.role != RoleLeader {
		return 0, c.state.CurrentTerm, false, res
	}
	cp := make([]byte, len(data))
	copy(cp, data)

	entry := LogEntry{
		Index: c.lastIndex() + 1,
		Term:  c.state.CurrentTerm,
		Data:  cp,
	}
	c.log = append(c.log, entry)
	c.matchIndex[c.id] = entry.Index
	c.nextIndex[c.id] = entry.Index + 1

	res.AppendEntries = []LogEntry{entry}
	if len(c.peers) == 1 {
		c.commitIndex = entry.Index
		c.collectCommitted(&res)
	} else {
		c.broadcastAppendEntries(&res)
	}
	return entry.Index, entry.Term, true, res
}

// Step processes an inbound Raft RPC message and returns resulting side effects.
func (c *Core) Step(msg Message) StepResult {
	var res StepResult
	switch msg.Type {
	case MsgRequestVoteReq:
		c.handleRequestVoteReq(msg, &res)
	case MsgRequestVoteResp:
		c.handleRequestVoteResp(msg, &res)
	case MsgAppendEntriesReq:
		c.handleAppendEntriesReq(msg, &res)
	case MsgAppendEntriesResp:
		c.handleAppendEntriesResp(msg, &res)
	}
	return res
}

func (c *Core) startElection(res *StepResult) {
	c.state.CurrentTerm++
	c.state.VotedFor = c.id
	c.role = RoleCandidate
	c.leaderID = 0
	c.votes = map[int32]bool{c.id: true}
	c.resetElectionTimer()

	res.SaveHardState = true
	res.HardState = c.state

	if len(c.peers) == 1 {
		c.becomeLeader(res)
		return
	}

	lastIdx := c.lastIndex()
	lastTerm := c.lastTerm()
	for _, peer := range c.peers {
		if peer == c.id {
			continue
		}
		res.Messages = append(res.Messages, Message{
			Type:         MsgRequestVoteReq,
			From:         c.id,
			To:           peer,
			Term:         c.state.CurrentTerm,
			CandidateID:  c.id,
			LastLogIndex: lastIdx,
			LastLogTerm:  lastTerm,
		})
	}
}

func (c *Core) becomeFollower(term uint64, leaderID int32, res *StepResult) {
	changed := term != c.state.CurrentTerm || c.state.VotedFor != 0
	if term > c.state.CurrentTerm {
		c.state.CurrentTerm = term
		c.state.VotedFor = 0
		res.SaveHardState = true
		res.HardState = c.state
	} else if changed {
		res.HardState = c.state
	}
	c.role = RoleFollower
	c.leaderID = leaderID
	c.votes = make(map[int32]bool)
}

func (c *Core) becomeLeader(res *StepResult) {
	c.role = RoleLeader
	c.leaderID = c.id
	c.heartbeatElapsed = 0

	nextIdx := c.lastIndex() + 1
	c.nextIndex = make(map[int32]uint64, len(c.peers))
	c.matchIndex = make(map[int32]uint64, len(c.peers))
	for _, peer := range c.peers {
		c.nextIndex[peer] = nextIdx
		c.matchIndex[peer] = 0
	}
	c.matchIndex[c.id] = c.lastIndex()

	// Append a no-op entry in the new term so entries from earlier terms commit safely (§5.4.2).
	noop := LogEntry{
		Index: c.lastIndex() + 1,
		Term:  c.state.CurrentTerm,
		Data:  nil,
	}
	c.log = append(c.log, noop)
	c.matchIndex[c.id] = noop.Index
	c.nextIndex[c.id] = noop.Index + 1
	res.AppendEntries = append(res.AppendEntries, noop)

	if len(c.peers) == 1 {
		c.commitIndex = noop.Index
		c.collectCommitted(res)
		return
	}
	c.broadcastAppendEntries(res)
}

func (c *Core) handleRequestVoteReq(msg Message, res *StepResult) {
	if msg.Term < c.state.CurrentTerm {
		res.Messages = append(res.Messages, Message{
			Type:        MsgRequestVoteResp,
			From:        c.id,
			To:          msg.From,
			Term:        c.state.CurrentTerm,
			VoteGranted: false,
		})
		return
	}

	if msg.Term > c.state.CurrentTerm {
		c.becomeFollower(msg.Term, 0, res)
	}

	myLastTerm := c.lastTerm()
	myLastIdx := c.lastIndex()
	upToDate := msg.LastLogTerm > myLastTerm || (msg.LastLogTerm == myLastTerm && msg.LastLogIndex >= myLastIdx)

	granted := false
	if (c.state.VotedFor == 0 || c.state.VotedFor == msg.CandidateID) && upToDate {
		granted = true
		if c.state.VotedFor != msg.CandidateID {
			c.state.VotedFor = msg.CandidateID
			res.SaveHardState = true
			res.HardState = c.state
		}
		c.resetElectionTimer()
	}

	res.Messages = append(res.Messages, Message{
		Type:        MsgRequestVoteResp,
		From:        c.id,
		To:          msg.From,
		Term:        c.state.CurrentTerm,
		VoteGranted: granted,
	})
}

func (c *Core) handleRequestVoteResp(msg Message, res *StepResult) {
	if msg.Term > c.state.CurrentTerm {
		c.becomeFollower(msg.Term, 0, res)
		return
	}
	if c.role != RoleCandidate || msg.Term != c.state.CurrentTerm {
		return
	}
	if !msg.VoteGranted {
		return
	}
	c.votes[msg.From] = true
	if len(c.votes) > len(c.peers)/2 {
		c.becomeLeader(res)
	}
}

func (c *Core) handleAppendEntriesReq(msg Message, res *StepResult) {
	if msg.Term < c.state.CurrentTerm {
		res.Messages = append(res.Messages, Message{
			Type:    MsgAppendEntriesResp,
			From:    c.id,
			To:      msg.From,
			Term:    c.state.CurrentTerm,
			Success: false,
		})
		return
	}

	if msg.Term > c.state.CurrentTerm || c.role == RoleCandidate {
		c.becomeFollower(msg.Term, msg.LeaderID, res)
	} else {
		c.leaderID = msg.LeaderID
	}
	c.resetElectionTimer()

	if msg.PrevLogIndex > c.lastIndex() {
		res.Messages = append(res.Messages, Message{
			Type:          MsgAppendEntriesResp,
			From:          c.id,
			To:            msg.From,
			Term:          c.state.CurrentTerm,
			Success:       false,
			ConflictTerm:  0,
			ConflictIndex: c.lastIndex() + 1,
		})
		return
	}

	if c.log[msg.PrevLogIndex].Term != msg.PrevLogTerm {
		confTerm := c.log[msg.PrevLogIndex].Term
		confIdx := msg.PrevLogIndex
		for confIdx > 1 && c.log[confIdx-1].Term == confTerm {
			confIdx--
		}
		res.Messages = append(res.Messages, Message{
			Type:          MsgAppendEntriesResp,
			From:          c.id,
			To:            msg.From,
			Term:          c.state.CurrentTerm,
			Success:       false,
			ConflictTerm:  confTerm,
			ConflictIndex: confIdx,
		})
		return
	}

	// Merge incoming entries, truncating on any term mismatch.
	for i, entry := range msg.Entries {
		if entry.Index <= c.lastIndex() {
			if c.log[entry.Index].Term != entry.Term {
				c.log = c.log[:entry.Index]
				res.TruncateFrom = entry.Index
				c.appendSlice(msg.Entries[i:], res)
				break
			}
			continue
		}
		c.appendSlice(msg.Entries[i:], res)
		break
	}

	lastNewIdx := msg.PrevLogIndex + uint64(len(msg.Entries))
	if msg.LeaderCommit > c.commitIndex {
		newCommit := msg.LeaderCommit
		if lastNewIdx < newCommit {
			newCommit = lastNewIdx
		}
		if newCommit > c.commitIndex {
			c.commitIndex = newCommit
			c.collectCommitted(res)
		}
	}

	res.Messages = append(res.Messages, Message{
		Type:       MsgAppendEntriesResp,
		From:       c.id,
		To:         msg.From,
		Term:       c.state.CurrentTerm,
		Success:    true,
		MatchIndex: lastNewIdx,
	})
}

func (c *Core) appendSlice(entries []LogEntry, res *StepResult) {
	for _, e := range entries {
		cp := make([]byte, len(e.Data))
		copy(cp, e.Data)
		cloned := LogEntry{Index: e.Index, Term: e.Term, Data: cp}
		c.log = append(c.log, cloned)
		res.AppendEntries = append(res.AppendEntries, cloned)
	}
}

func (c *Core) handleAppendEntriesResp(msg Message, res *StepResult) {
	if msg.Term > c.state.CurrentTerm {
		c.becomeFollower(msg.Term, 0, res)
		return
	}
	if c.role != RoleLeader || msg.Term != c.state.CurrentTerm {
		return
	}

	if msg.Success {
		if msg.MatchIndex > c.matchIndex[msg.From] {
			c.matchIndex[msg.From] = msg.MatchIndex
		}
		if msg.MatchIndex+1 > c.nextIndex[msg.From] {
			c.nextIndex[msg.From] = msg.MatchIndex + 1
		}

		prevCommit := c.commitIndex
		for n := c.lastIndex(); n > c.commitIndex; n-- {
			if c.log[n].Term != c.state.CurrentTerm {
				continue
			}
			replicated := 0
			for _, peer := range c.peers {
				if c.matchIndex[peer] >= n {
					replicated++
				}
			}
			if replicated > len(c.peers)/2 {
				c.commitIndex = n
				break
			}
		}
		if c.commitIndex > prevCommit {
			c.collectCommitted(res)
			c.broadcastAppendEntries(res)
		}
		return
	}

	// Fast conflict resolution.
	newNext := msg.ConflictIndex
	if msg.ConflictTerm != 0 {
		for idx := c.lastIndex(); idx >= 1; idx-- {
			if c.log[idx].Term == msg.ConflictTerm {
				newNext = idx + 1
				break
			}
		}
	}
	if newNext < 1 {
		newNext = 1
	}
	c.nextIndex[msg.From] = newNext
	c.sendAppendEntriesTo(msg.From, res)
}

func (c *Core) broadcastAppendEntries(res *StepResult) {
	for _, peer := range c.peers {
		if peer == c.id {
			continue
		}
		c.sendAppendEntriesTo(peer, res)
	}
}

func (c *Core) sendAppendEntriesTo(peer int32, res *StepResult) {
	nextIdx := c.nextIndex[peer]
	if nextIdx < 1 {
		nextIdx = 1
	}
	if nextIdx > c.lastIndex()+1 {
		nextIdx = c.lastIndex() + 1
	}
	prevIdx := nextIdx - 1
	prevTerm := c.log[prevIdx].Term

	var entries []LogEntry
	if nextIdx <= c.lastIndex() {
		raw := c.log[nextIdx:]
		entries = make([]LogEntry, len(raw))
		for i, e := range raw {
			cp := make([]byte, len(e.Data))
			copy(cp, e.Data)
			entries[i] = LogEntry{Index: e.Index, Term: e.Term, Data: cp}
		}
	}

	res.Messages = append(res.Messages, Message{
		Type:         MsgAppendEntriesReq,
		From:         c.id,
		To:           peer,
		Term:         c.state.CurrentTerm,
		LeaderID:     c.id,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: c.commitIndex,
	})
}

func (c *Core) collectCommitted(res *StepResult) {
	for c.lastApplied < c.commitIndex {
		c.lastApplied++
		e := c.log[c.lastApplied]
		cp := make([]byte, len(e.Data))
		copy(cp, e.Data)
		res.Committed = append(res.Committed, CommittedEntry{
			Index: e.Index,
			Term:  e.Term,
			Data:  cp,
		})
	}
}

func (c *Core) resetElectionTimer() {
	c.electionElapsed = 0
	jitter := 0
	if c.rng != nil && c.electionTicks > 0 {
		jitter = c.rng.Intn(c.electionTicks)
	}
	c.electionDeadline = c.electionTicks + jitter
}

func (c *Core) lastIndex() uint64 {
	return uint64(len(c.log) - 1)
}

func (c *Core) lastTerm() uint64 {
	return c.log[len(c.log)-1].Term
}
