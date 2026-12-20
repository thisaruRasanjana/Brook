// Package raft implements the Raft consensus algorithm for cluster metadata replication.
package raft

import (
	"fmt"
	"time"
)

// Role represents a Raft node's current consensus role.
type Role int

const (
	RoleFollower Role = iota
	RoleCandidate
	RoleLeader
)

func (r Role) String() string {
	switch r {
	case RoleFollower:
		return "Follower"
	case RoleCandidate:
		return "Candidate"
	case RoleLeader:
		return "Leader"
	default:
		return fmt.Sprintf("Role(%d)", int(r))
	}
}

// HardState holds durable Raft consensus metadata that must survive restarts.
type HardState struct {
	CurrentTerm uint64 `json:"current_term"`
	VotedFor    int32  `json:"voted_for"`
}

// LogEntry represents one replicated entry in the Raft log.
type LogEntry struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// CommittedEntry is delivered to the state machine once committed by a quorum.
type CommittedEntry struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// MessageType identifies an internal Raft RPC message.
type MessageType uint8

const (
	MsgRequestVoteReq MessageType = iota + 1
	MsgRequestVoteResp
	MsgAppendEntriesReq
	MsgAppendEntriesResp
)

// Message represents a single Raft RPC request or response exchanged between peers.
type Message struct {
	Type         MessageType
	From         int32
	To           int32
	Term         uint64
	CandidateID  int32
	LastLogIndex uint64
	LastLogTerm  uint64
	VoteGranted  bool

	LeaderID      int32
	PrevLogIndex  uint64
	PrevLogTerm   uint64
	Entries       []LogEntry
	LeaderCommit  uint64
	Success       bool
	MatchIndex    uint64
	ConflictTerm  uint64
	ConflictIndex uint64
}

// Storage abstracts durable persistence of Raft HardState and log entries.
type Storage interface {
	Load() (HardState, []LogEntry, error)
	SaveHardState(HardState) error
	AppendEntries([]LogEntry) error
	TruncateAndAppend(fromIndex uint64, entries []LogEntry) error
	Close() error
}

// Transport abstracts peer-to-peer Raft RPC delivery.
type Transport interface {
	Send(msg Message)
	SetHandler(fn func(Message))
	Close() error
}

// Clock abstracts periodic ticks for election and heartbeat timers.
type Clock interface {
	TickChan() <-chan time.Time
	Stop()
}

// IntnSource provides bounded pseudo-random integers for randomized election timeouts.
type IntnSource interface {
	Intn(n int) int
}
