package raft_test

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/brook/internal/raft"
)

type seededRNG struct {
	r *rand.Rand
}

func (s *seededRNG) Intn(n int) int {
	if n <= 0 {
		return 0
	}
	return s.r.IntN(n)
}

type simNode struct {
	id        int32
	peers     []int32
	storage   *raft.MemStorage
	core      *raft.Core
	crashed   bool
	committed map[uint64]raft.CommittedEntry
	rng       *seededRNG
}

type inFlightMsg struct {
	deliverTick int
	msg         raft.Message
}

type simCluster struct {
	t              *testing.T
	rng            *rand.Rand
	tick           int
	nodes          map[int32]*simNode
	peers          []int32
	inFlight       []inFlightMsg
	partitioned    map[[2]int32]bool
	leadersByTerm  map[uint64]int32
	globalCommit   map[uint64]raft.CommittedEntry
	dropProb       float64
	dupProb        float64
	maxDelayTicks  int
	electionTicks  int
	heartbeatTicks int
}

func newSimCluster(t *testing.T, seed uint64, nodeCount int) *simCluster {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	peers := make([]int32, nodeCount)
	for i := 0; i < nodeCount; i++ {
		peers[i] = int32(i + 1)
	}

	sc := &simCluster{
		t:              t,
		rng:            rng,
		nodes:          make(map[int32]*simNode, nodeCount),
		peers:          peers,
		partitioned:    make(map[[2]int32]bool),
		leadersByTerm:  make(map[uint64]int32),
		globalCommit:   make(map[uint64]raft.CommittedEntry),
		dropProb:       0.12,
		dupProb:        0.08,
		maxDelayTicks:  4,
		electionTicks:  8,
		heartbeatTicks: 2,
	}

	for _, id := range peers {
		st := raft.NewMemStorage()
		nodeRNG := &seededRNG{r: rand.New(rand.NewPCG(seed+uint64(id)*101, uint64(id)))}
		core, err := raft.NewCore(id, peers, raft.HardState{}, nil, sc.electionTicks, sc.heartbeatTicks, nodeRNG)
		if err != nil {
			t.Fatalf("NewCore %d failed: %v", id, err)
		}
		sc.nodes[id] = &simNode{
			id:        id,
			peers:     peers,
			storage:   st,
			core:      core,
			committed: make(map[uint64]raft.CommittedEntry),
			rng:       nodeRNG,
		}
	}
	return sc
}

func (sc *simCluster) applyResult(n *simNode, res raft.StepResult) {
	if res.SaveHardState {
		if err := n.storage.SaveHardState(res.HardState); err != nil {
			sc.t.Fatalf("SaveHardState node %d: %v", n.id, err)
		}
	}
	if res.TruncateFrom > 0 {
		if err := n.storage.TruncateAndAppend(res.TruncateFrom, res.AppendEntries); err != nil {
			sc.t.Fatalf("TruncateAndAppend node %d: %v", n.id, err)
		}
	} else if len(res.AppendEntries) > 0 {
		if err := n.storage.AppendEntries(res.AppendEntries); err != nil {
			sc.t.Fatalf("AppendEntries node %d: %v", n.id, err)
		}
	}

	term, role, _ := n.core.Status()
	if role == raft.RoleLeader {
		if prev, exists := sc.leadersByTerm[term]; exists && prev != n.id {
			sc.t.Fatalf("ELECTION SAFETY VIOLATED: term %d had leaders %d and %d", term, prev, n.id)
		}
		sc.leadersByTerm[term] = n.id
	}

	for _, c := range res.Committed {
		if existing, ok := n.committed[c.Index]; ok {
			if existing.Term != c.Term || !bytes.Equal(existing.Data, c.Data) {
				sc.t.Fatalf("node %d re-committed index %d differently", n.id, c.Index)
			}
		}
		n.committed[c.Index] = c
		if g, ok := sc.globalCommit[c.Index]; ok {
			if g.Term != c.Term || !bytes.Equal(g.Data, c.Data) {
				sc.t.Fatalf("STATE MACHINE SAFETY VIOLATED at index %d: node %d (%d, %q) vs global (%d, %q)",
					c.Index, n.id, c.Term, string(c.Data), g.Term, string(g.Data))
			}
		} else {
			sc.globalCommit[c.Index] = c
		}
	}

	for _, m := range res.Messages {
		if sc.partitioned[[2]int32{m.From, m.To}] {
			continue
		}
		if sc.rng.Float64() < sc.dropProb {
			continue
		}
		delay := 1 + sc.rng.IntN(sc.maxDelayTicks)
		sc.inFlight = append(sc.inFlight, inFlightMsg{deliverTick: sc.tick + delay, msg: m})
		if sc.rng.Float64() < sc.dupProb {
			delay2 := 1 + sc.rng.IntN(sc.maxDelayTicks)
			sc.inFlight = append(sc.inFlight, inFlightMsg{deliverTick: sc.tick + delay2, msg: m})
		}
	}
}

func (sc *simCluster) stepTick() {
	sc.tick++

	// Deliver any messages scheduled for <= sc.tick in random order.
	var remaining []inFlightMsg
	var due []raft.Message
	for _, item := range sc.inFlight {
		if item.deliverTick <= sc.tick {
			due = append(due, item.msg)
		} else {
			remaining = append(remaining, item)
		}
	}
	sc.inFlight = remaining

	sc.rng.Shuffle(len(due), func(i, j int) { due[i], due[j] = due[j], due[i] })
	for _, msg := range due {
		n := sc.nodes[msg.To]
		if n == nil || n.crashed {
			continue
		}
		if sc.partitioned[[2]int32{msg.From, msg.To}] {
			continue
		}
		res := n.core.Step(msg)
		sc.applyResult(n, res)
	}

	// Tick all live nodes in randomized order.
	order := append([]int32(nil), sc.peers...)
	sc.rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
	for _, id := range order {
		n := sc.nodes[id]
		if n.crashed {
			continue
		}
		res := n.core.Tick()
		sc.applyResult(n, res)
	}

	sc.checkLogMatching()
}

func (sc *simCluster) checkLogMatching() {
	logs := make(map[int32][]raft.LogEntry, len(sc.nodes))
	for id, n := range sc.nodes {
		_, entries, err := n.storage.Load()
		if err != nil {
			sc.t.Fatalf("Load storage %d: %v", id, err)
		}
		logs[id] = entries
	}

	for i := 0; i < len(sc.peers); i++ {
		for j := i + 1; j < len(sc.peers); j++ {
			a := logs[sc.peers[i]]
			b := logs[sc.peers[j]]
			minLen := len(a)
			if len(b) < minLen {
				minLen = len(b)
			}
			// Find highest common matching (index, term) and verify entire prefix matches.
			for k := minLen - 1; k >= 0; k-- {
				if a[k].Term == b[k].Term {
					for p := 0; p <= k; p++ {
						if a[p].Term != b[p].Term || !bytes.Equal(a[p].Data, b[p].Data) {
							sc.t.Fatalf("LOG MATCHING VIOLATED between node %d and %d at idx %d (common match at %d)",
								sc.peers[i], sc.peers[j], p+1, k+1)
						}
					}
					break
				}
			}
		}
	}
}

func (sc *simCluster) crashNode(id int32) {
	n := sc.nodes[id]
	if n.crashed {
		return
	}
	n.crashed = true
}

func (sc *simCluster) restartNode(id int32) {
	n := sc.nodes[id]
	if !n.crashed {
		return
	}
	hs, entries, err := n.storage.Load()
	if err != nil {
		sc.t.Fatalf("Load on restart %d: %v", id, err)
	}
	core, err := raft.NewCore(id, n.peers, hs, entries, sc.electionTicks, sc.heartbeatTicks, n.rng)
	if err != nil {
		sc.t.Fatalf("NewCore on restart %d: %v", id, err)
	}
	n.core = core
	n.crashed = false
}

func (sc *simCluster) proposeIfLeader(payload []byte) (uint64, bool) {
	for _, id := range sc.peers {
		n := sc.nodes[id]
		if n.crashed {
			continue
		}
		if _, role, _ := n.core.Status(); role == raft.RoleLeader {
			idx, _, ok, res := n.core.Propose(payload)
			if ok {
				sc.applyResult(n, res)
				return idx, true
			}
		}
	}
	return 0, false
}

func TestRaftDeterministicSimulatorFaultSchedules(t *testing.T) {
	// Run deterministic fault-injection schedules across both 3-node and 5-node clusters.
	const numSchedules = 250
	const ticksPerSchedule = 220

	for s := 0; s < numSchedules; s++ {
		nodeCount := 3
		if s%3 == 0 {
			nodeCount = 5
		}
		seed := uint64(1000 + s)
		sc := newSimCluster(t, seed, nodeCount)

		proposalSeq := 0
		for tick := 0; tick < ticksPerSchedule; tick++ {
			// Inject faults during the middle phase [20..150].
			if tick >= 20 && tick < 150 {
				switch sc.rng.IntN(100) {
				case 0, 1: // Random partition between two nodes (or isolate one node)
					a := sc.peers[sc.rng.IntN(len(sc.peers))]
					b := sc.peers[sc.rng.IntN(len(sc.peers))]
					if a != b {
						sc.partitioned[[2]int32{a, b}] = true
						if sc.rng.IntN(2) == 0 {
							sc.partitioned[[2]int32{b, a}] = true
						}
					}
				case 2, 3, 4: // Heal all partitions
					sc.partitioned = make(map[[2]int32]bool)
				case 5: // Crash a random node if quorum still remains live
					crashedCount := 0
					for _, n := range sc.nodes {
						if n.crashed {
							crashedCount++
						}
					}
					if crashedCount < (len(sc.peers)-1)/2 {
						id := sc.peers[sc.rng.IntN(len(sc.peers))]
						sc.crashNode(id)
					}
				case 6, 7: // Restart any crashed node
					for _, id := range sc.peers {
						if sc.nodes[id].crashed {
							sc.restartNode(id)
							break
						}
					}
				}
			} else if tick == 150 {
				// Heal network and restart all nodes for final convergence check.
				sc.partitioned = make(map[[2]int32]bool)
				sc.dropProb = 0
				sc.dupProb = 0
				for _, id := range sc.peers {
					sc.restartNode(id)
				}
			}

			// Propose periodically throughout chaos and recovery.
			if tick%5 == 0 {
				proposalSeq++
				sc.proposeIfLeader([]byte(fmt.Sprintf("cmd-%d-%d", seed, proposalSeq)))
			}

			sc.stepTick()
		}

		// After recovery window [150..220], cluster must have a leader and commit a new entry.
		finalIdx, ok := sc.proposeIfLeader([]byte(fmt.Sprintf("final-%d", seed)))
		if !ok {
			t.Fatalf("schedule %d (seed=%d, n=%d): no leader elected after recovery", s, seed, nodeCount)
		}
		for i := 0; i < 30; i++ {
			sc.stepTick()
		}
		for _, id := range sc.peers {
			n := sc.nodes[id]
			if _, ok := n.committed[finalIdx]; !ok {
				t.Fatalf("schedule %d (seed=%d): node %d did not commit finalIdx=%d after recovery",
					s, seed, id, finalIdx)
			}
		}
	}
}
