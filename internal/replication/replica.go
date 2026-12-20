// Package replication implements follower fetchers, in-sync replica (ISR) tracking, high watermark, and epoch truncation.
package replication

import (
	"sort"
	"sync"
	"time"
)

// TopicPartition uniquely identifies a partition replica.
type TopicPartition struct {
	Topic     string
	Partition int32
}

// ISRChange describes a proposed ISR update computed by ReplicaTracker.
type ISRChange struct {
	Topic       string
	Partition   int32
	LeaderEpoch int32
	NewISR      []int32
}

type followerState struct {
	leo            int64
	lastCaughtUpAt time.Time
	lastFetchAt    time.Time
}

type leaderPartitionState struct {
	leaderEpoch int32
	replicas    []int32
	isr         []int32
	hw          int64
	followers   map[int32]*followerState
}

// ReplicaTracker tracks follower LEOs, high watermark (HW), and ISR liveness for
// partitions led by localID.
type ReplicaTracker struct {
	localID int32

	mu         sync.Mutex
	partitions map[TopicPartition]*leaderPartitionState
}

// NewReplicaTracker creates a ReplicaTracker owned by broker localID.
func NewReplicaTracker(localID int32) *ReplicaTracker {
	return &ReplicaTracker{
		localID:    localID,
		partitions: make(map[TopicPartition]*leaderPartitionState),
	}
}

// SyncPartition registers or updates replication metadata for a partition led by localID.
func (t *ReplicaTracker) SyncPartition(topic string, partition, leaderEpoch int32, replicas, isr []int32, leaderLEO int64, now time.Time) {
	key := TopicPartition{Topic: topic, Partition: partition}

	t.mu.Lock()
	defer t.mu.Unlock()

	ps, ok := t.partitions[key]
	if !ok {
		ps = &leaderPartitionState{
			leaderEpoch: leaderEpoch,
			replicas:    cloneSorted(replicas),
			isr:         cloneSorted(isr),
			hw:          0,
			followers:   make(map[int32]*followerState),
		}
		for _, r := range replicas {
			if r != t.localID {
				ps.followers[r] = &followerState{lastCaughtUpAt: now}
			}
		}
		if len(ps.isr) == 1 && ps.isr[0] == t.localID {
			ps.hw = leaderLEO
		}
		t.partitions[key] = ps
		return
	}

	ps.leaderEpoch = leaderEpoch
	ps.replicas = cloneSorted(replicas)
	ps.isr = cloneSorted(isr)
	for _, r := range replicas {
		if r == t.localID {
			continue
		}
		if _, exists := ps.followers[r]; !exists {
			ps.followers[r] = &followerState{lastCaughtUpAt: now}
		}
	}
	if ps.hw > leaderLEO {
		ps.hw = leaderLEO
	}
	t.recomputeHWLocked(ps, leaderLEO)
}

// RemovePartition drops leader-side tracking when localID is no longer leader.
func (t *ReplicaTracker) RemovePartition(topic string, partition int32) {
	t.mu.Lock()
	delete(t.partitions, TopicPartition{Topic: topic, Partition: partition})
	t.mu.Unlock()
}

// HighWatermark returns the partition's committed high watermark.
// If the partition is not tracked (e.g. single-node mode), returns leaderLEO.
func (t *ReplicaTracker) HighWatermark(topic string, partition int32, leaderLEO int64) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()

	ps, ok := t.partitions[TopicPartition{Topic: topic, Partition: partition}]
	if !ok {
		return leaderLEO
	}
	if ps.hw > leaderLEO {
		return leaderLEO
	}
	return ps.hw
}

// RecordLeaderAppend updates HW if the leader is the sole member of the ISR.
func (t *ReplicaTracker) RecordLeaderAppend(topic string, partition int32, leaderLEO int64) (hw int64, advanced bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	ps, ok := t.partitions[TopicPartition{Topic: topic, Partition: partition}]
	if !ok {
		return leaderLEO, true
	}
	oldHW := ps.hw
	t.recomputeHWLocked(ps, leaderLEO)
	return ps.hw, ps.hw > oldHW
}

// RecordFollowerFetch records a follower's fetch offset (its current LEO), recomputes HW,
// and reports whether the follower is eligible to rejoin the ISR.
func (t *ReplicaTracker) RecordFollowerFetch(topic string, partition, followerID int32, fetchOffset, leaderLEO int64, now time.Time) (hw int64, advanced bool, rejoinISR *ISRChange) {
	t.mu.Lock()
	defer t.mu.Unlock()

	ps, ok := t.partitions[TopicPartition{Topic: topic, Partition: partition}]
	if !ok || followerID == t.localID || !contains(ps.replicas, followerID) {
		return leaderLEO, false, nil
	}

	fs, ok := ps.followers[followerID]
	if !ok {
		fs = &followerState{lastCaughtUpAt: now}
		ps.followers[followerID] = fs
	}
	if fetchOffset > fs.leo {
		fs.leo = fetchOffset
	}
	fs.lastFetchAt = now
	if fetchOffset >= leaderLEO {
		fs.lastCaughtUpAt = now
	}

	oldHW := ps.hw
	t.recomputeHWLocked(ps, leaderLEO)

	var change *ISRChange
	if !contains(ps.isr, followerID) && fs.leo >= ps.hw && fs.leo >= leaderLEO {
		newISR := append(append([]int32(nil), ps.isr...), followerID)
		sort.Slice(newISR, func(i, j int) bool { return newISR[i] < newISR[j] })
		change = &ISRChange{
			Topic:       topic,
			Partition:   partition,
			LeaderEpoch: ps.leaderEpoch,
			NewISR:      newISR,
		}
	}

	return ps.hw, ps.hw > oldHW, change
}

// FindLaggingFollowers returns ISR shrink proposals for followers that have lagged
// behind leaderLEO for longer than lagTimeMax.
func (t *ReplicaTracker) FindLaggingFollowers(now time.Time, lagTimeMax time.Duration, getLEO func(topic string, partition int32) (int64, bool)) []ISRChange {
	t.mu.Lock()
	defer t.mu.Unlock()

	var changes []ISRChange
	for tp, ps := range t.partitions {
		leaderLEO, ok := getLEO(tp.Topic, tp.Partition)
		if !ok {
			continue
		}
		var newISR []int32
		shrunk := false
		for _, r := range ps.isr {
			if r == t.localID {
				newISR = append(newISR, r)
				continue
			}
			fs := ps.followers[r]
			if fs == nil {
				newISR = append(newISR, r)
				continue
			}
			lagging := fs.leo < leaderLEO && now.Sub(fs.lastCaughtUpAt) > lagTimeMax
			stale := now.Sub(fs.lastFetchAt) > lagTimeMax && (fs.lastFetchAt.IsZero() && now.Sub(fs.lastCaughtUpAt) > lagTimeMax || !fs.lastFetchAt.IsZero())
			if lagging || stale {
				shrunk = true
				continue
			}
			newISR = append(newISR, r)
		}
		if shrunk && len(newISR) > 0 {
			changes = append(changes, ISRChange{
				Topic:       tp.Topic,
				Partition:   tp.Partition,
				LeaderEpoch: ps.leaderEpoch,
				NewISR:      newISR,
			})
		}
	}
	return changes
}

func (t *ReplicaTracker) recomputeHWLocked(ps *leaderPartitionState, leaderLEO int64) {
	if len(ps.isr) == 0 {
		return
	}
	minLEO := leaderLEO
	for _, r := range ps.isr {
		if r == t.localID {
			continue
		}
		fs := ps.followers[r]
		if fs == nil {
			minLEO = 0
			break
		}
		if fs.leo < minLEO {
			minLEO = fs.leo
		}
	}
	if minLEO > ps.hw {
		ps.hw = minLEO
	}
}

func contains(list []int32, id int32) bool {
	for _, v := range list {
		if v == id {
			return true
		}
	}
	return false
}

func cloneSorted(in []int32) []int32 {
	out := append([]int32(nil), in...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
