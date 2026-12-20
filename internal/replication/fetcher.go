package replication

import (
	"context"
	"sync"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/batch"
	"github.com/brook/internal/log"
)

// PeerCaller invokes a protocol-agnostic RPC against a peer broker address.
type PeerCaller func(ctx context.Context, addr string, req api.Request) (api.Response, error)

// FollowerTarget describes a single partition that this broker must replicate from a remote leader.
type FollowerTarget struct {
	Topic       string
	Partition   int32
	LeaderID    int32
	LeaderAddr  string
	LeaderEpoch int32
	Log         *log.Log
}

type fetcherWorker struct {
	target FollowerTarget
	cancel context.CancelFunc
	done   chan struct{}
}

// FetcherManager owns one pull-based replication goroutine per followed partition.
type FetcherManager struct {
	localID int32
	call    PeerCaller

	mu      sync.Mutex
	workers map[TopicPartition]*fetcherWorker
	closed  bool
}

// NewFetcherManager constructs a FetcherManager for broker localID.
func NewFetcherManager(localID int32, call PeerCaller) *FetcherManager {
	return &FetcherManager{
		localID: localID,
		call:    call,
		workers: make(map[TopicPartition]*fetcherWorker),
	}
}

// Reconcile starts, restarts (on leader/epoch change), or stops follower workers to match targets.
func (m *FetcherManager) Reconcile(targets []FollowerTarget) {
	desired := make(map[TopicPartition]FollowerTarget, len(targets))
	for _, tgt := range targets {
		if tgt.Log == nil || tgt.LeaderID <= 0 || tgt.LeaderID == m.localID || tgt.LeaderAddr == "" {
			continue
		}
		desired[TopicPartition{Topic: tgt.Topic, Partition: tgt.Partition}] = tgt
	}

	var toWait []*fetcherWorker

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}

	for tp, w := range m.workers {
		tgt, keep := desired[tp]
		if !keep || w.target.LeaderID != tgt.LeaderID || w.target.LeaderEpoch != tgt.LeaderEpoch || w.target.LeaderAddr != tgt.LeaderAddr {
			w.cancel()
			toWait = append(toWait, w)
			delete(m.workers, tp)
		}
	}

	for tp, tgt := range desired {
		if _, exists := m.workers[tp]; exists {
			continue
		}
		ctx, cancel := context.WithCancel(context.Background())
		w := &fetcherWorker{
			target: tgt,
			cancel: cancel,
			done:   make(chan struct{}),
		}
		m.workers[tp] = w
		go m.runWorker(ctx, w)
	}
	m.mu.Unlock()

	for _, w := range toWait {
		<-w.done
	}
}

// Close stops all follower fetchers and waits for them to exit cleanly.
func (m *FetcherManager) Close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	toWait := make([]*fetcherWorker, 0, len(m.workers))
	for _, w := range m.workers {
		w.cancel()
		toWait = append(toWait, w)
	}
	m.workers = nil
	m.mu.Unlock()

	for _, w := range toWait {
		<-w.done
	}
}

func (m *FetcherManager) runWorker(ctx context.Context, w *fetcherWorker) {
	defer close(w.done)

	tgt := w.target
	truncated := false

	for ctx.Err() == nil {
		if !truncated {
			ok := m.truncateDivergentTail(ctx, tgt)
			if !ok {
				if !sleepCtx(ctx, 40*time.Millisecond) {
					return
				}
				continue
			}
			truncated = true
		}

		fetchOffset := tgt.Log.LEO()
		reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := m.call(reqCtx, tgt.LeaderAddr, &api.FetchRequest{
			ReplicaID: m.localID,
			MaxWaitMs: 120,
			MinBytes:  1,
			MaxBytes:  1024 * 1024,
			Topics: []api.FetchTopic{
				{
					Topic: tgt.Topic,
					Partitions: []api.FetchPartition{
						{Partition: tgt.Partition, FetchOffset: fetchOffset, MaxBytes: 1024 * 1024},
					},
				},
			},
		})
		cancel()

		if err != nil {
			if !sleepCtx(ctx, 40*time.Millisecond) {
				return
			}
			continue
		}

		fr := resp.(*api.FetchResponse)
		if len(fr.Topics) == 0 || len(fr.Topics[0].Partitions) == 0 {
			if !sleepCtx(ctx, 30*time.Millisecond) {
				return
			}
			continue
		}
		pr := fr.Topics[0].Partitions[0]
		if pr.ErrorCode == api.ErrOffsetOutOfRange {
			// Leader may be behind/truncated; re-run epoch truncation on next iteration.
			truncated = false
			if !sleepCtx(ctx, 30*time.Millisecond) {
				return
			}
			continue
		}
		if pr.ErrorCode != api.ErrNone {
			if !sleepCtx(ctx, 40*time.Millisecond) {
				return
			}
			continue
		}

		for _, raw := range pr.Batches {
			hdr, err := batch.ParseHeader(raw)
			if err != nil {
				break
			}
			baseOff, err := tgt.Log.AppendWithEpoch(raw, hdr.PartitionLeaderEpoch)
			if err != nil {
				break
			}
			_ = tgt.Log.RecordLeaderEpoch(hdr.PartitionLeaderEpoch, baseOff)
		}

		// Record the new leader epoch if empty or if we haven't caught up to empty leader yet.
		if len(pr.Batches) == 0 && !sleepCtx(ctx, 15*time.Millisecond) {
			return
		}
	}
}

func (m *FetcherManager) truncateDivergentTail(ctx context.Context, tgt FollowerTarget) bool {
	epochs := tgt.Log.LeaderEpochs()
	leo := tgt.Log.LEO()
	if leo == 0 || len(epochs) == 0 {
		return true
	}

	lastEpoch := epochs[len(epochs)-1].Epoch
	reqCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
	resp, err := m.call(reqCtx, tgt.LeaderAddr, &api.OffsetForLeaderEpochRequest{
		Topics: []api.OffsetForLeaderEpochTopic{
			{
				Topic:      tgt.Topic,
				Partitions: []api.OffsetForLeaderEpochPartition{{Partition: tgt.Partition, LeaderEpoch: lastEpoch}},
			},
		},
	})
	cancel()
	if err != nil {
		return false
	}

	er := resp.(*api.OffsetForLeaderEpochResponse)
	if len(er.Topics) == 0 || len(er.Topics[0].Partitions) == 0 {
		return false
	}
	pr := er.Topics[0].Partitions[0]
	if pr.ErrorCode != api.ErrNone {
		return false
	}
	if pr.EndOffset >= 0 && pr.EndOffset < leo {
		_ = tgt.Log.Truncate(pr.EndOffset)
	}
	return true
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
