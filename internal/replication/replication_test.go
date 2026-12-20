package replication_test

import (
	"context"
	"testing"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/batch"
	"github.com/brook/internal/log"
	"github.com/brook/internal/replication"
)

func encodeTestBatch(t *testing.T, epoch int32, payload string) []byte {
	t.Helper()
	raw, err := batch.Encode(&batch.Batch{
		PartitionLeaderEpoch: epoch,
		BaseTimestamp:        time.Now().UnixMilli(),
		MaxTimestamp:         time.Now().UnixMilli(),
		ProducerID:           -1,
		ProducerEpoch:        -1,
		BaseSequence:         -1,
		Records:              []batch.Record{{OffsetDelta: 0, Value: []byte(payload)}},
	})
	if err != nil {
		t.Fatalf("batch.Encode failed: %v", err)
	}
	return raw
}

func TestReplicaTrackerHWAndISRTransitions(t *testing.T) {
	t0 := time.Now()
	tr := replication.NewReplicaTracker(1)
	tr.SyncPartition("events", 0, 1, []int32{1, 2, 3}, []int32{1, 2, 3}, 10, t0)

	// HW starts at 0 until followers 2 and 3 reach offsets.
	if hw := tr.HighWatermark("events", 0, 10); hw != 0 {
		t.Fatalf("expected initial HW=0, got %d", hw)
	}

	// Follower 2 fetches offset 6, follower 3 fetches offset 4 -> HW advances to min(10, 6, 4) = 4.
	if hw, adv, _ := tr.RecordFollowerFetch("events", 0, 2, 6, 10, t0.Add(50*time.Millisecond)); hw != 0 || adv {
		t.Fatalf("expected HW=0 while follower 3 is at 0, got hw=%d adv=%v", hw, adv)
	}
	if hw, adv, _ := tr.RecordFollowerFetch("events", 0, 3, 4, 10, t0.Add(60*time.Millisecond)); hw != 4 || !adv {
		t.Fatalf("expected HW=4 adv=true, got hw=%d adv=%v", hw, adv)
	}

	// Follower 2 keeps fetching and catches up; follower 3 goes silent and lags behind.
	tr.RecordFollowerFetch("events", 0, 2, 10, 10, t0.Add(1800*time.Millisecond))

	// Lagging follower 3 beyond lagTimeMax -> flagged for ISR shrink.
	changes := tr.FindLaggingFollowers(t0.Add(2*time.Second), 500*time.Millisecond, func(string, int32) (int64, bool) {
		return 10, true
	})
	if len(changes) != 1 || len(changes[0].NewISR) != 2 {
		t.Fatalf("expected shrink to 2 ISR replicas, got %+v", changes)
	}

	// Apply shrunk ISR=[1, 2]; follower 3 fetches up to 10 -> flagged to rejoin ISR!
	tr.SyncPartition("events", 0, 1, []int32{1, 2, 3}, []int32{1, 2}, 10, t0.Add(2*time.Second))
	_, _, rejoin := tr.RecordFollowerFetch("events", 0, 3, 10, 10, t0.Add(2100*time.Millisecond))
	if rejoin == nil || len(rejoin.NewISR) != 3 {
		t.Fatalf("expected rejoin ISR=[1 2 3], got %+v", rejoin)
	}
}

func TestFetcherTruncatesDivergentEpochTailAndReplicates(t *testing.T) {
	leaderLog, err := log.Open(t.TempDir(), log.DefaultConfig())
	if err != nil {
		t.Fatalf("open leaderLog: %v", err)
	}
	defer leaderLog.Close()

	followerLog, err := log.Open(t.TempDir(), log.DefaultConfig())
	if err != nil {
		t.Fatalf("open followerLog: %v", err)
	}
	defer followerLog.Close()

	// Common committed prefix in epoch 1: offsets 0, 1.
	_ = leaderLog.RecordLeaderEpoch(1, 0)
	_ = followerLog.RecordLeaderEpoch(1, 0)
	for _, msg := range []string{"c0", "c1"} {
		b := encodeTestBatch(t, 1, msg)
		_, _ = leaderLog.AppendWithEpoch(b, 1)
		_, _ = followerLog.AppendWithEpoch(b, 1)
	}

	// Divergent uncommitted write on follower in epoch 1: offset 2.
	_, _ = followerLog.AppendWithEpoch(encodeTestBatch(t, 1, "divergent"), 1)
	// New leader in epoch 2 writes offset 2 ("new-2").
	_ = leaderLog.RecordLeaderEpoch(2, 2)
	_, _ = leaderLog.AppendWithEpoch(encodeTestBatch(t, 2, "new-2"), 2)

	call := func(_ context.Context, _ string, req api.Request) (api.Response, error) {
		switch r := req.(type) {
		case *api.OffsetForLeaderEpochRequest:
			_, endOff := leaderLog.EndOffsetForEpoch(r.Topics[0].Partitions[0].LeaderEpoch)
			return &api.OffsetForLeaderEpochResponse{
				Topics: []api.OffsetForLeaderEpochTopicResult{{
					Topic:      "events",
					Partitions: []api.OffsetForLeaderEpochPartitionResult{{Partition: 0, ErrorCode: api.ErrNone, LeaderEpoch: 1, EndOffset: endOff}},
				}},
			}, nil
		case *api.FetchRequest:
			off := r.Topics[0].Partitions[0].FetchOffset
			res, err := leaderLog.Read(off, 1024*1024)
			if err != nil {
				return &api.FetchResponse{
					Topics: []api.FetchTopicResult{{
						Topic:      "events",
						Partitions: []api.FetchPartitionResult{{Partition: 0, ErrorCode: api.ErrOffsetOutOfRange}},
					}},
				}, nil
			}
			return &api.FetchResponse{
				Topics: []api.FetchTopicResult{{
					Topic: "events",
					Partitions: []api.FetchPartitionResult{{
						Partition: 0, ErrorCode: api.ErrNone, HighWatermark: leaderLog.LEO(), Batches: res.Batches,
					}},
				}},
			}, nil
		default:
			t.Fatalf("unexpected request %T", req)
			return nil, nil
		}
	}

	fm := replication.NewFetcherManager(2, call)
	fm.Reconcile([]replication.FollowerTarget{{
		Topic:       "events",
		Partition:   0,
		LeaderID:    1,
		LeaderAddr:  "mock",
		LeaderEpoch: 2,
		Log:         followerLog,
	}})
	defer fm.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if followerLog.LEO() == 3 {
			res, err := followerLog.Read(2, 1024)
			if err == nil && len(res.Batches) == 1 {
				dec, err := batch.Decode(res.Batches[0])
				if err == nil && string(dec.Records[0].Value) == "new-2" {
					return
				}
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("follower did not truncate divergent tail and replicate new-2 (LEO=%d)", followerLog.LEO())
}
