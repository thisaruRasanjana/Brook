package broker_test

import (
	"context"
	"testing"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/batch"
	"github.com/brook/internal/broker"
)

func makeRawBatch(t *testing.T, msg string) []byte {
	t.Helper()
	raw, err := batch.Encode(&batch.Batch{
		BaseTimestamp: time.Now().UnixMilli(),
		MaxTimestamp:  time.Now().UnixMilli(),
		ProducerID:    -1,
		ProducerEpoch: -1,
		BaseSequence:  -1,
		Records: []batch.Record{
			{OffsetDelta: 0, Key: []byte("k"), Value: []byte(msg)},
		},
	})
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	return raw
}

func TestBrokerCreateProduceFetchRestartAndPurgatory(t *testing.T) {
	dir := t.TempDir()
	cfg := broker.DefaultConfig()
	cfg.DataDir = dir

	b, err := broker.Open(cfg)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	ctx := context.Background()

	// Create topic + duplicate check + invalid name check.
	ctResp, err := b.Handle(ctx, api.RequestHeader{}, &api.CreateTopicsRequest{
		Topics: []api.CreateTopicSpec{
			{Name: "orders", NumPartitions: 2, ReplicationFactor: 1},
			{Name: "orders", NumPartitions: 2, ReplicationFactor: 1},
			{Name: "../bad", NumPartitions: 1, ReplicationFactor: 1},
		},
	})
	if err != nil {
		t.Fatalf("CreateTopics failed: %v", err)
	}
	ct := ctResp.(*api.CreateTopicsResponse)
	if ct.Topics[0].ErrorCode != api.ErrNone ||
		ct.Topics[1].ErrorCode != api.ErrTopicAlreadyExists ||
		ct.Topics[2].ErrorCode != api.ErrInvalidTopicException {
		t.Fatalf("unexpected CreateTopics results: %+v", ct.Topics)
	}

	// Produce acks=0 and acks=1, plus corrupt batch check.
	pResp, err := b.Handle(ctx, api.RequestHeader{}, &api.ProduceRequest{
		Acks: 1,
		Topics: []api.ProduceTopic{
			{
				Topic: "orders",
				Partitions: []api.ProducePartition{
					{Partition: 0, Batch: makeRawBatch(t, "o1")},
					{Partition: 1, Batch: []byte("not-a-valid-batch")},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("Produce failed: %v", err)
	}
	pr := pResp.(*api.ProduceResponse)
	if pr.Topics[0].Partitions[0].ErrorCode != api.ErrNone || pr.Topics[0].Partitions[0].BaseOffset != 0 {
		t.Fatalf("unexpected partition 0 result: %+v", pr.Topics[0].Partitions[0])
	}
	if pr.Topics[0].Partitions[1].ErrorCode != api.ErrCorruptMessage {
		t.Fatalf("expected ErrCorruptMessage on partition 1, got %+v", pr.Topics[0].Partitions[1])
	}

	// Long-poll fetch at offset 1 on partition 0 -> wakes up when Produce arrives.
	type fetchOut struct {
		resp *api.FetchResponse
		err  error
	}
	ch := make(chan fetchOut, 1)
	go func() {
		r, err := b.Handle(ctx, api.RequestHeader{}, &api.FetchRequest{
			MaxWaitMs: 2000,
			MinBytes:  1,
			MaxBytes:  1024 * 1024,
			Topics: []api.FetchTopic{
				{Topic: "orders", Partitions: []api.FetchPartition{{Partition: 0, FetchOffset: 1, MaxBytes: 65536}}},
			},
		})
		if err != nil {
			ch <- fetchOut{err: err}
			return
		}
		ch <- fetchOut{resp: r.(*api.FetchResponse)}
	}()

	time.Sleep(40 * time.Millisecond)
	startWake := time.Now()
	_, err = b.Handle(ctx, api.RequestHeader{}, &api.ProduceRequest{
		Acks: 0,
		Topics: []api.ProduceTopic{
			{Topic: "orders", Partitions: []api.ProducePartition{{Partition: 0, Batch: makeRawBatch(t, "o2")}}},
		},
	})
	if err != nil {
		t.Fatalf("second Produce failed: %v", err)
	}

	out := <-ch
	if out.err != nil {
		t.Fatalf("long-poll Fetch failed: %v", out.err)
	}
	if time.Since(startWake) > 500*time.Millisecond {
		t.Fatalf("long-poll woke up too slowly: %v", time.Since(startWake))
	}
	fr := out.resp.Topics[0].Partitions[0]
	if fr.ErrorCode != api.ErrNone || fr.FileRange == nil || fr.FileRange.Length == 0 || fr.HighWatermark != 2 {
		t.Fatalf("unexpected woke fetch result: %+v", fr)
	}

	// Close & reopen to verify topic and offset persistence.
	if err := b.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	b2, err := broker.Open(cfg)
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer b2.Close()

	loResp, err := b2.Handle(ctx, api.RequestHeader{}, &api.ListOffsetsRequest{
		Topics: []api.ListOffsetsTopic{
			{Topic: "orders", Partitions: []api.ListOffsetsPartition{
				{Partition: 0, Timestamp: api.OffsetEarliest},
				{Partition: 0, Timestamp: api.OffsetLatest},
			}},
		},
	})
	if err != nil {
		t.Fatalf("ListOffsets failed: %v", err)
	}
	lo := loResp.(*api.ListOffsetsResponse).Topics[0].Partitions
	if lo[0].Offset != 0 || lo[1].Offset != 2 {
		t.Fatalf("unexpected offsets after reopen: %+v", lo)
	}
}
