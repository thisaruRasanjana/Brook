package test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/pkg/client"
)

func collectAllPartitions(consumers ...*client.GroupConsumer) (map[int32]int, []int) {
	seen := make(map[int32]int)
	counts := make([]int, len(consumers))
	for i, c := range consumers {
		a := c.Assignment()
		parts := a["orders"]
		counts[i] = len(parts)
		for _, p := range parts {
			seen[p]++
		}
	}
	return seen, counts
}

func TestPhase3ConsumerGroupsRebalanceAndOffsetDurability(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	inst := startTestBroker(t, dataDir)

	admin, err := client.Dial(ctx, inst.addr)
	if err != nil {
		t.Fatalf("Dial admin failed: %v", err)
	}
	if err := admin.CreateTopic(ctx, "orders", 6); err != nil {
		t.Fatalf("CreateTopic failed: %v", err)
	}

	// Produce 2 messages per partition (12 total).
	for p := int32(0); p < 6; p++ {
		for i := 0; i < 2; i++ {
			if _, err := admin.Produce(ctx, "orders", p, 1, client.Record{
				Key:   []byte(fmt.Sprintf("k-%d-%d", p, i)),
				Value: []byte(fmt.Sprintf("v-%d-%d", p, i)),
			}); err != nil {
				t.Fatalf("Produce p=%d i=%d failed: %v", p, i, err)
			}
		}
	}

	gCfg := func(name string) client.GroupConfig {
		return client.GroupConfig{
			GroupID:           "workers",
			Topics:            []string{"orders"},
			Assignor:          "range",
			SessionTimeout:    250 * time.Millisecond,
			RebalanceTimeout:  2 * time.Second,
			HeartbeatInterval: 60 * time.Millisecond,
			InitialOffset:     client.OffsetEarliest,
		}
	}

	c1, err := client.NewGroupConsumer(inst.addr, gCfg("c1"), client.WithClientID("c1"))
	if err != nil {
		t.Fatalf("NewGroupConsumer c1: %v", err)
	}
	c2, err := client.NewGroupConsumer(inst.addr, gCfg("c2"), client.WithClientID("c2"))
	if err != nil {
		t.Fatalf("NewGroupConsumer c2: %v", err)
	}
	c3, err := client.NewGroupConsumer(inst.addr, gCfg("c3"), client.WithClientID("c3"))
	if err != nil {
		t.Fatalf("NewGroupConsumer c3: %v", err)
	}

	// Join all 3 consumers concurrently so they settle in one group generation.
	var joinWg sync.WaitGroup
	consumers := []*client.GroupConsumer{c1, c2, c3}
	for i, c := range consumers {
		joinWg.Add(1)
		go func(idx int, gc *client.GroupConsumer) {
			defer joinWg.Done()
			if err := gc.Join(ctx); err != nil {
				t.Errorf("c%d Join failed: %v", idx+1, err)
			}
		}(i, c)
	}
	joinWg.Wait()
	if t.Failed() {
		_ = c1.Close()
		_ = c2.Close()
		_ = c3.Close()
		inst.stop(t)
		return
	}

	// Verify 6 partitions split cleanly 2 + 2 + 2 across c1, c2, c3.
	seen, counts := collectAllPartitions(c1, c2, c3)
	if len(seen) != 6 {
		t.Fatalf("expected all 6 partitions assigned across 3 consumers, got %+v (counts=%v)", seen, counts)
	}
	for p, n := range seen {
		if n != 1 {
			t.Fatalf("partition %d assigned %d times across 3 consumers", p, n)
		}
	}
	for i, cnt := range counts {
		if cnt != 2 {
			t.Fatalf("consumer %d got %d partitions, expected 2 (counts=%v)", i+1, cnt, counts)
		}
	}

	// Consume all 12 initial records and commit offsets.
	consumed := make(map[string]bool)
	for _, c := range consumers {
		for {
			recs, err := c.Poll(ctx, 20*time.Millisecond)
			if err != nil {
				t.Fatalf("Poll failed: %v", err)
			}
			for _, r := range recs {
				consumed[string(r.Value)] = true
			}
			if len(recs) == 0 {
				break
			}
		}
		if err := c.Commit(ctx); err != nil {
			t.Fatalf("Commit failed: %v", err)
		}
	}
	if len(consumed) != 12 {
		t.Fatalf("expected 12 initial messages consumed, got %d (%+v)", len(consumed), consumed)
	}

	// Save which partitions c3 previously owned, then KILL c3 abruptly (no LeaveGroup).
	c3Parts := c3.Assignment()["orders"]
	if err := c3.Kill(); err != nil {
		t.Fatalf("c3.Kill failed: %v", err)
	}

	// Run c1 and c2 poll loops concurrently (like real consumer processes) until
	// session timeout triggers a rebalance and all 6 partitions split 3 + 3.
	pollCtx, pollCancel := context.WithCancel(ctx)
	var pollWg sync.WaitGroup
	pollErrs := make(chan error, 2)
	for _, c := range []*client.GroupConsumer{c1, c2} {
		pollWg.Add(1)
		go func(gc *client.GroupConsumer) {
			defer pollWg.Done()
			for pollCtx.Err() == nil {
				if _, err := gc.Poll(pollCtx, 30*time.Millisecond); err != nil && pollCtx.Err() == nil {
					pollErrs <- err
					return
				}
			}
		}(c)
	}

	rebalanced := false
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case pErr := <-pollErrs:
			pollCancel()
			pollWg.Wait()
			t.Fatalf("concurrent Poll during rebalance failed: %v", pErr)
		default:
		}
		seen2, counts2 := collectAllPartitions(c1, c2)
		if len(seen2) == 6 && counts2[0] == 3 && counts2[1] == 3 {
			ok := true
			for _, n := range seen2 {
				if n != 1 {
					ok = false
				}
			}
			if ok {
				rebalanced = true
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	pollCancel()
	pollWg.Wait()
	if !rebalanced {
		s, counts2 := collectAllPartitions(c1, c2)
		t.Fatalf("c1 and c2 did not rebalance to 3+3 after killing c3: seen=%+v counts=%v", s, counts2)
	}

	// Produce new messages to the partitions c3 used to own, verify c1/c2 consume and commit them.
	for _, p := range c3Parts {
		if _, err := admin.Produce(ctx, "orders", p, 1, client.Record{
			Value: []byte(fmt.Sprintf("after-kill-%d", p)),
		}); err != nil {
			t.Fatalf("Produce after kill p=%d failed: %v", p, err)
		}
	}

	afterKillSeen := make(map[string]bool)
	for attempts := 0; attempts < 20 && len(afterKillSeen) < len(c3Parts); attempts++ {
		for _, c := range []*client.GroupConsumer{c1, c2} {
			recs, err := c.Poll(ctx, 20*time.Millisecond)
			if err != nil {
				t.Fatalf("Poll after kill failed: %v", err)
			}
			for _, r := range recs {
				afterKillSeen[string(r.Value)] = true
			}
		}
	}
	if len(afterKillSeen) != len(c3Parts) {
		t.Fatalf("expected %d post-kill messages consumed by survivors, got %+v", len(c3Parts), afterKillSeen)
	}
	if err := c1.Commit(ctx); err != nil {
		t.Fatalf("c1 Commit failed: %v", err)
	}
	if err := c2.Commit(ctx); err != nil {
		t.Fatalf("c2 Commit failed: %v", err)
	}

	_ = c1.Close()
	_ = c2.Close()
	_ = admin.Close()

	// --- Broker restart: verify committed offsets survive via __consumer_offsets replay ---
	inst.stop(t)
	inst = startTestBroker(t, dataDir)
	defer inst.stop(t)

	admin2, err := client.Dial(ctx, inst.addr)
	if err != nil {
		t.Fatalf("Dial admin2 after restart failed: %v", err)
	}
	defer admin2.Close()

	ofResp, err := admin2.OffsetFetch(ctx, &api.OffsetFetchRequest{
		GroupID: "workers",
		Topics:  []api.OffsetFetchTopic{{Topic: "orders", Partitions: []int32{0, 1, 2, 3, 4, 5}}},
	})
	if err != nil || ofResp.ErrorCode != api.ErrNone {
		t.Fatalf("OffsetFetch after restart failed: resp=%+v err=%v", ofResp, err)
	}

	c3PartSet := make(map[int32]bool)
	for _, p := range c3Parts {
		c3PartSet[p] = true
	}
	for _, p := range ofResp.Topics[0].Partitions {
		wantOff := int64(2)
		if c3PartSet[p.Partition] {
			wantOff = 3
		}
		if p.Offset != wantOff {
			t.Fatalf("partition %d committed offset after restart=%d, want %d", p.Partition, p.Offset, wantOff)
		}
	}

	// Produce one more record on partition 0 (committed offset=2 or 3) and verify a fresh consumer resumes cleanly.
	if _, err := admin2.Produce(ctx, "orders", 0, 1, client.Record{Value: []byte("after-restart-p0")}); err != nil {
		t.Fatalf("Produce after restart failed: %v", err)
	}

	c4, err := client.NewGroupConsumer(inst.addr, gCfg("c4"), client.WithClientID("c4"))
	if err != nil {
		t.Fatalf("NewGroupConsumer c4 failed: %v", err)
	}
	defer c4.Close()

	if err := c4.Join(ctx); err != nil {
		t.Fatalf("c4 Join failed: %v", err)
	}

	var resumed []client.GroupRecord
	for attempts := 0; attempts < 10; attempts++ {
		recs, err := c4.Poll(ctx, 30*time.Millisecond)
		if err != nil {
			t.Fatalf("c4 Poll failed: %v", err)
		}
		resumed = append(resumed, recs...)
		if len(recs) == 0 && len(resumed) > 0 {
			break
		}
	}
	if len(resumed) != 1 || resumed[0].Partition != 0 || string(resumed[0].Value) != "after-restart-p0" {
		t.Fatalf("expected restarted consumer to resume strictly at committed offset with 1 new message, got %+v", resumed)
	}
}
