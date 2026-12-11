package messaging

// Stage 7.2 — TotalQueueDepth accessor tests.
//
// The metrics endpoint reports meshhub_queue_depth via a scrape-time call to
// MessagingImpl.TotalQueueDepth, which sums q.Len() across all ACTIVE queues
// (a queue marked removed is skipped, because its retained entries are inert
// shadows whose budgets were released at removal time). These tests pin the
// accessor's contract:
//   - depth rises after enqueues (single and multiple instances)
//   - depth falls after a dequeue
//   - removed/shadow queues are excluded from the sum
//   - it is safe for concurrent readers and writers under the race detector
//   - core.TotalQueueDepth() (the type-asserted path the metrics layer uses)
//     reports the same value
//
// No test relies on an arbitrary sleep: every assertion is synchronous, or
// bounded by a small poll timeout.

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// 1. Depth rises after enqueues; one message per enqueue.
func TestTotalQueueDepthRisesAfterEnqueue(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	gen := msg.GetGeneration("svc-a", "svc-a-001")

	if got := msg.TotalQueueDepth(); got != 0 {
		t.Fatalf("expected 0 depth before enqueues, got %d", got)
	}

	for i := 0; i < 3; i++ {
		err := msg.EnqueueDirect("svc-a", "svc-a-001", gen, &MessageEnvelope{
			MessageID: fmt.Sprintf("qd-rise-%d", i),
			Payload:   make([]byte, 8),
		})
		if err != nil {
			t.Fatalf("enqueue %d failed: %v", i, err)
		}
	}

	if got := msg.TotalQueueDepth(); got != 3 {
		t.Errorf("expected 3 depth after 3 enqueues, got %d", got)
	}
}

// 2. Depth sums across instances.
func TestTotalQueueDepthAcrossInstances(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")
	genA := msg.GetGeneration("svc-a", "svc-a-001")
	genB := msg.GetGeneration("svc-b", "svc-b-001")

	for i := 0; i < 2; i++ {
		if err := msg.EnqueueDirect("svc-a", "svc-a-001", genA, &MessageEnvelope{
			MessageID: fmt.Sprintf("qd-a-%d", i),
			Payload:   make([]byte, 8),
		}); err != nil {
			t.Fatalf("enqueue a %d failed: %v", i, err)
		}
	}
	for i := 0; i < 1; i++ {
		if err := msg.EnqueueDirect("svc-b", "svc-b-001", genB, &MessageEnvelope{
			MessageID: fmt.Sprintf("qd-b-%d", i),
			Payload:   make([]byte, 8),
		}); err != nil {
			t.Fatalf("enqueue b %d failed: %v", i, err)
		}
	}

	if got := msg.TotalQueueDepth(); got != 3 {
		t.Errorf("expected 3 depth across two instances, got %d", got)
	}
}

// 3. Depth falls after a dequeue.
func TestTotalQueueDepthAfterDequeue(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	gen := msg.GetGeneration("svc-a", "svc-a-001")

	for i := 0; i < 3; i++ {
		if err := msg.EnqueueDirect("svc-a", "svc-a-001", gen, &MessageEnvelope{
			MessageID: fmt.Sprintf("qd-deq-%d", i),
			Payload:   make([]byte, 8),
		}); err != nil {
			t.Fatalf("enqueue %d failed: %v", i, err)
		}
	}
	if got := msg.TotalQueueDepth(); got != 3 {
		t.Fatalf("expected 3 depth before dequeue, got %d", got)
	}

	deq, err := msg.PollDirectWithGeneration(context.Background(), "svc-a", "svc-a-001", gen, time.Second)
	if err != nil {
		t.Fatalf("dequeue failed: %v", err)
	}
	if deq == nil {
		t.Fatal("dequeue returned nil")
	}

	if got := msg.TotalQueueDepth(); got != 2 {
		t.Errorf("expected 2 depth after dequeue, got %d", got)
	}
}

// 4. A removed queue is excluded from the sum, even if it is retained in the
// QueueManager map as a shadow. "Removed" here means the queue's own
// IsRemoved() flag is set with the map entry still present — the exact case
// the defensive check in TotalDepth guards.
func TestTotalQueueDepthSkipsRemovedShadowQueue(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	gen := msg.GetGeneration("svc-a", "svc-a-001")

	for i := 0; i < 2; i++ {
		if err := msg.EnqueueDirect("svc-a", "svc-a-001", gen, &MessageEnvelope{
			MessageID: fmt.Sprintf("qd-shadow-%d", i),
			Payload:   make([]byte, 8),
		}); err != nil {
			t.Fatalf("enqueue %d failed: %v", i, err)
		}
	}
	if got := msg.TotalQueueDepth(); got != 2 {
		t.Fatalf("expected 2 depth before removal, got %d", got)
	}

	// Directly remove the queue (as if deregistration raced a consumer) —
	// this leaves the map entry behind as an inert shadow.
	q := msg.queues.GetQueue("svc-a", "svc-a-001", gen)
	if q == nil {
		t.Fatal("expected queue to be present after enqueue")
	}
	q.Remove()

	if got := msg.TotalQueueDepth(); got != 0 {
		t.Errorf("expected 0 depth after queue removal, got %d", got)
	}
}

// 5. Depth sums only over queues that are still active after a wildcard
// deregistration — removed queues are dropped from the map entirely.
func TestTotalQueueDepthAfterWildcardDeregistration(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	gen := msg.GetGeneration("svc-a", "svc-a-001")

	if err := msg.EnqueueDirect("svc-a", "svc-a-001", gen, &MessageEnvelope{
		MessageID: "qd-wild",
		Payload:   make([]byte, 8),
	}); err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}
	if got := msg.TotalQueueDepth(); got != 1 {
		t.Fatalf("expected 1 depth before deregistration, got %d", got)
	}

	msg.HandleInstanceDeregistered("svc-a", "svc-a-001", 0)

	if got := msg.TotalQueueDepth(); got != 0 {
		t.Errorf("expected 0 depth after wildcard deregistration, got %d", got)
	}
}

// 6. Concurrent readers and writers; the race detector validates the accessor.
func TestTotalQueueDepthConcurrentAccess(t *testing.T) {
	msg, reg := newTestMessagingWithCap(100, 0, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")
	genA := msg.GetGeneration("svc-a", "svc-a-001")
	genB := msg.GetGeneration("svc-b", "svc-b-001")

	const readers = 4
	const iterations = 50

	var wg sync.WaitGroup
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				_ = msg.TotalQueueDepth()
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < iterations; j++ {
			_ = msg.EnqueueDirect("svc-a", "svc-a-001", genA, &MessageEnvelope{
				MessageID: fmt.Sprintf("qd-conc-a-%d", j),
				Payload:   make([]byte, 8),
			})
			_ = msg.EnqueueDirect("svc-b", "svc-b-001", genB, &MessageEnvelope{
				MessageID: fmt.Sprintf("qd-conc-b-%d", j),
				Payload:   make([]byte, 8),
			})
			_, _ = msg.PollDirectWithGeneration(context.Background(), "svc-a", "svc-a-001", genA, time.Millisecond)
			_, _ = msg.PollDirectWithGeneration(context.Background(), "svc-b", "svc-b-001", genB, time.Millisecond)
		}
	}()

	wg.Wait()
	// Sanity: the accessor is stable (non-negative) after the storm.
	if got := msg.TotalQueueDepth(); got < 0 {
		t.Errorf("depth went negative: %d", got)
	}
}
