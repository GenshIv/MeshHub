package messaging

// OD-2 — GetQueueLength corrective regression tests.
//
// The method was previously broken two ways: it read the QueueManager map with
// a non-generation-qualified key (so it could never match and always returned
// 0) and read that map under the pollers-only mutex instead of the QueueManager
// mutex (a data race). The tests below pin the corrected behavior:
//   - the method reports the actual length of the current generation's queue
//   - it returns 0 for an unknown instance (generation 0 path)
//   - it returns 0 after the queue is removed (the map entry is gone)
//   - it reports the NEW generation's length after re-registration
//   - it is safe for concurrent readers under the race detector
//
// No test relies on an arbitrary sleep or an unbounded wait: every assertion is
// synchronous or bounded (bounded iteration count, bounded poll timeout).

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// 1. Actual queue length for a registered instance in its current generation.
func TestOD2_GetQueueLengthActualLength(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	gen := msg.GetGeneration("svc-a", "svc-a-001")

	for i := 0; i < 2; i++ {
		err := msg.EnqueueDirect("svc-a", "svc-a-001", gen, &MessageEnvelope{
			MessageID: fmt.Sprintf("od2-q-%d", i),
			Payload:   make([]byte, 8),
		})
		if err != nil {
			t.Fatalf("enqueue %d failed: %v", i, err)
		}
	}

	if got := msg.GetQueueLength("svc-a", "svc-a-001"); got != 2 {
		t.Errorf("expected 2 queued messages, got %d", got)
	}
}

// 2. Returns 0 for an unknown instance (never registered).
func TestOD2_GetQueueLengthUnknownInstance(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()

	if got := msg.GetQueueLength("svc-a", "svc-a-001"); got != 0 {
		t.Errorf("expected 0 for an unknown instance, got %d", got)
	}
}

// 3. Returns 0 after the queue is removed. The instance remains registered, so
// the generation lookup succeeds; only the queue map entry is gone.
func TestOD2_GetQueueLengthAfterQueueRemoval(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	gen := msg.GetGeneration("svc-a", "svc-a-001")

	if err := msg.EnqueueDirect("svc-a", "svc-a-001", gen, &MessageEnvelope{
		MessageID: "od2-rm",
		Payload:   make([]byte, 8),
	}); err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}
	if got := msg.GetQueueLength("svc-a", "svc-a-001"); got != 1 {
		t.Fatalf("expected 1 queued message before removal, got %d", got)
	}

	// Wildcard removal: deletes the generation-qualified queue entry.
	msg.HandleInstanceDeregistered("svc-a", "svc-a-001", 0)

	if got := msg.GetQueueLength("svc-a", "svc-a-001"); got != 0 {
		t.Errorf("expected 0 after queue removal, got %d", got)
	}
}

// 4. Returns the NEW generation's length after deregistration and re-registration.
func TestOD2_GetQueueLengthAfterReregistration(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	gen1 := msg.GetGeneration("svc-a", "svc-a-001")

	for i := 0; i < 2; i++ {
		err := msg.EnqueueDirect("svc-a", "svc-a-001", gen1, &MessageEnvelope{
			MessageID: fmt.Sprintf("od2-old-%d", i),
			Payload:   make([]byte, 8),
		})
		if err != nil {
			t.Fatalf("enqueue %d failed: %v", i, err)
		}
	}
	if got := msg.GetQueueLength("svc-a", "svc-a-001"); got != 2 {
		t.Fatalf("expected 2 queued messages before deregistration, got %d", got)
	}

	// Deregister the instance and clean up the old queue.
	msg.HandleInstanceDeregistered("svc-a", "svc-a-001", 0)
	if err := reg.Deregister("svc-a", "svc-a-001", 0); err != nil {
		t.Fatalf("deregister failed: %v", err)
	}

	// Re-register — the registry allocates a new generation.
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	gen2 := msg.GetGeneration("svc-a", "svc-a-001")
	if gen2 <= gen1 {
		t.Fatalf("expected a new generation after re-registration, got %d (previous %d)", gen2, gen1)
	}

	if err := msg.EnqueueDirect("svc-a", "svc-a-001", gen2, &MessageEnvelope{
		MessageID: "od2-new",
		Payload:   make([]byte, 8),
	}); err != nil {
		t.Fatalf("enqueue after re-registration failed: %v", err)
	}

	if got := msg.GetQueueLength("svc-a", "svc-a-001"); got != 1 {
		t.Errorf("expected 1 queued message for the new generation, got %d", got)
	}
}

// 5. Concurrent readers and a writer mutate the queue set; the race detector
// validates that the corrected method never touches the QueueManager map
// outside its mutex. Bounded iterations; no arbitrary sleeps.
func TestOD2_GetQueueLengthConcurrentAccess(t *testing.T) {
	msg, reg := newTestMessagingWithCap(100, 0, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	gen := msg.GetGeneration("svc-a", "svc-a-001")

	const readers = 4
	const iterations = 50

	var wg sync.WaitGroup
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				_ = msg.GetQueueLength("svc-a", "svc-a-001")
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < iterations; j++ {
			_ = msg.EnqueueDirect("svc-a", "svc-a-001", gen, &MessageEnvelope{
				MessageID: fmt.Sprintf("od2-concurrent-%d", j),
				Payload:   make([]byte, 8),
			})
			_, _ = msg.PollDirectWithGeneration(context.Background(), "svc-a", "svc-a-001", gen, time.Millisecond)
			if j%10 == 9 {
				// Delete and recreate the queue — readers must see 0, never a race.
				msg.HandleInstanceDeregistered("svc-a", "svc-a-001", 0)
			}
		}
	}()

	wg.Wait()
}
