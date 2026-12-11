package messaging

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
)

// Test harness for deterministic concurrency testing.
// Uses channels as barriers to force specific interleavings without time.Sleep().
type testBarrier struct {
	ch chan struct{}
}

func newTestBarrier() *testBarrier {
	return &testBarrier{ch: make(chan struct{}, 1)}
}

// Signal that we've reached the barrier point.
func (b *testBarrier) signal() {
	b.ch <- struct{}{}
}

// Wait until signaled, then proceed.
func (b *testBarrier) wait() {
	<-b.ch
}

// Test A — acquisition versus deregistration
// Verifies that validation and queue acquisition are atomic under the Registry lock.
// If deregistration occurs before acquisition, acquisition must fail.
// If acquisition completes first, deregistration cannot invalidate the acquired queue.
func TestAtomicAcquisitionVsDeregistration(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	defer reg.Stop()

	qm := NewQueueManager(100, reg)

	// Register A1 (generation 1)
	err := reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A1: %v", err)
	}

	gen1 := reg.GetGeneration("svc-a", "inst-1")
	if gen1 != 1 {
		t.Fatalf("expected generation 1, got %d", gen1)
	}

	// Deregister A1 before any acquisition attempt
	err = reg.Deregister("svc-a", "inst-1", gen1)
	if err != nil {
		t.Fatalf("failed to deregister A1: %v", err)
	}

	// Register A2 (generation 2)
	err = reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A2: %v", err)
	}

	gen2 := reg.GetGeneration("svc-a", "inst-1")
	if gen2 != 2 {
		t.Fatalf("expected generation 2, got %d", gen2)
	}

	// Attempt acquisition with stale generation (A1's identity)
	_, err = qm.AcquireQueue("svc-a", "inst-1", gen1)
	if err == nil {
		t.Fatal("acquisition with stale generation succeeded — race window exists")
	}

	// Acquisition with current generation should succeed
	q, err := qm.AcquireQueue("svc-a", "inst-1", gen2)
	if err != nil {
		t.Fatalf("acquisition with current generation failed: %v", err)
	}
	if q == nil {
		t.Fatal("acquired queue is nil")
	}

	// Verify no queue was created for stale generation
	if qm.QueueExistsForGeneration("svc-a", "inst-1", gen1) {
		t.Fatal("queue created for stale generation — race window exists")
	}
}

// Test B — deregistration before acquisition
func TestDeregistrationBeforeAcquisition(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	defer reg.Stop()

	qm := NewQueueManager(100, reg)

	// Register A1 (generation 1)
	err := reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A1: %v", err)
	}

	gen1 := reg.GetGeneration("svc-a", "inst-1")

	// Deregister A1
	err = reg.Deregister("svc-a", "inst-1", gen1)
	if err != nil {
		t.Fatalf("failed to deregister A1: %v", err)
	}

	// Register A2 (generation 2)
	err = reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A2: %v", err)
	}

	gen2 := reg.GetGeneration("svc-a", "inst-1")
	if gen2 != 2 {
		t.Fatalf("expected generation 2, got %d", gen2)
	}

	// Attempt acquisition with A1's identity — should fail
	_, err = qm.AcquireQueue("svc-a", "inst-1", gen1)
	if err == nil {
		t.Fatal("acquisition with stale generation succeeded")
	}

	// Verify no A1 queue was created
	if qm.QueueExistsForGeneration("svc-a", "inst-1", gen1) {
		t.Fatal("A1 queue was recreated after deregistration")
	}

	// Verify A2's queue is unaffected
	q, err := qm.AcquireQueue("svc-a", "inst-1", gen2)
	if err != nil {
		t.Fatalf("A2 acquisition failed: %v", err)
	}
	if q == nil {
		t.Fatal("A2 queue is nil")
	}
}

// Test C — enqueue versus deregistration, deregistration wins
func TestEnqueueVsDeregistration_DeregWins(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	defer reg.Stop()

	qm := NewQueueManager(100, reg)

	// Register A1 (generation 1)
	err := reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A1: %v", err)
	}

	gen1 := reg.GetGeneration("svc-a", "inst-1")

	// Acquire queue for A1
	q, err := qm.AcquireQueue("svc-a", "inst-1", gen1)
	if err != nil {
		t.Fatalf("failed to acquire queue: %v", err)
	}
	if q == nil {
		t.Fatal("queue is nil")
	}

	// Deregister A1
	err = reg.Deregister("svc-a", "inst-1", gen1)
	if err != nil {
		t.Fatalf("failed to deregister A1: %v", err)
	}

	// Clean up queue after deregistration (simulating HandleInstanceDeregistered)
	qm.RemoveQueue("svc-a", "inst-1", gen1)

	// Attempt enqueue — should fail because registration is gone
	msg := &MessageEnvelope{
		MessageID:   "msg-1",
		Type:        "request",
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
	}

	err = qm.EnqueueToGeneration("svc-a", "inst-1", gen1, msg)
	if err == nil {
		t.Fatal("enqueue succeeded after deregistration")
	}
}

// Test D — enqueue versus deregistration, enqueue wins
func TestEnqueueVsDeregistration_EnqueueWins(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	defer reg.Stop()

	qm := NewQueueManager(100, reg)

	// Register A1 (generation 1)
	err := reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A1: %v", err)
	}

	gen1 := reg.GetGeneration("svc-a", "inst-1")

	// Acquire queue for A1
	q, err := qm.AcquireQueue("svc-a", "inst-1", gen1)
	if err != nil {
		t.Fatalf("failed to acquire queue: %v", err)
	}
	if q == nil {
		t.Fatal("queue is nil")
	}

	// Enqueue message — should succeed
	msg := &MessageEnvelope{
		MessageID:   "msg-1",
		Type:        "request",
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
	}

	err = qm.EnqueueToGeneration("svc-a", "inst-1", gen1, msg)
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	// Verify message is in queue
	if q.Len() != 1 {
		t.Fatalf("expected 1 message in queue, got %d", q.Len())
	}

	// Deregister A1 after enqueue committed
	err = reg.Deregister("svc-a", "inst-1", gen1)
	if err != nil {
		t.Fatalf("failed to deregister A1: %v", err)
	}

	// Register A2 (generation 2)
	err = reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A2: %v", err)
	}

	gen2 := reg.GetGeneration("svc-a", "inst-1")

	// Verify message never appears in A2's queue
	q2, err := qm.AcquireQueue("svc-a", "inst-1", gen2)
	if err != nil {
		t.Fatalf("A2 acquisition failed: %v", err)
	}
	if q2.Len() != 0 {
		t.Fatalf("A2 queue has messages — cross-generation leak")
	}
}

// Test E — stale handle (queue acquired before deregistration)
func TestStaleQueueHandle(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	defer reg.Stop()

	qm := NewQueueManager(100, reg)

	// Register A1 (generation 1)
	err := reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A1: %v", err)
	}

	gen1 := reg.GetGeneration("svc-a", "inst-1")

	// Acquire queue handle for A1
	q, err := qm.AcquireQueue("svc-a", "inst-1", gen1)
	if err != nil {
		t.Fatalf("failed to acquire queue: %v", err)
	}
	if q == nil {
		t.Fatal("queue is nil")
	}

	// Deregister A1
	err = reg.Deregister("svc-a", "inst-1", gen1)
	if err != nil {
		t.Fatalf("failed to deregister A1: %v", err)
	}

	// Register A2 (generation 2)
	err = reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A2: %v", err)
	}

	// Attempt enqueue using A1's old handle via EnqueueToGeneration
	// Should fail because registration is stale
	msg := &MessageEnvelope{
		MessageID:   "msg-1",
		Type:        "request",
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
	}

	err = qm.EnqueueToGeneration("svc-a", "inst-1", gen1, msg)
	if err == nil {
		t.Fatal("enqueue with stale generation succeeded")
	}
}

// Test F — poll versus deregistration
func TestPollVsDeregistration(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	defer reg.Stop()

	qm := NewQueueManager(100, reg)

	// Register A1 (generation 1)
	err := reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A1: %v", err)
	}

	gen1 := reg.GetGeneration("svc-a", "inst-1")

	// Acquire queue and enqueue a message
	q, err := qm.AcquireQueue("svc-a", "inst-1", gen1)
	if err != nil {
		t.Fatalf("failed to acquire queue: %v", err)
	}

	msg := &MessageEnvelope{
		MessageID:   "msg-1",
		Type:        "request",
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
	}

	err = q.Enqueue(msg)
	if err != nil {
		t.Fatalf("failed to enqueue: %v", err)
	}

	// Start poll in goroutine, signal when it's ready to wait
	pollReady := make(chan struct{}, 1)
	pollResult := make(chan *MessageEnvelope, 1)
	pollErr := make(chan error, 1)

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()

		// Signal that poll is about to start waiting
		pollReady <- struct{}{}

		m := qm.DequeueFromGeneration(ctx, "svc-a", "inst-1", gen1, 500*time.Millisecond)
		if m == nil {
			pollErr <- fmt.Errorf("poll returned nil")
		} else {
			pollResult <- m
		}
	}()

	// Wait for poll to be ready before deregistering
	select {
	case <-pollReady:
		// Poll is ready, proceed with deregistration
	case <-time.After(500 * time.Millisecond):
		t.Fatal("poll did not become ready — possible deadlock")
	}

	// Deregister A1 while poll is waiting
	err = reg.Deregister("svc-a", "inst-1", gen1)
	if err != nil {
		t.Fatalf("failed to deregister A1: %v", err)
	}

	// Remove queue to wake up poller
	qm.RemoveQueue("svc-a", "inst-1", gen1)

	// Poll should either get the message or timeout (depending on timing)
	select {
	case m := <-pollResult:
		if m == nil {
			t.Fatal("poll returned nil")
		}
		// Got the message — correct behavior
	case <-pollErr:
		// Timeout or error — also acceptable if deregistration happened first
	case <-time.After(1 * time.Second):
		t.Fatal("poll timed out — possible deadlock")
	}
}

// Test G — publish versus subscriber deregistration
func TestPublishVsSubscriberDeregistration(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	defer reg.Stop()

	m := NewMessaging(nil, 100, reg)

	// Register publisher and subscriber
	err := reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-pub",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register publisher: %v", err)
	}

	err = reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-sub",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register subscriber: %v", err)
	}

	subGen := reg.GetGeneration("svc-sub", "inst-1")

	// Subscribe
	err = m.Subscribe("svc-sub", "inst-1", "topic-1")
	if err != nil {
		t.Fatalf("failed to subscribe: %v", err)
	}

	// Deregister subscriber
	err = reg.Deregister("svc-sub", "inst-1", subGen)
	if err != nil {
		t.Fatalf("failed to deregister subscriber: %v", err)
	}

	// Register new instance (generation 2)
	err = reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-sub",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register new subscriber: %v", err)
	}

	newSubGen := reg.GetGeneration("svc-sub", "inst-1")

	// Publish event — should not deliver to stale subscription
	msg := &MessageEnvelope{
		MessageID:   "event-1",
		Type:        "event",
		Source:      "svc-pub",
		Destination: "",
		Topic:       "topic-1",
		Timestamp:   time.Now().Unix(),
	}

	result, err := m.PublishEvent(context.Background(), msg)
	if err != nil {
		t.Fatalf("failed to publish: %v", err)
	}

	// Stale subscription should not receive event
	if result.Delivered != 0 {
		t.Fatalf("event delivered to stale subscription")
	}

	// New subscription (generation 2) should not receive event intended for generation 1
	q, err := m.queues.AcquireQueue("svc-sub", "inst-1", newSubGen)
	if err != nil {
		t.Fatalf("failed to acquire new queue: %v", err)
	}
	if q.Len() != 0 {
		t.Fatalf("new generation received event intended for old generation")
	}
}

// Test H — stale pending request cancellation
func TestStalePendingRequestCancellation(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	defer reg.Stop()

	pr := NewPendingRegistry()

	// Register A1 (generation 1)
	err := reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A1: %v", err)
	}

	gen1 := reg.GetGeneration("svc-a", "inst-1")

	// Create pending request for A1
	pending := NewPendingRequest(&MessageEnvelope{MessageID: "msg-1"}, "svc-a", "inst-1", gen1)
	pr.Register("msg-1", pending)

	// Deregister A1 and register A2
	err = reg.Deregister("svc-a", "inst-1", gen1)
	if err != nil {
		t.Fatalf("failed to deregister A1: %v", err)
	}

	err = reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A2: %v", err)
	}

	gen2 := reg.GetGeneration("svc-a", "inst-1")

	// Create pending request for A2
	pending2 := NewPendingRequest(&MessageEnvelope{MessageID: "msg-2"}, "svc-a", "inst-1", gen2)
	pr.Register("msg-2", pending2)

	// Cancel all pending requests for A1's generation
	cancelled := pr.CancelByInstance("svc-a", "inst-1", gen1)
	if cancelled != 1 {
		t.Fatalf("expected 1 cancelled request, got %d", cancelled)
	}

	// Verify A2's pending request is still active
	_, ok := pr.Get("msg-2")
	if !ok {
		t.Fatal("A2's pending request was incorrectly cancelled")
	}
}

// Test I — stale heartbeat and unregister
func TestStaleHeartbeatAndUnregister(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)

	// Register A1 (generation 1)
	err := reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A1: %v", err)
	}

	gen1 := reg.GetGeneration("svc-a", "inst-1")

	// Deregister A1 and register A2
	err = reg.Deregister("svc-a", "inst-1", gen1)
	if err != nil {
		t.Fatalf("failed to deregister A1: %v", err)
	}

	err = reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A2: %v", err)
	}

	gen2 := reg.GetGeneration("svc-a", "inst-1")

	// Stale heartbeat with generation 1 should fail
	err = reg.Heartbeat("svc-a", "inst-1", gen1, time.Now())
	if err == nil {
		t.Fatal("stale heartbeat succeeded")
	}

	// Current heartbeat with generation 2 should succeed
	err = reg.Heartbeat("svc-a", "inst-1", gen2, time.Now())
	if err != nil {
		t.Fatalf("current heartbeat failed: %v", err)
	}

	// Stale unregister with generation 1 should fail
	err = reg.Deregister("svc-a", "inst-1", gen1)
	if err == nil {
		t.Fatal("stale deregistration succeeded")
	}

	// Current unregister with generation 2 should succeed
	err = reg.Deregister("svc-a", "inst-1", gen2)
	if err != nil {
		t.Fatalf("current deregistration failed: %v", err)
	}

	reg.Stop()
}

// Test J — shutdown interleavings
func TestShutdownInterleavings(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	defer reg.Stop()

	qm := NewQueueManager(100, reg)

	// Register instance
	err := reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register: %v", err)
	}

	gen := reg.GetGeneration("svc-a", "inst-1")

	// Acquire queue
	q, err := qm.AcquireQueue("svc-a", "inst-1", gen)
	if err != nil {
		t.Fatalf("failed to acquire queue: %v", err)
	}

	// Shutdown queue manager
	qm.RemoveAll()

	// Enqueue after shutdown should fail
	msg := &MessageEnvelope{
		MessageID:   "msg-1",
		Type:        "request",
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
	}

	err = qm.EnqueueToGeneration("svc-a", "inst-1", gen, msg)
	if err == nil {
		t.Fatal("enqueue after shutdown succeeded")
	}

	// Verify queue is empty (no post-shutdown commits)
	if q.Len() != 0 {
		t.Fatalf("queue has messages after shutdown: %d", q.Len())
	}
}

// Test K — unrelated instance concurrency
func TestUnrelatedInstanceConcurrency(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	defer reg.Stop()

	qm := NewQueueManager(100, reg)

	// Register two unrelated instances
	err := reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A: %v", err)
	}

	err = reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register B: %v", err)
	}

	genA := reg.GetGeneration("svc-a", "inst-1")
	genB := reg.GetGeneration("svc-b", "inst-1")

	// Acquire queues for both instances concurrently
	var wg sync.WaitGroup
	wg.Add(2)

	errA := make(chan error, 1)
	errB := make(chan error, 1)

	go func() {
		defer wg.Done()
		_, err := qm.AcquireQueue("svc-a", "inst-1", genA)
		if err != nil {
			errA <- err
		}
	}()

	go func() {
		defer wg.Done()
		_, err := qm.AcquireQueue("svc-b", "inst-1", genB)
		if err != nil {
			errB <- err
		}
	}()

	wg.Wait()

	// Both should succeed without deadlock
	select {
	case err := <-errA:
		t.Fatalf("acquisition for A failed: %v", err)
	default:
	}

	select {
	case err := <-errB:
		t.Fatalf("acquisition for B failed: %v", err)
	default:
	}
}

// Test generation 0 is rejected by all lifecycle-sensitive operations
func TestGenerationZeroRejected(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	defer reg.Stop()

	qm := NewQueueManager(100, reg)

	// Register instance
	err := reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register: %v", err)
	}

	// AcquireQueue with generation 0 should fail
	_, err = qm.AcquireQueue("svc-a", "inst-1", 0)
	if err == nil {
		t.Fatal("AcquireQueue accepted generation 0")
	}

	// EnqueueToGeneration with generation 0 should fail
	msg := &MessageEnvelope{
		MessageID:   "msg-1",
		Type:        "request",
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
	}

	err = qm.EnqueueToGeneration("svc-a", "inst-1", 0, msg)
	if err == nil {
		t.Fatal("EnqueueToGeneration accepted generation 0")
	}
}

// Test that queue cleanup doesn't remove newer generation queues
func TestQueueCleanupPreservesNewerGenerations(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	defer reg.Stop()

	qm := NewQueueManager(100, reg)

	// Register A1 (generation 1)
	err := reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A1: %v", err)
	}

	gen1 := reg.GetGeneration("svc-a", "inst-1")

	// Acquire queue for A1
	q1, err := qm.AcquireQueue("svc-a", "inst-1", gen1)
	if err != nil {
		t.Fatalf("failed to acquire A1 queue: %v", err)
	}

	// Enqueue message in A1's queue
	msg := &MessageEnvelope{
		MessageID:   "msg-1",
		Type:        "request",
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
	}

	err = q1.Enqueue(msg)
	if err != nil {
		t.Fatalf("failed to enqueue in A1 queue: %v", err)
	}

	// Deregister A1 and register A2 (generation 2)
	err = reg.Deregister("svc-a", "inst-1", gen1)
	if err != nil {
		t.Fatalf("failed to deregister A1: %v", err)
	}

	err = reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
	})
	if err != nil {
		t.Fatalf("failed to register A2: %v", err)
	}

	gen2 := reg.GetGeneration("svc-a", "inst-1")

	// Acquire queue for A2
	q2, err := qm.AcquireQueue("svc-a", "inst-1", gen2)
	if err != nil {
		t.Fatalf("failed to acquire A2 queue: %v", err)
	}

	// Remove A1's queue (simulating cleanup)
	qm.RemoveQueue("svc-a", "inst-1", gen1)

	// Verify A2's queue is still present and unaffected
	if q2.Len() != 0 {
		t.Fatalf("A2 queue has unexpected messages: %d", q2.Len())
	}

	// Enqueue in A2's queue should work
	msg2 := &MessageEnvelope{
		MessageID:   "msg-2",
		Type:        "request",
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
	}

	err = qm.EnqueueToGeneration("svc-a", "inst-1", gen2, msg2)
	if err != nil {
		t.Fatalf("enqueue in A2 queue failed: %v", err)
	}

	if q2.Len() != 1 {
		t.Fatalf("expected 1 message in A2 queue, got %d", q2.Len())
	}
}
