package messaging

import (
	"context"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
)

// registerAndHeartbeatLP registers an instance and immediately updates its heartbeat.
func registerAndHeartbeatLP(t *testing.T, reg *registry.RegistryImpl, serviceID, instanceID, address string) {
	t.Helper()
	reg.Register(registry.ServiceInfo{
		ServiceID: serviceID, InstanceID: instanceID, Address: address, Methods: []string{"test.method"},
	})
	reg.UpdateHeartbeat(serviceID, instanceID, time.Now())
}

// TestLongPoll_ContextCancellation verifies that cancelling the context
// promptly unblocks a long polling operation.
func TestLongPoll_ContextCancellation(t *testing.T) {
	msg, reg := newTestMessaging()

	registerAndHeartbeatLP(t, reg, "svc-lp", "inst-1", "localhost:8080")

	// Ensure queue exists and get generation
	generation, err := msg.EnsureQueueAndGetGeneration("svc-lp", "inst-1")
	if err != nil {
		t.Fatalf("failed to ensure queue: %v", err)
	}

	// Start a long poll with a cancellable context
	ctx, cancel := context.WithCancel(context.Background())

	pollDone := make(chan *MessageEnvelope, 1)
	pollErr := make(chan error, 1)
	go func() {
		msg, err := msg.PollDirectWithGeneration(ctx, "svc-lp", "inst-1", generation, 10*time.Second)
		pollDone <- msg
		pollErr <- err
	}()

	// Wait for poll to start blocking (no message in queue yet)
	time.Sleep(50 * time.Millisecond)

	// Cancel the context (simulates HTTP client disconnection)
	cancel()

	// Poll should return promptly with timeout error
	select {
	case msg := <-pollDone:
		if msg != nil {
			t.Error("expected nil message on context cancellation")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("poll did not return after context cancellation")
	}

	select {
	case err := <-pollErr:
		if err == nil {
			t.Error("expected error on context cancellation")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("poll error channel did not receive value")
	}
}

// TestLongPoll_MessagePreservation verifies that cancelling a blocked poll
// before a message is enqueued does not discard the message.
func TestLongPoll_MessagePreservation(t *testing.T) {
	msg, reg := newTestMessaging()

	registerAndHeartbeatLP(t, reg, "svc-lp2", "inst-1", "localhost:8080")

	generation, err := msg.EnsureQueueAndGetGeneration("svc-lp2", "inst-1")
	if err != nil {
		t.Fatalf("failed to ensure queue: %v", err)
	}

	// Start a long poll
	ctx, cancel := context.WithCancel(context.Background())

	pollDone := make(chan *MessageEnvelope, 1)
	go func() {
		m, _ := msg.PollDirectWithGeneration(ctx, "svc-lp2", "inst-1", generation, 10*time.Second)
		pollDone <- m
	}()

	time.Sleep(50 * time.Millisecond)

	// Cancel the poll before enqueuing a message
	cancel()

	select {
	case m := <-pollDone:
		if m != nil {
			t.Error("expected nil message on cancellation")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first poll did not return after cancellation")
	}

	// Now enqueue a message
	testMsg := &MessageEnvelope{
		MessageID: "msg-preserve", Source: "sender", Type: "request",
	}
	err = msg.EnqueueDirect("svc-lp2", "inst-1", generation, testMsg)
	if err != nil {
		t.Fatalf("failed to enqueue message: %v", err)
	}

	// Start a new poll — should receive the preserved message
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()

	m, err := msg.PollDirectWithGeneration(ctx2, "svc-lp2", "inst-1", generation, 2*time.Second)
	if err != nil {
		t.Fatalf("second poll failed: %v", err)
	}
	if m == nil || m.MessageID != "msg-preserve" {
		t.Errorf("expected preserved message, got: %v", m)
	}
}

// TestLongPoll_DequeueWinsBeforeCancellation verifies that if a message is
// dequeued before cancellation is observed, existing at-most-once semantics remain.
func TestLongPoll_DequeueWinsBeforeCancellation(t *testing.T) {
	msg, reg := newTestMessaging()

	registerAndHeartbeatLP(t, reg, "svc-lp3", "inst-1", "localhost:8080")

	generation, err := msg.EnsureQueueAndGetGeneration("svc-lp3", "inst-1")
	if err != nil {
		t.Fatalf("failed to ensure queue: %v", err)
	}

	// Enqueue a message first
	testMsg := &MessageEnvelope{
		MessageID: "msg-wins", Source: "sender", Type: "request",
	}
	err = msg.EnqueueDirect("svc-lp3", "inst-1", generation, testMsg)
	if err != nil {
		t.Fatalf("failed to enqueue message: %v", err)
	}

	// Start a poll — should immediately dequeue the message
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	m, err := msg.PollDirectWithGeneration(ctx, "svc-lp3", "inst-1", generation, 2*time.Second)
	if err != nil {
		t.Fatalf("poll failed: %v", err)
	}
	if m == nil || m.MessageID != "msg-wins" {
		t.Errorf("expected message to be dequeued before cancellation, got: %v", m)
	}

	// Message should not be available again (at-most-once)
	ctx2, cancel2 := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel2()

	m2, err := msg.PollDirectWithGeneration(ctx2, "svc-lp3", "inst-1", generation, 500*time.Millisecond)
	if m2 != nil {
		t.Errorf("expected no second message (at-most-once), got: %v", m2)
	}
}

// TestLongPoll_CancellationVsQueueRemoval verifies that racing context
// cancellation with queue removal does not cause panic or deadlock.
func TestLongPoll_CancellationVsQueueRemoval(t *testing.T) {
	msg, reg := newTestMessaging()

	registerAndHeartbeatLP(t, reg, "svc-lp4", "inst-1", "localhost:8080")

	generation, err := msg.EnsureQueueAndGetGeneration("svc-lp4", "inst-1")
	if err != nil {
		t.Fatalf("failed to ensure queue: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	pollDone := make(chan *MessageEnvelope, 1)
	go func() {
		m, _ := msg.PollDirectWithGeneration(ctx, "svc-lp4", "inst-1", generation, 10*time.Second)
		pollDone <- m
	}()

	time.Sleep(50 * time.Millisecond)

	// Race: cancel context and remove queue concurrently
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		cancel()
	}()
	go func() {
		defer wg.Done()
		msg.HandleInstanceDeregistered("svc-lp4", "inst-1", generation)
	}()

	wg.Wait()

	// Poll should return without panic or deadlock
	select {
	case <-pollDone:
		// Either nil (cancellation or queue removal) — both are acceptable
	case <-time.After(2 * time.Second):
		t.Fatal("poll did not return after cancellation and queue removal")
	}
}

// TestLongPoll_CancellationVsMessagingShutdown verifies that racing context
// cancellation with Messaging shutdown terminates safely.
func TestLongPoll_CancellationVsMessagingShutdown(t *testing.T) {
	msg, reg := newTestMessaging()

	registerAndHeartbeatLP(t, reg, "svc-lp5", "inst-1", "localhost:8080")

	generation, err := msg.EnsureQueueAndGetGeneration("svc-lp5", "inst-1")
	if err != nil {
		t.Fatalf("failed to ensure queue: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	pollDone := make(chan *MessageEnvelope, 1)
	go func() {
		m, _ := msg.PollDirectWithGeneration(ctx, "svc-lp5", "inst-1", generation, 10*time.Second)
		pollDone <- m
	}()

	time.Sleep(50 * time.Millisecond)

	// Race: cancel context and shutdown messaging concurrently
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		cancel()
	}()
	go func() {
		defer wg.Done()
		msg.Shutdown()
	}()

	wg.Wait()

	// Poll should return without panic or deadlock
	select {
	case <-pollDone:
		// Either nil — acceptable
	case <-time.After(2 * time.Second):
		t.Fatal("poll did not return after cancellation and shutdown")
	}
}

// TestLongPoll_GenerationIsolation verifies that cancelling a poller for
// generation A1 does not affect a poller or queue for generation A2.
func TestLongPoll_GenerationIsolation(t *testing.T) {
	msg, reg := newTestMessaging()

	registerAndHeartbeatLP(t, reg, "svc-lp6", "inst-1", "localhost:8080")

	// Get generation 1
	gen1, err := msg.EnsureQueueAndGetGeneration("svc-lp6", "inst-1")
	if err != nil {
		t.Fatalf("failed to ensure queue gen1: %v", err)
	}

	// Deregister and re-register to get generation 2
	reg.Deregister("svc-lp6", "inst-1", 0)
	msg.HandleInstanceDeregistered("svc-lp6", "inst-1", 0)
	registerAndHeartbeatLP(t, reg, "svc-lp6", "inst-1", "localhost:8081")

	gen2, err := msg.EnsureQueueAndGetGeneration("svc-lp6", "inst-1")
	if err != nil {
		t.Fatalf("failed to ensure queue gen2: %v", err)
	}

	if gen1 == gen2 {
		t.Fatal("expected different generations")
	}

	// Start poller for generation 1 (stale)
	ctx1, cancel1 := context.WithCancel(context.Background())
	poll1Done := make(chan *MessageEnvelope, 1)
	go func() {
		m, _ := msg.PollDirectWithGeneration(ctx1, "svc-lp6", "inst-1", gen1, 5*time.Second)
		poll1Done <- m
	}()

	// Start poller for generation 2 (current)
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()

	time.Sleep(50 * time.Millisecond)

	// Cancel generation 1's poller
	cancel1()

	select {
	case m := <-poll1Done:
		if m != nil {
			t.Error("expected nil from cancelled gen1 poller")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("gen1 poller did not return after cancellation")
	}

	// Enqueue message for generation 2
	testMsg := &MessageEnvelope{
		MessageID: "msg-gen2", Source: "sender", Type: "request",
	}
	err = msg.EnqueueDirect("svc-lp6", "inst-1", gen2, testMsg)
	if err != nil {
		t.Fatalf("failed to enqueue for gen2: %v", err)
	}

	// Generation 2's poller should receive the message
	m, err := msg.PollDirectWithGeneration(ctx2, "svc-lp6", "inst-1", gen2, 2*time.Second)
	if err != nil {
		t.Fatalf("gen2 poll failed: %v", err)
	}
	if m == nil || m.MessageID != "msg-gen2" {
		t.Errorf("expected message from gen2 poller, got: %v", m)
	}
}

// TestLongPoll_TimeoutBehavior verifies that a poll request still returns
// according to existing timeout semantics when its context remains active.
func TestLongPoll_TimeoutBehavior(t *testing.T) {
	msg, reg := newTestMessaging()

	registerAndHeartbeatLP(t, reg, "svc-lp7", "inst-1", "localhost:8080")

	generation, err := msg.EnsureQueueAndGetGeneration("svc-lp7", "inst-1")
	if err != nil {
		t.Fatalf("failed to ensure queue: %v", err)
	}

	// Poll with short timeout, no message should arrive
	ctx := context.Background()
	start := time.Now()
	m, err := msg.PollDirectWithGeneration(ctx, "svc-lp7", "inst-1", generation, 500*time.Millisecond)
	elapsed := time.Since(start)

	if m != nil {
		t.Errorf("expected timeout (nil message), got: %v", m)
	}
	if elapsed < 400*time.Millisecond {
		t.Errorf("poll returned too quickly (%v), expected ~500ms timeout", elapsed)
	}
}

// TestLongPoll_ConcurrentPollers verifies that multiple pollers on the same
// queue work correctly and cancelling one does not affect others.
func TestLongPoll_ConcurrentPollers(t *testing.T) {
	msg, reg := newTestMessaging()

	registerAndHeartbeatLP(t, reg, "svc-lp8", "inst-1", "localhost:8080")

	generation, err := msg.EnsureQueueAndGetGeneration("svc-lp8", "inst-1")
	if err != nil {
		t.Fatalf("failed to ensure queue: %v", err)
	}

	// Start two pollers
	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()

	poll1Done := make(chan *MessageEnvelope, 1)
	poll2Done := make(chan *MessageEnvelope, 1)

	go func() {
		m, _ := msg.PollDirectWithGeneration(ctx1, "svc-lp8", "inst-1", generation, 5*time.Second)
		poll1Done <- m
	}()

	go func() {
		m, _ := msg.PollDirectWithGeneration(ctx2, "svc-lp8", "inst-1", generation, 5*time.Second)
		poll2Done <- m
	}()

	time.Sleep(50 * time.Millisecond)

	// Cancel first poller
	cancel1()

	select {
	case <-poll1Done:
		// First poller should return promptly after cancellation
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled poller did not return")
	}

	// Second poller should still be waiting (not affected by first poller's cancellation)
	// Cancel it explicitly to clean up
	cancel2()

	select {
	case <-poll2Done:
		// Second poller returns after its own context is cancelled
	case <-time.After(2 * time.Second):
		t.Fatal("second poller did not return after its own cancellation")
	}
}
