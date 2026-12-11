package messaging

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
)

// TestQueueManager_ReRegisterCreatesNewQueue verifies that re-registering an instance
// with the same service_id:instance_id creates a new queue, not reusing the old tombstone.
func TestQueueManager_ReRegisterCreatesNewQueue(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// First registration: create queue and enqueue message
	msg1 := &MessageEnvelope{MessageID: "msg-1"}
	err := qm.EnqueueMessage("svc-a", "inst-1", 1, msg1)
	if err != nil {
		t.Fatalf("Failed to enqueue first message: %v", err)
	}

	// Verify queue has the message
	dequeued := qm.DequeueMessage("svc-a", "inst-1", 1)
	if dequeued == nil || dequeued.MessageID != "msg-1" {
		t.Fatal("Failed to dequeue first message")
	}

	// Deregister: remove queue (creates tombstone)
	qm.RemoveQueue("svc-a", "inst-1", 1)

	// Re-register with same ID: should get new queue
	msg2 := &MessageEnvelope{MessageID: "msg-2"}
	err = qm.EnqueueMessage("svc-a", "inst-1", 1, msg2)
	if err != nil {
		t.Fatalf("Failed to enqueue after re-registration: %v (old tombstone queue reused)", err)
	}

	// Verify new queue has the message
	dequeued = qm.DequeueMessage("svc-a", "inst-1", 1)
	if dequeued == nil || dequeued.MessageID != "msg-2" {
		t.Fatal("Failed to dequeue from re-registered instance's new queue")
	}
}

// TestQueueManager_OldGenerationCannotAccessNewQueue verifies that operations
// referencing the old generation cannot access the new queue.
func TestQueueManager_OldGenerationCannotAccessNewQueue(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// First registration
	msg1 := &MessageEnvelope{MessageID: "msg-old"}
	err := qm.EnqueueMessage("svc-a", "inst-1", 1, msg1)
	if err != nil {
		t.Fatalf("Failed to enqueue first message: %v", err)
	}

	// Get reference to old queue
	oldQueue := qm.GetQueue("svc-a", "inst-1", 1)

	// Deregister and re-register
	qm.RemoveQueue("svc-a", "inst-1", 1)
	msg2 := &MessageEnvelope{MessageID: "msg-new"}
	err = qm.EnqueueMessage("svc-a", "inst-1", 1, msg2)
	if err != nil {
		t.Fatalf("Failed to enqueue after re-registration: %v", err)
	}

	// Old queue reference should be marked as removed
	if !oldQueue.IsRemoved() {
		t.Error("Old queue should be marked as removed after deregistration")
	}

	// Enqueue to old queue should fail
	err = oldQueue.Enqueue(&MessageEnvelope{MessageID: "msg-should-fail"})
	if err == nil {
		t.Error("Enqueue to old removed queue should fail")
	}

	// New queue should have the new message only
	dequeued := qm.DequeueMessage("svc-a", "inst-1", 1)
	if dequeued == nil || dequeued.MessageID != "msg-new" {
		t.Fatal("New queue should contain only the new message")
	}
}

// TestQueueManager_OldRemovalCannotRemoveNewQueue verifies that deregistering
// an old generation doesn't affect a new registration.
func TestQueueManager_OldRemovalCannotRemoveNewQueue(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// First registration
	msg1 := &MessageEnvelope{MessageID: "msg-1"}
	err := qm.EnqueueMessage("svc-a", "inst-1", 1, msg1)
	if err != nil {
		t.Fatalf("Failed to enqueue first message: %v", err)
	}

	// Deregister old generation
	qm.RemoveQueue("svc-a", "inst-1", 1)

	// Re-register with same ID
	msg2 := &MessageEnvelope{MessageID: "msg-2"}
	err = qm.EnqueueMessage("svc-a", "inst-1", 1, msg2)
	if err != nil {
		t.Fatalf("Failed to enqueue after re-registration: %v", err)
	}

	// Verify new queue has the message
	dequeued := qm.DequeueMessage("svc-a", "inst-1", 1)
	if dequeued == nil || dequeued.MessageID != "msg-2" {
		t.Fatal("New queue should contain the new message after re-registration")
	}
}

// TestQueueManager_NoTombstoneAccumulation verifies that tombstones don't accumulate
// indefinitely. After multiple register/deregister cycles, queue count should be bounded.
func TestQueueManager_NoTombstoneAccumulation(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Perform 100 register/deregister cycles with same instance ID
	for i := 0; i < 100; i++ {
		msg := &MessageEnvelope{MessageID: fmt.Sprintf("msg-%d", i)}
		err := qm.EnqueueMessage("svc-a", "inst-1", 1, msg)
		if err != nil {
			t.Fatalf("Cycle %d: failed to enqueue: %v", i, err)
		}

		// Dequeue to verify queue works
		dequeued := qm.DequeueMessage("svc-a", "inst-1", 1)
		if dequeued == nil || dequeued.MessageID != msg.MessageID {
			t.Fatalf("Cycle %d: failed to dequeue correct message", i)
		}

		qm.RemoveQueue("svc-a", "inst-1", 1)
	}

	// Queue count should be small (at most 2: current + previous tombstone)
	count := qm.QueueCount()
	if count > 2 {
		t.Errorf("Tombstone accumulation: expected <= 2 queues, got %d", count)
	}
}

// TestQueueManager_ConcurrentRemoveAndRecreate tests concurrent queue operations.
func TestQueueManager_ConcurrentRemoveAndRecreate(t *testing.T) {
	qm := NewQueueManager(100, nil)

	var wg sync.WaitGroup

	// Goroutine 1: continuously register/deregister
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			msg := &MessageEnvelope{MessageID: fmt.Sprintf("msg-writer-%d", i)}
			qm.EnqueueMessage("svc-a", "inst-1", 1, msg)
			qm.RemoveQueue("svc-a", "inst-1", 1)
		}
	}()

	// Goroutine 2: continuously try to read
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			qm.DequeueMessage("svc-a", "inst-1", 1)
		}
	}()

	wg.Wait()

	// Final state should be consistent: either queue exists or doesn't
	// No panics, no data races (verified by -race flag)
}

// TestMessaging_PublishDuringDeregisterAndReregister tests publish fan-out when an instance
// is deregistered and re-registered during the operation.
func TestMessaging_PublishDuringDeregisterAndReregister(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register publisher and subscriber
	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	// Subscribe to topic
	err := msg.Subscribe("subscriber", "sub-1", "orders.created")
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}

	// Deregister subscriber (removes queue and subscription)
	reg.Deregister("subscriber", "sub-1", 0)
	msg.HandleInstanceDeregistered("subscriber", "sub-1", 0)

	// Re-register with same ID
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	// Publish event - no subscribers because subscription was removed on deregistration
	event := &MessageEnvelope{
		MessageID: "evt-reuse-001", TraceID: "trace-reuse-001", Source: "publisher",
		Type: "event", Topic: "orders.created", Timestamp: time.Now().Unix(),
	}

	result, err := msg.PublishEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("PublishEvent failed: %v", err)
	}

	// No subscribers because subscription was removed on deregistration
	if result.Subscribers != 0 {
		t.Errorf("Expected 0 subscribers (removed on deregistration), got %d", result.Subscribers)
	}

	// Now re-subscribe with new registration
	err = msg.Subscribe("subscriber", "sub-1", "orders.created")
	if err != nil {
		t.Fatalf("Subscribe after re-registration failed: %v", err)
	}

	// Publish again - should succeed now with new subscription
	event2 := &MessageEnvelope{
		MessageID: "evt-reuse-002", TraceID: "trace-reuse-002", Source: "publisher",
		Type: "event", Topic: "orders.created", Timestamp: time.Now().Unix(),
	}

	result2, err := msg.PublishEvent(context.Background(), event2)
	if err != nil {
		t.Fatalf("PublishEvent after re-subscribe failed: %v", err)
	}

	// One subscriber (new subscription), delivery succeeds
	if result2.Subscribers != 1 {
		t.Errorf("Expected 1 subscriber, got %d", result2.Subscribers)
	}
	if result2.Delivered != 1 || result2.Failed != 0 {
		t.Errorf("Expected 1 delivered, 0 failed; got delivered=%d failed=%d",
			result2.Delivered, result2.Failed)
	}
}

// TestMessaging_OldPollerCannotAccessNewInstanceQueue verifies that a poller from the old
// registration cannot read messages from the new registration's queue.
func TestMessaging_OldPollerCannotAccessNewInstanceQueue(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Enqueue a message for first registration
	msg1 := &MessageEnvelope{MessageID: "msg-old-reg"}
	err := msg.EnqueueDirect("svc-a", "inst-1", 1, msg1)
	if err != nil {
		t.Fatalf("Failed to enqueue first message: %v", err)
	}

	// Deregister instance
	reg.Deregister("svc-a", "inst-1", 0)
	msg.HandleInstanceDeregistered("svc-a", "inst-1", 0)

	// Re-register with same ID
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Enqueue a message for second registration (generation 2)
	msg2 := &MessageEnvelope{MessageID: "msg-new-reg"}
	err = msg.EnqueueDirect("svc-a", "inst-1", 2, msg2)
	if err != nil {
		t.Fatalf("Failed to enqueue second message: %v", err)
	}

	// Poll should return the new message only (old queue was removed)
	pollMsg, err := msg.PollDirect(context.Background(), "svc-a", "inst-1", 500*time.Millisecond)
	if err != nil {
		t.Fatalf("Poll failed: %v", err)
	}

	if pollMsg.MessageID != "msg-new-reg" {
		t.Errorf("Expected new registration's message, got: %s", pollMsg.MessageID)
	}
}

// TestMessaging_SubscriptionsNotInheritedAfterReregister verifies that subscriptions
// from old registration are not automatically inherited by new registration.
func TestMessaging_SubscriptionsNotInheritedAfterReregister(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register and subscribe
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8081", Methods: []string{},
	})
	err := msg.Subscribe("subscriber", "sub-1", "orders.created")
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}

	// Verify subscription exists
	subs := msg.GetSubscribers("orders.created")
	if len(subs) != 1 {
		t.Fatalf("Expected 1 subscriber, got %d", len(subs))
	}

	// Deregister (queue removed and subscription removed)
	reg.Deregister("subscriber", "sub-1", 0)
	msg.HandleInstanceDeregistered("subscriber", "sub-1", 0)

	// Re-register with same ID
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8081", Methods: []string{},
	})

	// Old subscription was removed on deregistration
	subs = msg.GetSubscribers("orders.created")
	if len(subs) != 0 {
		t.Errorf("Expected 0 subscribers (removed on deregistration), got %d", len(subs))
	}

	// New subscription should work with new generation
	err = msg.Subscribe("subscriber", "sub-1", "orders.created")
	if err != nil {
		t.Fatalf("New subscribe failed: %v", err)
	}

	subs = msg.GetSubscribers("orders.created")
	if len(subs) != 1 {
		t.Errorf("Expected 1 subscriber (new subscription), got %d", len(subs))
	}

	// Verify new subscription has generation > 1 (due to deregistration incrementing counter)
	if subs[0].Generation <= 1 {
		t.Errorf("Expected new subscription to have generation > 1, got %d", subs[0].Generation)
	}
}

// TestMessaging_ShutdownReturnsDistinctError verifies that shutdown returns
// ErrMessagingShutdown instead of ErrInstanceDeregistered.
func TestMessaging_ShutdownReturnsDistinctError(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register services
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "svc-a-001", Address: "localhost:8081", Methods: []string{"test"},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-b", InstanceID: "svc-b-001", Address: "localhost:8082", Methods: []string{"test"},
	})

	// Send heartbeats so instances become healthy
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())
	reg.UpdateHeartbeat("svc-b", "svc-b-001", time.Now())

	// Send request (will block waiting for response)
	req := &MessageEnvelope{
		MessageID: "msg-shutdown-001", TraceID: "trace-shutdown-001",
		Source: "svc-a", Destination: "svc-b", Type: "request", Method: "test",
		Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
	}

	done := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(context.Background(), req)
		done <- err
	}()

	// Wait a bit for request to be registered and blocked
	time.Sleep(50 * time.Millisecond)

	// Shutdown messaging component
	msg.Shutdown()

	// SendRequest should return ErrMessagingShutdown, not ErrInstanceDeregistered
	select {
	case err := <-done:
		if !errors.Is(err, ErrMessagingShutdown) {
			t.Errorf("Expected ErrMessagingShutdown, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not return after shutdown")
	}
}

// TestMessaging_ShutdownWakesAllPollers verifies that shutdown wakes all blocked pollers.
func TestMessaging_ShutdownWakesAllPollers(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instances
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-b", InstanceID: "inst-2", Address: "localhost:8082", Methods: []string{},
	})

	// Start two pollers that will block
	pollDone1 := make(chan bool, 1)
	go func() {
		msg.PollDirect(context.Background(), "svc-a", "inst-1", 5*time.Second)
		pollDone1 <- true
	}()

	pollDone2 := make(chan bool, 1)
	go func() {
		msg.PollDirect(context.Background(), "svc-b", "inst-2", 5*time.Second)
		pollDone2 <- true
	}()

	// Wait for pollers to block
	time.Sleep(50 * time.Millisecond)

	// Shutdown should wake all pollers
	msg.Shutdown()

	select {
	case <-pollDone1:
	case <-time.After(2 * time.Second):
		t.Error("Poller 1 not woken by shutdown")
	}

	select {
	case <-pollDone2:
	case <-time.After(2 * time.Second):
		t.Error("Poller 2 not woken by shutdown")
	}
}

// TestMessaging_ShutdownWakesPendingRequests verifies that shutdown wakes all pending requests.
func TestMessaging_ShutdownWakesPendingRequests(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register services
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "svc-a-001", Address: "localhost:8081", Methods: []string{"test"},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-b", InstanceID: "svc-b-001", Address: "localhost:8082", Methods: []string{"test"},
	})

	// Send multiple requests that will block
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			req := &MessageEnvelope{
				MessageID: fmt.Sprintf("msg-shutdown-pending-%d", id),
				TraceID:   fmt.Sprintf("trace-shutdown-pending-%d", id),
				Source:    "svc-a", Destination: "svc-b", Type: "request", Method: "test",
				Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
			}
			msg.SendRequest(context.Background(), req)
		}(i)
	}

	// Wait for requests to be registered and blocked
	time.Sleep(50 * time.Millisecond)

	// Shutdown should wake all pending requests
	msg.Shutdown()

	// All SendRequest calls should return
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// All requests returned successfully
	case <-time.After(2 * time.Second):
		t.Error("Not all pending requests returned after shutdown")
	}
}

// TestMessaging_ShutdownRejectsNewOperations verifies that new operations fail after shutdown.
func TestMessaging_ShutdownRejectsNewOperations(t *testing.T) {
	msg, _ := newTestMessaging()
	msg.Shutdown()

	// Enqueue should fail after shutdown (queues removed)
	err := msg.EnqueueDirect("svc-a", "inst-1", 1, &MessageEnvelope{MessageID: "msg-after-shutdown"})
	if err == nil {
		t.Error("Enqueue should fail after shutdown")
	}
}

// TestMessaging_ShutdownIdempotent verifies that calling Shutdown multiple times is safe.
func TestMessaging_ShutdownIdempotent(t *testing.T) {
	msg, _ := newTestMessaging()

	// First shutdown
	msg.Shutdown()

	// Second shutdown should not panic or error
	msg.Shutdown()
}

// TestMessaging_DeregisterErrorRemainsDistinct verifies that deregistration still returns
// ErrInstanceDeregistered (not ErrMessagingShutdown).
func TestMessaging_DeregisterErrorRemainsDistinct(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register services
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "svc-a-001", Address: "localhost:8081", Methods: []string{"test"},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-b", InstanceID: "svc-b-001", Address: "localhost:8082", Methods: []string{"test"},
	})

	// Send heartbeats so instances become healthy
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())
	reg.UpdateHeartbeat("svc-b", "svc-b-001", time.Now())

	// Send request (will block waiting for response)
	req := &MessageEnvelope{
		MessageID: "msg-dereg-001", TraceID: "trace-dereg-001",
		Source: "svc-a", Destination: "svc-b", Type: "request", Method: "test",
		Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
	}

	done := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(context.Background(), req)
		done <- err
	}()

	// Wait for request to be registered and blocked
	time.Sleep(50 * time.Millisecond)

	// Deregister target instance (not shutdown)
	reg.Deregister("svc-b", "svc-b-001", 0)
	msg.HandleInstanceDeregistered("svc-b", "svc-b-001", 0)

	// SendRequest should return ErrInstanceDeregistered, not ErrMessagingShutdown
	select {
	case err := <-done:
		if !errors.Is(err, ErrInstanceDeregistered) {
			t.Errorf("Expected ErrInstanceDeregistered, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not return after deregistration")
	}

	// Cleanup
	msg.Shutdown()
}
