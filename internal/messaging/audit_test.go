package messaging

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
)

// TestPendingRegistry_ConcurrentCompleteCancel tests race between Complete and Cancel
func TestPendingRegistry_ConcurrentCompleteCancel(t *testing.T) {
	pr := NewPendingRegistry()

	req := NewPendingRequest(&MessageEnvelope{
		MessageID: "msg-test-001",
	}, "svc-a", "inst-1", 1)
	pr.Register("msg-test-001", req)

	var wg sync.WaitGroup
	completed := make(chan bool, 1)
	cancelled := make(chan bool, 1)

	// Try to complete
	wg.Add(1)
	go func() {
		defer wg.Done()
		resp := &MessageEnvelope{MessageID: "resp-001"}
		if pr.Complete("msg-test-001", resp) {
			completed <- true
		}
	}()

	// Try to cancel simultaneously
	wg.Add(1)
	go func() {
		defer wg.Done()
		if pr.Cancel("msg-test-001") {
			cancelled <- true
		}
	}()

	wg.Wait()

	// Exactly one should succeed
	select {
	case <-completed:
		// Completion won - check that cancel didn't also win
		select {
		case <-cancelled:
			t.Error("Both Complete and Cancel succeeded")
		default:
			// OK - only completion succeeded
		}
	case <-cancelled:
		// Cancellation won - check that complete didn't also win
		select {
		case <-completed:
			t.Error("Both Complete and Cancel succeeded")
		default:
			// OK - only cancellation succeeded
		}
	default:
		t.Error("Neither Complete nor Cancel succeeded")
	}

	// Request should be removed from registry
	if _, ok := pr.Get("msg-test-001"); ok {
		t.Error("Request still in registry after completion/cancellation")
	}
}

// TestPendingRegistry_DoubleComplete tests that second completion fails
func TestPendingRegistry_DoubleComplete(t *testing.T) {
	pr := NewPendingRegistry()

	req := NewPendingRequest(&MessageEnvelope{
		MessageID: "msg-test-002",
	}, "svc-a", "inst-1", 1)
	pr.Register("msg-test-002", req)

	resp1 := &MessageEnvelope{MessageID: "resp-002"}
	if !pr.Complete("msg-test-002", resp1) {
		t.Fatal("First completion failed")
	}

	// Second completion should fail
	resp2 := &MessageEnvelope{MessageID: "resp-003"}
	if pr.Complete("msg-test-002", resp2) {
		t.Error("Second completion succeeded (should have failed)")
	}
}

// TestPendingRegistry_LateResponse tests that late response doesn't complete request twice
func TestPendingRegistry_LateResponse(t *testing.T) {
	pr := NewPendingRegistry()

	req := NewPendingRequest(&MessageEnvelope{
		MessageID: "msg-test-003",
	}, "svc-a", "inst-1", 1)
	pr.Register("msg-test-003", req)

	// Complete the request
	resp1 := &MessageEnvelope{MessageID: "resp-004"}
	if !pr.Complete("msg-test-003", resp1) {
		t.Fatal("First completion failed")
	}

	// Late response arrives after timeout/cancellation
	time.Sleep(50 * time.Millisecond)
	resp2 := &MessageEnvelope{MessageID: "resp-005"}
	if pr.Complete("msg-test-003", resp2) {
		t.Error("Late response completed request (should have failed)")
	}
}

// TestQueue_EnqueueRemoveRace tests concurrent enqueue and remove
func TestQueue_EnqueueRemoveRace(t *testing.T) {
	qm := NewQueueManager(100, nil)

	var wg sync.WaitGroup

	// Concurrent enqueues
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			msg := &MessageEnvelope{
				MessageID: fmt.Sprintf("msg-race-%d", idx),
			}
			qm.EnqueueMessage("svc-a", "inst-1", 1, msg)
		}(i)
	}

	// Concurrent removes
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			qm.RemoveQueue("svc-a", "inst-1", 1)
		}()
	}

	wg.Wait()

	// No panic means success - race conditions handled correctly
}

// TestQueue_DequeueRemoveRace tests concurrent dequeue and remove
func TestQueue_DequeueRemoveRace(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Enqueue some messages first
	for i := 0; i < 5; i++ {
		msg := &MessageEnvelope{
			MessageID: fmt.Sprintf("msg-race2-%d", i),
		}
		qm.EnqueueMessage("svc-a", "inst-1", 1, msg)
	}

	var wg sync.WaitGroup

	// Concurrent dequeues with timeout
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			qm.DequeueMessageWithTimeout(ctx, "svc-a", "inst-1", 1, 50*time.Millisecond)
		}()
	}

	// Concurrent remove
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(10 * time.Millisecond) // Let dequeues start
		qm.RemoveQueue("svc-a", "inst-1", 1)
	}()

	wg.Wait()

	// No panic means success
}

// TestMultiplePollers tests multiple pollers competing for messages
func TestMultiplePollers(t *testing.T) {
	msg, reg := newTestMessaging()

	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "svc-a-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())

	// Enqueue 5 messages
	for i := 0; i < 5; i++ {
		req := &MessageEnvelope{
			MessageID:   fmt.Sprintf("msg-multi-%d", i),
			TraceID:     "trace-multi",
			Source:      "client",
			Destination: "svc-a",
			Method:      "test.method",
			Type:        "request",
			Timestamp:   time.Now().Unix(),
		}
		msg.EnqueueDirect("svc-a", "svc-a-001", 1, req)
	}

	// Start 3 pollers competing for messages
	var wg sync.WaitGroup
	pollResults := make(chan *MessageEnvelope, 5)

	for p := 0; p < 3; p++ {
		wg.Add(1)
		go func(pollerID int) {
			defer wg.Done()
			for {
				ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				pollMsg, err := msg.PollDirect(ctx, "svc-a", "svc-a-001", 100*time.Millisecond)
				cancel()

				if err != nil {
					break // Timeout or queue empty
				}

				pollResults <- pollMsg
			}
		}(p)
	}

	wg.Wait()
	close(pollResults)

	// All 5 messages should be received exactly once
	received := make(map[string]bool)
	count := 0
	for m := range pollResults {
		if received[m.MessageID] {
			t.Errorf("Message %s received twice", m.MessageID)
		}
		received[m.MessageID] = true
		count++
	}

	if count != 5 {
		t.Errorf("Expected 5 messages, got %d", count)
	}
}

// TestQueueRecreation tests that queues ARE recreated after removal with a new generation.
// This enables instance re-registration with the same ID to get a fresh queue, solving
// the tombstone queue problem where old removed queues would receive messages.
func TestQueueRecreation(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Create and use queue (generation 1)
	msg1 := &MessageEnvelope{MessageID: "msg-cre-001"}
	qm.EnqueueMessage("svc-a", "inst-1", 1, msg1)
	qm.DequeueMessage("svc-a", "inst-1", 1)

	// Remove queue (instance deregistered) - increments generation to 2
	qm.RemoveQueue("svc-a", "inst-1", 1)

	// Enqueue again - should succeed because a new generation is created
	// This represents the instance re-registering with the same ID
	msg2 := &MessageEnvelope{MessageID: "msg-cre-002"}
	err := qm.EnqueueMessage("svc-a", "inst-1", 1, msg2)
	if err != nil {
		t.Fatalf("Expected enqueue to succeed after queue removal (new generation), got error: %v", err)
	}

	// Dequeue should return the new message, not stale data
	msg := qm.DequeueMessage("svc-a", "inst-1", 1)
	if msg == nil || msg.MessageID != "msg-cre-002" {
		t.Errorf("Expected to dequeue msg-cre-002 from new generation queue, got: %v", msg)
	}
}

// TestDeregistrationCancelsPending tests that deregistration immediately cancels pending requests
func TestDeregistrationCancelsPending(t *testing.T) {
	msg, reg := newTestMessaging()

	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "svc-a-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())

	// Send request (will block waiting for response)
	req := &MessageEnvelope{
		MessageID:   "msg-dereg-pending",
		TraceID:     "trace-dereg",
		Source:      "client",
		Destination: "svc-a",
		Method:      "test.method",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
	}

	done := make(chan error, 1)
	go func() {
		// Use a long timeout to ensure deregistration triggers cancellation first
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := msg.SendRequest(ctx, req)
		done <- err
	}()

	// Wait for request to be queued and pending
	time.Sleep(100 * time.Millisecond)

	// Verify request is in pending registry
	if _, ok := msg.pending.Get("msg-dereg-pending"); !ok {
		t.Fatal("Request not in pending registry before deregistration")
	}

	// Deregister instance - should immediately cancel pending request
	msg.HandleInstanceDeregistered("svc-a", "svc-a-001", 0)

	// Verify request was removed from pending registry
	if _, ok := msg.pending.Get("msg-dereg-pending"); ok {
		t.Error("Request still in pending registry after deregistration")
	}

	// Request should complete with cancellation error quickly (not timeout)
	select {
	case err := <-done:
		if err == nil {
			t.Error("Expected error after deregistration, got success")
		}
		// Should be cancelled, not timeout (timeout would take 5 seconds)
	case <-time.After(1 * time.Second):
		t.Error("Timeout waiting for request to complete after deregistration (should have been cancelled immediately)")
	}
}

// TestShutdownWakesBlockedOperations tests that shutdown wakes blocked operations
func TestShutdownWakesBlockedOperations(t *testing.T) {
	msg, _ := newTestMessaging()

	// Start a blocked poller
	pollDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err := msg.PollDirect(ctx, "svc-a", "inst-1", 1*time.Second)
		pollDone <- err
	}()

	// Wait for poller to block
	time.Sleep(100 * time.Millisecond)

	// Shutdown should wake up blocked operations
	msg.Shutdown()

	select {
	case err := <-pollDone:
		// Should get timeout or error, not hang forever
		if err == nil {
			t.Error("Expected error after shutdown, got success")
		}
	case <-time.After(2 * time.Second):
		t.Error("Poller still blocked after shutdown (should have been woken)")
	}
}

// TestPayloadOwnership verifies payload is not modified during queue operations
func TestPayloadOwnership(t *testing.T) {
	qm := NewQueueManager(100, nil)

	originalPayload := []byte(`{"test":"data"}`)
	msg := &MessageEnvelope{
		MessageID: "msg-payload-own",
		Payload:   originalPayload,
	}

	// Enqueue
	err := qm.EnqueueMessage("svc-a", "inst-1", 1, msg)
	if err != nil {
		t.Fatalf("Failed to enqueue: %v", err)
	}

	// Dequeue
	dequeued := qm.DequeueMessage("svc-a", "inst-1", 1)
	if dequeued == nil {
		t.Fatal("Failed to dequeue")
	}

	// Payload should be identical (same pointer or same content)
	if string(dequeued.Payload) != string(originalPayload) {
		t.Errorf("Payload modified during queue operations: got %s, expected %s",
			string(dequeued.Payload), string(originalPayload))
	}
}
