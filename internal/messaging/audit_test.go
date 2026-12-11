package messaging

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
)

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
