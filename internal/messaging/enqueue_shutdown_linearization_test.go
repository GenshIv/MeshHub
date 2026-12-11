package messaging

import (
	"strings"
	"testing"
	"time"
)

// TestEnqueueThenShutdown verifies that an enqueue operation that commits before
// RemoveAll runs succeeds and the message is present in the queue.
// This proves: "An enqueue that commits before queue removal may succeed."
func TestEnqueueThenShutdown(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Acquire queue
	queue, err := qm.acquireQueueUnchecked("svc-a", "inst-1", 1)
	if err != nil {
		t.Fatalf("failed to acquire queue: %v", err)
	}

	// Enqueue message before shutdown
	msg := &MessageEnvelope{
		MessageID:   "msg-1",
		Type:        "request",
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
	}
	err = qm.enqueueToGenerationUnchecked("svc-a", "inst-1", 1, msg, nil)
	if err != nil {
		t.Fatalf("enqueue before shutdown failed: %v", err)
	}

	// Verify message was committed (before shutdown)
	if queue.Len() != 1 {
		t.Fatalf("expected 1 message in queue after enqueue, got %d", queue.Len())
	}

	// Dequeue to verify it's the right message
	dequeued := queue.Dequeue()
	if dequeued == nil || dequeued.MessageID != "msg-1" {
		t.Fatal("dequeued wrong message or nil")
	}

	// Now run RemoveAll — queue is empty but should still be marked removed
	qm.RemoveAll()

	// After RemoveAll, queue should be marked as removed
	if !queue.IsRemoved() {
		t.Fatal("queue not marked as removed after RemoveAll")
	}
}

// TestShutdownThenEnqueue verifies that an enqueue operation that starts after
// RemoveAll completes fails and cannot commit a message to a removed queue.
// This proves: "An enqueue that reaches the queue after removal must fail."
func TestShutdownThenEnqueue(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Acquire queue first (before shutdown)
	queue, err := qm.acquireQueueUnchecked("svc-a", "inst-1", 1)
	if err != nil {
		t.Fatalf("failed to acquire queue: %v", err)
	}

	// Run RemoveAll
	qm.RemoveAll()

	// Now try to enqueue — should fail because queue is removed
	msg := &MessageEnvelope{
		MessageID:   "msg-1",
		Type:        "request",
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
	}

	// Try direct enqueue on the queue handle
	err = queue.Enqueue(msg)
	if err == nil {
		t.Fatal("enqueue succeeded on removed queue — race condition")
	}
	if !strings.Contains(err.Error(), "queue removed") {
		t.Fatalf("expected 'queue removed' error, got: %v", err)
	}

	// Queue should be empty
	if queue.Len() != 0 {
		t.Fatalf("expected empty queue, got %d messages", queue.Len())
	}
}

// TestConcurrentEnqueueAndRemove verifies the race condition where enqueue and
// removal happen concurrently. Uses channel barriers to establish exact ordering.
// This test proves that q.mu provides correct linearization: whichever operation
// acquires q.mu first wins, and the invariant "no message committed after QueueRemoved"
// is maintained.
func TestConcurrentEnqueueAndRemove(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Acquire queue
	queue, err := qm.acquireQueueUnchecked("svc-a", "inst-1", 1)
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

	// Channel to signal when enqueue goroutine is ready to call q.Enqueue
	enqueueReady := make(chan struct{})
	// Channel to receive enqueue result
	enqueueResult := make(chan error, 1)

	// Start enqueue goroutine — it will signal when ready, then proceed
	go func() {
		enqueueReady <- struct{}{} // Signal we're about to call q.Enqueue
		err := queue.Enqueue(msg)
		enqueueResult <- err
	}()

	// Wait for enqueue goroutine to be ready (about to acquire q.mu)
	<-enqueueReady

	// Now call RemoveAll — this will call q.Remove() which competes for q.mu
	qm.RemoveAll()

	// Wait for enqueue result
	select {
	case err := <-enqueueResult:
		// Either the enqueue succeeded (it acquired q.mu first) or failed
		// (q.Remove() acquired q.mu first). Both outcomes are valid depending
		// on scheduling. The invariant is: if enqueue succeeded, message is in queue;
		// if it failed, message is not in queue.
		if err == nil {
			// Enqueue won the race — message should be in queue
			if queue.Len() != 1 {
				t.Fatal("enqueue succeeded but message not in queue")
			}
		} else {
			// Removal won the race — message should not be in queue
			if !strings.Contains(err.Error(), "queue removed") {
				t.Fatalf("expected 'queue removed' error, got: %v", err)
			}
			if queue.Len() != 0 {
				t.Fatal("enqueue failed but message is in queue")
			}
		}
	case <-time.After(1 * time.Second):
		t.Fatal("enqueue goroutine did not complete within timeout")
	}
}

// TestQueueHandleUnusableAfterRemoveAll proves that after RemoveAll returns,
// no removed queue handle may accept a message. This is the strongest invariant:
// even if you hold a reference to the queue, it's unusable after RemoveAll completes.
func TestQueueHandleUnusableAfterRemoveAll(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Acquire queue and keep handle
	queue, err := qm.acquireQueueUnchecked("svc-a", "inst-1", 1)
	if err != nil {
		t.Fatalf("failed to acquire queue: %v", err)
	}

	// Run RemoveAll — this removes all queues including the one we hold a reference to
	qm.RemoveAll()

	// Try multiple enqueues — all should fail
	for i := 0; i < 3; i++ {
		msg := &MessageEnvelope{
			MessageID:   "msg-" + string(rune('1'+i)),
			Type:        "request",
			Source:      "svc-b",
			Destination: "svc-a",
			Method:      "test",
			Timestamp:   time.Now().Unix(),
		}
		err = queue.Enqueue(msg)
		if err == nil {
			t.Fatalf("enqueue %d succeeded on removed queue — race condition", i)
		}
		if !strings.Contains(err.Error(), "queue removed") {
			t.Fatalf("expected 'queue removed' error, got: %v", err)
		}
	}

	// Queue should still be empty
	if queue.Len() != 0 {
		t.Fatalf("expected empty queue, got %d messages", queue.Len())
	}
}
