package messaging

import (
	"strings"
	"testing"
	"time"
)

// TestAcquireQueueVersusRemoveAll verifies that AcquireQueue cannot return a usable
// queue after RemoveAll has completed. Uses channel barriers to establish exact
// interleaving: RemoveAll runs first, then AcquireQueue is allowed to proceed and
// must observe the shutdown state.
func TestAcquireQueueVersusRemoveAll(t *testing.T) {
	// Use nil genProvider to test QueueManager locking in isolation
	qm := NewQueueManager(100, nil)

	// Channel to signal when AcquireQueue should proceed
	acquireProceed := make(chan struct{})
	// Channel to receive result from acquire goroutine
	acquireResult := make(chan error, 1)
	acquireQueueCh := make(chan *InstanceQueue, 1)

	// Goroutine A: Blocked until signaled to attempt acquisition
	go func() {
		<-acquireProceed // Wait for RemoveAll to complete first
		q, err := qm.acquireQueueUnchecked("svc-a", "inst-1", 1)
		acquireResult <- err
		acquireQueueCh <- q
	}()

	// Goroutine B (main thread): Run RemoveAll first
	qm.RemoveAll()

	// Now signal AcquireQueue to proceed — it must observe shutdown state
	close(acquireProceed)

	// Wait for acquire goroutine to complete
	select {
	case err := <-acquireResult:
		if err == nil {
			t.Fatal("AcquireQueue did not return error after RemoveAll")
		}
		if !strings.Contains(err.Error(), "shutting down") {
			t.Fatalf("Expected 'shutting down' error, got: %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("AcquireQueue goroutine did not complete within timeout")
	}

	// Verify no queue was returned
	select {
	case q := <-acquireQueueCh:
		if q != nil {
			t.Fatal("AcquireQueue returned a queue after RemoveAll — race condition")
		}
	default:
		// No queue sent, which is fine
	}
}

// TestEnqueueVersusRemoveAll verifies that EnqueueToGeneration cannot commit a message
// after RemoveAll has completed. Uses channel barriers to establish exact interleaving.
func TestEnqueueVersusRemoveAll(t *testing.T) {
	// Use nil genProvider to test QueueManager locking in isolation
	qm := NewQueueManager(100, nil)

	// First, create a queue for the identity (before shutdown)
	queue, err := qm.acquireQueueUnchecked("svc-a", "inst-1", 1)
	if err != nil {
		t.Fatalf("failed to acquire initial queue: %v", err)
	}
	if queue == nil {
		t.Fatal("acquired queue is nil")
	}

	// Prepare message
	msg := &MessageEnvelope{
		MessageID:   "msg-1",
		Type:        "request",
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
	}

	// Channel to signal when Enqueue should proceed
	enqueueProceed := make(chan struct{})
	// Channel to receive result from enqueue goroutine
	enqueueResult := make(chan error, 1)

	// Goroutine A: Blocked until signaled to attempt enqueue
	go func() {
		<-enqueueProceed // Wait for RemoveAll to complete first
		err := qm.enqueueToGenerationUnchecked("svc-a", "inst-1", 1, msg, nil)
		enqueueResult <- err
	}()

	// Goroutine B (main thread): Run RemoveAll first
	qm.RemoveAll()

	// Now signal Enqueue to proceed — it must observe shutdown state
	close(enqueueProceed)

	// Wait for enqueue goroutine to complete
	select {
	case err := <-enqueueResult:
		if err == nil {
			t.Fatal("Enqueue succeeded after RemoveAll — race condition")
		}
		if !strings.Contains(err.Error(), "shutting down") &&
			!strings.Contains(err.Error(), "not found or removed") {
			t.Fatalf("Expected shutdown or removed error, got: %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("Enqueue goroutine did not complete within timeout")
	}

	// Verify no message was committed
	if queue != nil && queue.Len() > 0 {
		t.Fatal("Message was enqueued after RemoveAll — race condition")
	}
}

// TestPreShutdownQueueHandleBecomesUnusable verifies that a queue handle acquired
// before RemoveAll cannot be used for post-shutdown delivery. This proves that
// "a previously acquired queue handle must not permit post-shutdown delivery."
func TestPreShutdownQueueHandleBecomesUnusable(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Acquire queue first (no contention)
	queue, err := qm.acquireQueueUnchecked("svc-a", "inst-1", 1)
	if err != nil {
		t.Fatalf("failed to acquire queue: %v", err)
	}
	if queue == nil {
		t.Fatal("acquired queue is nil")
	}

	// Now run RemoveAll — this marks all queues as removed
	qm.RemoveAll()

	// The pre-acquired queue handle should now be unusable
	err = queue.Enqueue(&MessageEnvelope{
		MessageID: "msg-1", Type: "request", Source: "svc-b", Destination: "svc-a",
		Method: "test", Timestamp: time.Now().Unix(),
	})
	if err == nil {
		t.Fatal("pre-shutdown queue handle accepted enqueue after RemoveAll — race condition")
	}
	if !strings.Contains(err.Error(), "queue removed") {
		t.Fatalf("expected 'queue removed' error, got: %v", err)
	}
}

// TestEnqueueWinsRace verifies that if Enqueue acquires the lock first,
// it succeeds (even if RemoveAll runs immediately after).
func TestEnqueueWinsRace(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Acquire queue first
	queue, err := qm.acquireQueueUnchecked("svc-a", "inst-1", 1)
	if err != nil {
		t.Fatalf("failed to acquire queue: %v", err)
	}

	// Enqueue before shutdown
	msg := &MessageEnvelope{
		MessageID: "msg-1", Type: "request", Source: "svc-b", Destination: "svc-a",
		Method: "test", Timestamp: time.Now().Unix(),
	}
	err = qm.enqueueToGenerationUnchecked("svc-a", "inst-1", 1, msg, nil)
	if err != nil {
		t.Fatalf("failed to enqueue before shutdown: %v", err)
	}

	// Now run RemoveAll
	qm.RemoveAll()

	// Message should have been committed before shutdown
	if queue.Len() != 1 {
		t.Fatalf("expected 1 message in queue, got %d", queue.Len())
	}
}
