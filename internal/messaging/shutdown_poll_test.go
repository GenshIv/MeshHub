package messaging

import (
	"context"
	"testing"
	"time"
)

func TestShutdownPollCreatesQueue(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Create and use a queue
	err := qm.EnqueueMessage("svc-a", "inst-1", 1, &MessageEnvelope{MessageID: "msg-1"})
	if err != nil {
		t.Fatalf("Failed to enqueue: %v", err)
	}

	// Shutdown
	qm.RemoveAll()

	// Try to poll after shutdown - should not create a new queue
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	msg := qm.DequeueMessageWithTimeout(ctx, "svc-a", "inst-1", 1, 100*time.Millisecond)

	// Check if a new queue was created (bug)
	if qm.QueueCount() > 0 {
		t.Errorf("Bug: Poll after shutdown created a new queue. Queue count: %d", qm.QueueCount())
	}

	_ = msg
}
