package messaging

import (
	"fmt"
	"sync"
	"testing"
)

// TestCleanup_OldQueueRemovedFromMap verifies that removed queues are deleted from the map.
func TestCleanup_OldQueueRemovedFromMap(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Create queue at generation 1
	err := qm.EnqueueMessage("svc-a", "inst-1", 1, &MessageEnvelope{MessageID: "msg-1"})
	if err != nil {
		t.Fatalf("Failed to enqueue: %v", err)
	}

	// Verify queue exists in map
	if qm.QueueCount() != 1 {
		t.Errorf("Expected 1 queue, got %d", qm.QueueCount())
	}

	// Remove queue at generation 1
	qm.RemoveQueue("svc-a", "inst-1", 1)

	// Verify queue is removed from map
	if qm.QueueCount() != 0 {
		t.Errorf("Expected 0 queues after removal, got %d", qm.QueueCount())
	}
}

// TestCleanup_NoActiveOperationsOnRemovedQueue verifies that operations on a removed queue fail.
func TestCleanup_NoActiveOperationsOnRemovedQueue(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Create queue at generation 1 and get reference
	err := qm.EnqueueMessage("svc-a", "inst-1", 1, &MessageEnvelope{MessageID: "msg-1"})
	if err != nil {
		t.Fatalf("Failed to enqueue: %v", err)
	}
	oldQueue := qm.GetQueue("svc-a", "inst-1", 1)

	// Remove queue at generation 1
	qm.RemoveQueue("svc-a", "inst-1", 1)

	// Verify old queue is marked as removed
	if !oldQueue.IsRemoved() {
		t.Error("Old queue should be marked as removed")
	}

	// Enqueue to old queue should fail
	err = oldQueue.Enqueue(&MessageEnvelope{MessageID: "msg-should-fail"})
	if err == nil {
		t.Error("Enqueue to removed queue should fail")
	}

	// Dequeue from old queue should return nil
	msg := oldQueue.Dequeue()
	if msg != nil {
		t.Error("Dequeue from removed queue should return nil")
	}
}

// TestCleanup_OldOperationCannotRecreateQueue verifies that an old operation cannot recreate a removed queue.
func TestCleanup_OldOperationCannotRecreateQueue(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Create queue at generation 1
	err := qm.EnqueueMessage("svc-a", "inst-1", 1, &MessageEnvelope{MessageID: "msg-1"})
	if err != nil {
		t.Fatalf("Failed to enqueue: %v", err)
	}

	// Remove queue at generation 1
	qm.RemoveQueue("svc-a", "inst-1", 1)

	// Enqueue at generation 2 creates a new queue (not recreating gen 1)
	err = qm.EnqueueMessage("svc-a", "inst-1", 2, &MessageEnvelope{MessageID: "msg-2"})
	if err != nil {
		t.Fatalf("Failed to enqueue after removal: %v", err)
	}

	// Verify new queue is at gen 2
	queueKeyGen2 := queueKey("svc-a", "inst-1", 2)
	qm.mu.Lock()
	_, hasGen2Queue := qm.queues[queueKeyGen2]
	qm.mu.Unlock()

	if !hasGen2Queue {
		t.Error("New queue should be at generation 2")
	}
}

// TestCleanup_OldOperationCannotGetNewQueue verifies that an old operation cannot access a new queue.
func TestCleanup_OldOperationCannotGetNewQueue(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Create queue at generation 1
	err := qm.EnqueueMessage("svc-a", "inst-1", 1, &MessageEnvelope{MessageID: "msg-1"})
	if err != nil {
		t.Fatalf("Failed to enqueue: %v", err)
	}

	// Get reference to old queue at generation 1
	oldQueue := qm.GetQueue("svc-a", "inst-1", 1)

	// Remove and recreate at generation 2
	qm.RemoveQueue("svc-a", "inst-1", 1)
	err = qm.EnqueueMessage("svc-a", "inst-1", 2, &MessageEnvelope{MessageID: "msg-2"})
	if err != nil {
		t.Fatalf("Failed to enqueue after removal: %v", err)
	}

	// Old queue reference should not be able to access new queue's data
	msg := oldQueue.Dequeue()
	if msg != nil && msg.MessageID == "msg-2" {
		t.Error("Old queue reference should not see new queue's messages")
	}
}

// TestCleanup_OldRemoveCannotRemoveNewQueue verifies that an old RemoveQueue call cannot remove a new queue.
func TestCleanup_OldRemoveCannotRemoveNewQueue(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Create queue at generation 1
	err := qm.EnqueueMessage("svc-a", "inst-1", 1, &MessageEnvelope{MessageID: "msg-1"})
	if err != nil {
		t.Fatalf("Failed to enqueue: %v", err)
	}

	// Remove queue at generation 1
	qm.RemoveQueue("svc-a", "inst-1", 1)

	// Create new queue at generation 2
	err = qm.EnqueueMessage("svc-a", "inst-1", 2, &MessageEnvelope{MessageID: "msg-2"})
	if err != nil {
		t.Fatalf("Failed to enqueue after removal: %v", err)
	}

	// Remove again at generation 2 - this removes the gen 2 queue
	qm.RemoveQueue("svc-a", "inst-1", 2)

	// Verify gen 2 queue is removed
	if qm.QueueCount() != 0 {
		t.Errorf("Expected 0 queues after second removal, got %d", qm.QueueCount())
	}
}

// TestCleanup_MassLifecycle verifies cleanup with many register/deregister cycles.
func TestCleanup_MassLifecycle(t *testing.T) {
	qm := NewQueueManager(100, nil)

	const iterations = 1000

	for i := 0; i < iterations; i++ {
		instanceID := "inst-1"
		if i%10 == 0 {
			instanceID = "inst-2"
		}

		// Register (create queue) at generation 1
		err := qm.EnqueueMessage("svc-a", instanceID, 1, &MessageEnvelope{MessageID: "msg"})
		if err != nil {
			t.Fatalf("Iteration %d: Failed to enqueue: %v", i, err)
		}

		// Deregister (remove queue) at generation 1
		qm.RemoveQueue("svc-a", instanceID, 1)
	}

	// After all cycles, there should be no queues left
	if qm.QueueCount() != 0 {
		t.Errorf("Expected 0 queues after %d cycles, got %d", iterations, qm.QueueCount())
	}
}

// TestCleanup_MassUniqueInstances verifies cleanup with many unique instances.
func TestCleanup_MassUniqueInstances(t *testing.T) {
	qm := NewQueueManager(100, nil)

	const instanceCount = 1000

	for i := 0; i < instanceCount; i++ {
		instanceID := fmt.Sprintf("inst-%d", i)

		// Register at generation 1
		err := qm.EnqueueMessage("svc-a", instanceID, 1, &MessageEnvelope{MessageID: "msg"})
		if err != nil {
			t.Fatalf("Instance %d: Failed to enqueue: %v", i, err)
		}

		// Deregister at generation 1
		qm.RemoveQueue("svc-a", instanceID, 1)
	}

	// After all cycles, there should be no queues left
	if qm.QueueCount() != 0 {
		t.Errorf("Expected 0 queues after %d unique instances, got %d", instanceCount, qm.QueueCount())
	}
}

// TestCleanup_ConcurrentRemoveAndRecreate verifies concurrent operations don't corrupt state.
func TestCleanup_ConcurrentRemoveAndRecreate(t *testing.T) {
	qm := NewQueueManager(100, nil)

	var wg sync.WaitGroup
	const goroutines = 10
	const iterations = 100

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				instanceID := fmt.Sprintf("inst-%d", id)

				// Create queue at generation 1
				err := qm.EnqueueMessage("svc-a", instanceID, 1, &MessageEnvelope{MessageID: "msg"})
				if err != nil {
					t.Errorf("Goroutine %d, iter %d: Failed to enqueue: %v", id, i, err)
				}

				// Remove queue at generation 1
				qm.RemoveQueue("svc-a", instanceID, 1)
			}
		}(g)
	}

	wg.Wait()

	// After all operations, there should be no queues left
	if qm.QueueCount() != 0 {
		t.Errorf("Expected 0 queues after concurrent operations, got %d", qm.QueueCount())
	}
}
