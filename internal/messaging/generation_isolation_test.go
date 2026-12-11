package messaging

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
)

// TestPublishEvent_OldGenerationCannotReachNewQueue verifies that a publish operation
// that resolved subscribers at generation 1 cannot deliver to generation 2's queue.
func TestPublishEvent_OldGenerationCannotReachNewQueue(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register publisher and subscriber
	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	// Subscriber subscribes at generation 1
	msg.Subscribe("subscriber", "sub-1", "orders.created")

	// Get the generation that was captured at subscription time
	subscribers := msg.GetSubscribers("orders.created")
	if len(subscribers) != 1 {
		t.Fatalf("Expected 1 subscriber, got %d", len(subscribers))
	}
	oldGeneration := subscribers[0].Generation

	// Deregister subscriber (increments generation to 2)
	reg.Deregister("subscriber", "sub-1", 0)
	msg.HandleInstanceDeregistered("subscriber", "sub-1", 0)

	// Re-register subscriber with same ID (gets generation 2)
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	// Old publish operation should fail to deliver because it captured gen 1
	// Simulate this by trying to enqueue directly to old generation
	err := msg.queues.EnqueueToGeneration("subscriber", "sub-1", oldGeneration, &MessageEnvelope{
		MessageID: "evt-old-gen", TraceID: "trace-old-gen", Source: "publisher",
		Type: "event", Topic: "orders.created", Timestamp: time.Now().Unix(),
	})
	if err == nil {
		t.Error("Expected enqueue to old generation to fail")
	}

	// New publish should work with new generation
	newEvent := &MessageEnvelope{
		MessageID: "evt-new-gen", TraceID: "trace-new-gen", Source: "publisher",
		Type: "event", Topic: "orders.created", Timestamp: time.Now().Unix(),
	}

	// Re-subscribe at new generation
	msg.Subscribe("subscriber", "sub-1", "orders.created")

	result, err := msg.PublishEvent(context.Background(), newEvent)
	if err != nil {
		t.Fatalf("PublishEvent failed: %v", err)
	}
	if result.Delivered != 1 {
		t.Errorf("Expected 1 delivered to new generation, got %d", result.Delivered)
	}
}

// TestPublishEvent_NewGenerationReceivesNewPublications verifies that after re-registration,
// new publications are delivered to the new instance.
func TestPublishEvent_NewGenerationReceivesNewPublications(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	// Subscribe at gen 1
	msg.Subscribe("subscriber", "sub-1", "orders.created")

	// Deregister and re-register (gen becomes 2)
	reg.Deregister("subscriber", "sub-1", 0)
	msg.HandleInstanceDeregistered("subscriber", "sub-1", 0)

	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	// Re-subscribe at gen 2
	msg.Subscribe("subscriber", "sub-1", "orders.created")

	// New publish should be delivered to gen 2
	event := &MessageEnvelope{
		MessageID: "evt-after-reregister", TraceID: "trace-after-reregister", Source: "publisher",
		Type: "event", Topic: "orders.created", Timestamp: time.Now().Unix(),
	}

	result, err := msg.PublishEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("PublishEvent failed: %v", err)
	}
	if result.Delivered != 1 {
		t.Errorf("Expected 1 delivered after re-registration, got %d", result.Delivered)
	}

	// Verify message is in the new generation's queue
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	pollMsg, err := msg.PollDirect(ctx, "subscriber", "sub-1", 500*time.Millisecond)
	if err != nil {
		t.Errorf("PollDirect failed: %v", err)
	}
	if pollMsg == nil || pollMsg.MessageID != "evt-after-reregister" {
		t.Errorf("Expected to poll evt-after-reregister, got: %v", pollMsg)
	}
}

// TestPoll_OldGenerationCannotReadNewQueue verifies that polling at an old generation
// cannot read messages from a new generation's queue.
func TestPoll_OldGenerationCannotReadNewQueue(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Enqueue message at gen 1
	err := msg.EnqueueDirect("svc-a", "inst-1", 1, &MessageEnvelope{
		MessageID: "msg-gen1", TraceID: "trace-gen1", Source: "publisher",
		Type: "request", Method: "test", Timestamp: time.Now().Unix(),
	})
	if err != nil {
		t.Fatalf("Failed to enqueue at gen 1: %v", err)
	}

	// Get gen 1 queue reference
	gen1Queue := msg.queues.GetQueue("svc-a", "inst-1", 1)

	// Deregister and re-register (gen becomes 2)
	reg.Deregister("svc-a", "inst-1", 0)
	msg.HandleInstanceDeregistered("svc-a", "inst-1", 0)

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Enqueue message at gen 2
	err = msg.EnqueueDirect("svc-a", "inst-1", 2, &MessageEnvelope{
		MessageID: "msg-gen2", TraceID: "trace-gen2", Source: "publisher",
		Type: "request", Method: "test", Timestamp: time.Now().Unix(),
	})
	if err != nil {
		t.Fatalf("Failed to enqueue at gen 2: %v", err)
	}

	// Poll at old generation should not see gen 2's message
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	oldGenMsg, err := msg.PollDirectWithGeneration(ctx, "svc-a", "inst-1", 1, 100*time.Millisecond)
	if oldGenMsg != nil {
		t.Errorf("Expected no message at old generation, got: %v", oldGenMsg)
	}

	// Poll at new generation should see gen 2's message
	ctx2, cancel2 := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel2()
	newGenMsg, err := msg.PollDirectWithGeneration(ctx2, "svc-a", "inst-1", 2, 100*time.Millisecond)
	if newGenMsg == nil || newGenMsg.MessageID != "msg-gen2" {
		t.Errorf("Expected msg-gen2 at new generation, got: %v", newGenMsg)
	}

	// Verify old queue is removed
	if !gen1Queue.IsRemoved() {
		t.Error("Old generation queue should be marked as removed")
	}
}

// TestDequeue_OldGenerationCannotReadNewQueue verifies that direct dequeue at an old
// generation cannot read messages from a new generation's queue.
func TestDequeue_OldGenerationCannotReadNewQueue(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Enqueue at gen 1
	err := qm.EnqueueMessage("svc-a", "inst-1", 1, &MessageEnvelope{MessageID: "msg-gen1"})
	if err != nil {
		t.Fatalf("Failed to enqueue at gen 1: %v", err)
	}

	// Deregister (gen becomes 2)
	qm.RemoveQueue("svc-a", "inst-1", 1)

	// Enqueue at gen 2
	err = qm.EnqueueMessage("svc-a", "inst-1", 2, &MessageEnvelope{MessageID: "msg-gen2"})
	if err != nil {
		t.Fatalf("Failed to enqueue at gen 2: %v", err)
	}

	// Dequeue at old generation should return nil (queue doesn't exist)
	oldGenMsg := qm.DequeueFromGeneration(context.Background(), "svc-a", "inst-1", 1, 100*time.Millisecond)
	if oldGenMsg != nil {
		t.Errorf("Expected no message at old generation, got: %v", oldGenMsg)
	}

	// Dequeue at new generation should return gen 2's message
	newGenMsg := qm.DequeueFromGeneration(context.Background(), "svc-a", "inst-1", 2, 100*time.Millisecond)
	if newGenMsg == nil || newGenMsg.MessageID != "msg-gen2" {
		t.Errorf("Expected msg-gen2 at new generation, got: %v", newGenMsg)
	}
}

// TestRemoveQueue_OldGenerationCannotRemoveNewQueue verifies that removing an old
// generation's queue doesn't affect a new generation's queue.
func TestRemoveQueue_OldGenerationCannotRemoveNewQueue(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Create gen 1 queue
	err := qm.EnqueueMessage("svc-a", "inst-1", 1, &MessageEnvelope{MessageID: "msg-gen1"})
	if err != nil {
		t.Fatalf("Failed to enqueue at gen 1: %v", err)
	}

	// Remove gen 1 (increments to gen 2)
	qm.RemoveQueue("svc-a", "inst-1", 1)

	// Create gen 2 queue
	err = qm.EnqueueMessage("svc-a", "inst-1", 2, &MessageEnvelope{MessageID: "msg-gen2"})
	if err != nil {
		t.Fatalf("Failed to enqueue at gen 2: %v", err)
	}

	// Verify gen 2 queue exists and has message
	if !qm.QueueExistsForGeneration("svc-a", "inst-1", 2) {
		t.Error("Expected gen 2 queue to exist")
	}

	msg := qm.DequeueFromGeneration(context.Background(), "svc-a", "inst-1", 2, 100*time.Millisecond)
	if msg == nil || msg.MessageID != "msg-gen2" {
		t.Errorf("Expected msg-gen2 from gen 2 queue, got: %v", msg)
	}

	// Verify gen 1 queue doesn't exist
	if qm.QueueExistsForGeneration("svc-a", "inst-1", 1) {
		t.Error("Expected gen 1 queue to not exist")
	}
}

// TestQueueManager_NoQueueCreationAfterShutdown verifies that no queues can be created
// after Shutdown is called.
func TestQueueManager_NoQueueCreationAfterShutdown(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Create a queue before shutdown
	err := qm.EnqueueMessage("svc-a", "inst-1", 1, &MessageEnvelope{MessageID: "msg-before"})
	if err != nil {
		t.Fatalf("Failed to enqueue before shutdown: %v", err)
	}

	// Shutdown
	qm.RemoveAll()

	// Try to create new queue after shutdown - should fail
	err = qm.EnqueueMessage("svc-b", "inst-2", 1, &MessageEnvelope{MessageID: "msg-after"})
	if err == nil {
		t.Error("Expected enqueue to fail after shutdown")
	}

	// Verify no new queue was created
	if qm.QueueCount() != 0 {
		t.Errorf("Expected 0 queues after shutdown, got %d", qm.QueueCount())
	}
}

// TestQueueManager_ConcurrentShutdownAndGetOrCreate verifies that concurrent shutdown
// and queue creation operations don't race.
func TestQueueManager_ConcurrentShutdownAndGetOrCreate(t *testing.T) {
	qm := NewQueueManager(100, nil)

	var wg sync.WaitGroup
	const goroutines = 10

	// Start multiple goroutines trying to create queues
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			instanceID := fmt.Sprintf("inst-%d", id)
			qm.EnqueueMessage("svc-a", instanceID, 1, &MessageEnvelope{MessageID: "msg"})
		}(i)
	}

	// Shutdown while queues are being created
	time.Sleep(10 * time.Millisecond)
	qm.RemoveAll()

	// Wait for all goroutines to finish
	wg.Wait()

	// After shutdown, no new queues should be creatable
	err := qm.EnqueueMessage("svc-c", "inst-99", 1, &MessageEnvelope{MessageID: "msg-final"})
	if err == nil {
		t.Error("Expected enqueue to fail after concurrent shutdown")
	}
}
