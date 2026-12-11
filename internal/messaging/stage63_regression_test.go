package messaging

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
	"meshhub/internal/router"
)

// TestStage63_ScenarioA_RequestToOldRegistrationFails verifies that a request
// routed to an old registration fails when the instance has been re-registered.
func TestStage63_ScenarioA_RequestToOldRegistrationFails(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register publisher and subscriber A1
	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{"test"},
	})

	// Send heartbeats so instances become healthy
	reg.UpdateHeartbeat("publisher", "pub-1", time.Now())
	reg.UpdateHeartbeat("subscriber", "sub-1", time.Now())

	// Route the request to get target instance (A1)
	routeReq := &router.RouteRequest{Destination: "subscriber", Method: "test", Type: "request"}
	route, err := msg.router.RouteMessage(routeReq)
	if err != nil {
		t.Fatalf("Failed to route request: %v", err)
	}

	// Deregister A1 and register A2 with same ID
	reg.Deregister("subscriber", "sub-1", 0)
	msg.HandleInstanceDeregistered("subscriber", "sub-1", 0)

	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{"test"},
	})

	// Try to enqueue using the old route's generation - should fail with stale_generation
	req := &MessageEnvelope{
		MessageID: "msg-old-route", TraceID: "trace-old-route",
		Source: "publisher", Destination: "subscriber", Type: "request", Method: "test",
		Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
	}

	err = msg.EnqueueDirect(route.ServiceID, route.InstanceID, route.Generation, req)
	if err == nil {
		t.Error("Expected stale_generation error when enqueuing to old registration")
	}
}

// TestStage63_ScenarioB_PollBoundToOldGeneration verifies that a poll bound to an
// old generation cannot read messages from a new registration's queue.
func TestStage63_ScenarioB_PollBoundToOldGeneration(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance A1
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Ensure queue exists and capture generation for A1
	generationA1, err := msg.EnsureQueueAndGetGeneration("svc", "inst-1")
	if err != nil {
		t.Fatalf("Failed to ensure queue and get generation: %v", err)
	}

	// Deregister A1
	reg.Deregister("svc", "inst-1", 0)
	msg.HandleInstanceDeregistered("svc", "inst-1", 0)

	// Register A2 with same ID (new generation)
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Enqueue a message into A2's queue (generation 2)
	msgA2 := &MessageEnvelope{MessageID: "msg-a2"}
	err = msg.EnqueueDirect("svc", "inst-1", 2, msgA2)
	if err != nil {
		t.Fatalf("Failed to enqueue for A2: %v", err)
	}

	// Poll at old generation should not see A2's message
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	oldGenMsg, _ := msg.PollDirectWithGeneration(ctx, "svc", "inst-1", generationA1, 100*time.Millisecond)
	if oldGenMsg != nil && oldGenMsg.MessageID == "msg-a2" {
		t.Error("Old poll received message from new registration - generation isolation violated")
	}

	// Poll at new generation should see A2's message
	ctx2, cancel2 := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel2()
	newGenMsg, err := msg.PollDirectWithGeneration(ctx2, "svc", "inst-1", 2, 100*time.Millisecond)
	if err != nil || newGenMsg == nil || newGenMsg.MessageID != "msg-a2" {
		t.Errorf("New poll for A2 failed to receive message: err=%v, msg=%v", err, newGenMsg)
	}
}

// TestStage63_ScenarioC_PublishSkipsStaleSubscribers verifies that publish fan-out
// skips subscribers with stale generations.
func TestStage63_ScenarioC_PublishSkipsStaleSubscribers(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register publisher and subscriber A1
	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	// Subscribe A1 to topic
	err := msg.Subscribe("subscriber", "sub-1", "orders.created")
	if err != nil {
		t.Fatalf("Failed to subscribe: %v", err)
	}

	// Deregister A1 and register A2 with same ID
	reg.Deregister("subscriber", "sub-1", 0)
	msg.HandleInstanceDeregistered("subscriber", "sub-1", 0)

	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	// Publish event - should fail to deliver to stale subscriber (A1's subscription)
	event := &MessageEnvelope{
		MessageID: "evt-stale", TraceID: "trace-stale",
		Source: "publisher", Type: "event", Topic: "orders.created",
		Timestamp: time.Now().Unix(),
	}

	result, err := msg.PublishEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("Failed to publish: %v", err)
	}

	// The subscriber has a stale generation, so delivery should fail
	if result.Delivered > 0 {
		t.Error("Expected no deliveries to stale subscriber")
	}
}

// TestStage63_ScenarioD_DeregisterSpecificGeneration verifies that deregistration
// of a specific generation doesn't affect newer registrations.
func TestStage63_ScenarioD_DeregisterSpecificGeneration(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance A1
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Create queue for A1 (generation 1)
	_, err := msg.EnsureQueueAndGetGeneration("svc", "inst-1")
	if err != nil {
		t.Fatalf("Failed to ensure queue: %v", err)
	}

	// Deregister A1 with generation 1
	err = reg.Deregister("svc", "inst-1", 1)
	if err != nil {
		t.Fatalf("Failed to deregister A1: %v", err)
	}
	msg.HandleInstanceDeregistered("svc", "inst-1", 1)

	// Register A2 with same ID (generation 2)
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Create queue for A2 (generation 2)
	_, err = msg.EnsureQueueAndGetGeneration("svc", "inst-1")
	if err != nil {
		t.Fatalf("Failed to ensure queue for A2: %v", err)
	}

	// Try to deregister A1 again (stale generation) - should fail
	err = reg.Deregister("svc", "inst-1", 1)
	if err == nil {
		t.Error("Expected error when deregistering stale generation")
	}

	// Verify A2 is still registered
	info, ok := reg.GetService("svc", "inst-1")
	if !ok || info.Generation != 2 {
		t.Error("A2 should still be registered with generation 2")
	}
}

// TestStage63_ScenarioE_QueueCleanupTargetedGeneration verifies that queue cleanup
// removes only the targeted generation's queue.
func TestStage63_ScenarioE_QueueCleanupTargetedGeneration(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Create queues at different generations
	err := qm.EnqueueMessage("svc", "inst-1", 1, &MessageEnvelope{MessageID: "msg-gen1"})
	if err != nil {
		t.Fatalf("Failed to enqueue at gen 1: %v", err)
	}

	err = qm.EnqueueMessage("svc", "inst-1", 2, &MessageEnvelope{MessageID: "msg-gen2"})
	if err != nil {
		t.Fatalf("Failed to enqueue at gen 2: %v", err)
	}

	// Remove only generation 1's queue
	qm.RemoveQueue("svc", "inst-1", 1)

	// Verify generation 1's queue is removed
	if qm.QueueExistsForGeneration("svc", "inst-1", 1) {
		t.Error("Expected gen 1 queue to be removed")
	}

	// Verify generation 2's queue still exists
	if !qm.QueueExistsForGeneration("svc", "inst-1", 2) {
		t.Error("Expected gen 2 queue to still exist")
	}

	// Verify message at gen 2 is still accessible
	msg := qm.DequeueFromGeneration(context.Background(), "svc", "inst-1", 2, 100*time.Millisecond)
	if msg == nil || msg.MessageID != "msg-gen2" {
		t.Errorf("Expected msg-gen2 from gen 2 queue, got: %v", msg)
	}
}

// TestStage63_ScenarioF_ConcurrentLifecycleOperations verifies that concurrent
// lifecycle operations maintain generation isolation.
func TestStage63_ScenarioF_ConcurrentLifecycleOperations(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	var wg sync.WaitGroup
	errors := make(chan error, 10)

	// Multiple goroutines performing lifecycle operations
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			// Register
			reg.Register(registry.ServiceInfo{
				ServiceID: "svc", InstanceID: fmt.Sprintf("inst-%d", id), Address: "localhost:9000", Methods: []string{},
			})

			// Enqueue message
			gen := msg.GetGeneration("svc", fmt.Sprintf("inst-%d", id))
			if gen == 0 {
				errors <- fmt.Errorf("generation is 0 for inst-%d", id)
				return
			}

			err := msg.EnqueueDirect("svc", fmt.Sprintf("inst-%d", id), gen, &MessageEnvelope{
				MessageID: fmt.Sprintf("msg-%d", id),
			})
			if err != nil {
				errors <- fmt.Errorf("enqueue failed for inst-%d: %v", id, err)
				return
			}

			// Poll and verify message received
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			pollMsg, err := msg.PollDirectWithGeneration(ctx, "svc", fmt.Sprintf("inst-%d", id), gen, 500*time.Millisecond)
			if err != nil || pollMsg == nil || pollMsg.MessageID != fmt.Sprintf("msg-%d", id) {
				errors <- fmt.Errorf("poll failed for inst-%d: err=%v, msg=%v", id, err, pollMsg)
				return
			}

			// Deregister
			reg.Deregister("svc", fmt.Sprintf("inst-%d", id), 0)
			msg.HandleInstanceDeregistered("svc", fmt.Sprintf("inst-%d", id), 0)
		}(i)
	}

	wg.Wait()
	close(errors)

	for err := range errors {
		t.Errorf("Concurrent lifecycle operation failed: %v", err)
	}
}

// TestStage63_ScenarioG_ShutdownVsDeregistration verifies that shutdown is
// distinguished from deregistration.
func TestStage63_ScenarioG_ShutdownVsDeregistration(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Deregister instance
	reg.Deregister("svc", "inst-1", 0)
	msg.HandleInstanceDeregistered("svc", "inst-1", 0)

	// After deregistration, queue should be removed but messaging still operational
	if msg.queues.QueueCount() != 0 {
		t.Errorf("Expected 0 queues after deregistration, got %d", msg.queues.QueueCount())
	}

	// Register a new instance and verify messaging works
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc2", InstanceID: "inst-2", Address: "localhost:8082", Methods: []string{},
	})

	gen := msg.GetGeneration("svc2", "inst-2")
	err := msg.EnqueueDirect("svc2", "inst-2", gen, &MessageEnvelope{MessageID: "msg-after-dereg"})
	if err != nil {
		t.Fatalf("Failed to enqueue after deregistration of other instance: %v", err)
	}

	// Now shutdown messaging
	msg.Shutdown()

	// After shutdown, no more queues can be created
	err = msg.EnqueueDirect("svc2", "inst-2", gen, &MessageEnvelope{MessageID: "msg-after-shutdown"})
	if err == nil {
		t.Error("Expected error when enqueuing after shutdown")
	}
}

// TestStage63_ScenarioH_GenerationCounterConsistency verifies that the generation
// counter is consistent across Registry and Messaging operations.
func TestStage63_ScenarioH_GenerationCounterConsistency(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Verify generation is 1
	gen1 := msg.GetGeneration("svc", "inst-1")
	if gen1 != 1 {
		t.Errorf("Expected generation 1, got %d", gen1)
	}

	// Deregister and re-register
	reg.Deregister("svc", "inst-1", 0)
	msg.HandleInstanceDeregistered("svc", "inst-1", 0)

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Verify generation is now 2
	gen2 := msg.GetGeneration("svc", "inst-1")
	if gen2 != 2 {
		t.Errorf("Expected generation 2, got %d", gen2)
	}

	// Ensure queue for generation 2 works
	_, err := msg.EnsureQueueAndGetGeneration("svc", "inst-1")
	if err != nil {
		t.Fatalf("Failed to ensure queue for generation 2: %v", err)
	}
}

// TestStage63_ScenarioI_APIContractEnforcement verifies that all API layers enforce
// generation-based identity.
func TestStage63_ScenarioI_APIContractEnforcement(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// EnqueueDirect validates generation
	err := msg.EnqueueDirect("svc", "inst-1", 999, &MessageEnvelope{MessageID: "msg-wrong-gen"})
	if err == nil {
		t.Error("Expected stale_generation error for wrong generation")
	}

	// Subscribe validates instance is registered
	err = msg.Subscribe("unknown-svc", "unknown-inst", "topic")
	if err == nil {
		t.Error("Expected error when subscribing unregistered instance")
	}

	// PollDirect validates instance is registered
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err = msg.PollDirect(ctx, "unknown-svc", "unknown-inst", 100*time.Millisecond)
	if err == nil {
		t.Error("Expected error when polling unregistered instance")
	}
}

// TestStage63_ScenarioJ_SendRequestGenerationValidation verifies that SendRequest
// validates the generation before enqueueing.
func TestStage63_ScenarioJ_SendRequestGenerationValidation(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{"test"},
	})

	reg.UpdateHeartbeat("publisher", "pub-1", time.Now())
	reg.UpdateHeartbeat("subscriber", "sub-1", time.Now())

	// Send a request - should succeed
	req := &MessageEnvelope{
		MessageID: "msg-valid", TraceID: "trace-valid",
		Source: "publisher", Destination: "subscriber", Type: "request", Method: "test",
		Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	// This will block waiting for response, but validates generation before enqueueing
	go func() {
		msg.SendRequest(ctx, req)
	}()

	// Give time for request to be enqueued
	time.Sleep(50 * time.Millisecond)

	// Verify message was enqueued (by polling the subscriber's queue)
	gen := msg.GetGeneration("subscriber", "sub-1")
	pollMsg, err := msg.PollDirectWithGeneration(context.Background(), "subscriber", "sub-1", gen, 100*time.Millisecond)
	if err != nil || pollMsg == nil || pollMsg.MessageID != "msg-valid" {
		t.Errorf("Expected to receive request message, got: err=%v, msg=%v", err, pollMsg)
	}

	// Cancel the waiting SendRequest
	cancel()
}
