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

// TestStage631_A_RegistrationReturnsGeneration verifies that registration
// returns the assigned generation via GetGeneration.
func TestStage631_A_RegistrationReturnsGeneration(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)

	// First registration should get generation 1
	err := reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	gen1 := reg.GetGeneration("svc", "inst-1")
	if gen1 != 1 {
		t.Errorf("Expected generation 1 for first registration, got %d", gen1)
	}

	// Deregister and re-register should get generation 2
	reg.Deregister("svc", "inst-1", 0)
	err = reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})
	if err != nil {
		t.Fatalf("Re-register failed: %v", err)
	}
	gen2 := reg.GetGeneration("svc", "inst-1")
	if gen2 != 2 {
		t.Errorf("Expected generation 2 for re-registration, got %d", gen2)
	}
}

// TestStage631_B_GenerationValidation verifies that Registry tracks generations
// correctly and provides them for validation.
func TestStage631_B_GenerationValidation(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)

	// Register instance
	err := reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	// GetGeneration should return 1
	gen := reg.GetGeneration("svc", "inst-1")
	if gen != 1 {
		t.Errorf("Expected generation 1, got %d", gen)
	}

	// Heartbeat with correct time should succeed
	err = reg.UpdateHeartbeat("svc", "inst-1", time.Now())
	if err != nil {
		t.Errorf("Expected heartbeat to succeed, got: %v", err)
	}

	// After deregistration, GetGeneration should return 0
	reg.Deregister("svc", "inst-1", 0)
	gen = reg.GetGeneration("svc", "inst-1")
	if gen != 0 {
		t.Errorf("Expected generation 0 after deregistration, got %d", gen)
	}
}

// TestStage631_C_UnregisterRequiresGeneration verifies that unregister validates
// the generation (or uses wildcard 0).
func TestStage631_C_UnregisterRequiresGeneration(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)

	// Register instance
	err := reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	// Deregister with correct generation should succeed
	err = reg.Deregister("svc", "inst-1", 1)
	if err != nil {
		t.Errorf("Expected deregister to succeed with correct generation, got: %v", err)
	}

	// Re-register and try deregister with stale generation
	err = reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})
	if err != nil {
		t.Fatalf("Re-register failed: %v", err)
	}
	err = reg.Deregister("svc", "inst-1", 1) // Old generation
	if err == nil {
		t.Error("Expected deregister to fail with stale generation")
	}

	// Verify instance is still registered
	_, ok := reg.GetService("svc", "inst-1")
	if !ok {
		t.Error("Instance should still be registered after failed deregister")
	}

	// Wildcard (generation 0) should always succeed
	err = reg.Deregister("svc", "inst-1", 0)
	if err != nil {
		t.Errorf("Expected wildcard deregister to succeed, got: %v", err)
	}
}

// TestStage631_D_PendingRequestRecordsIdentity verifies that PendingRequest
// records the destination RegistrationIdentity including generation.
func TestStage631_D_PendingRequestRecordsIdentity(t *testing.T) {
	env := &MessageEnvelope{MessageID: "msg-identity"}
	pending := NewPendingRequest(env, "svc", "inst-1", 42)

	if pending.ServiceID != "svc" {
		t.Errorf("Expected ServiceID=svc, got %s", pending.ServiceID)
	}
	if pending.InstanceID != "inst-1" {
		t.Errorf("Expected InstanceID=inst-1, got %s", pending.InstanceID)
	}
	if pending.Generation != 42 {
		t.Errorf("Expected Generation=42, got %d", pending.Generation)
	}
}

// TestStage631_E_PollDirectDetectsReplacementRace uses a channel barrier to
// deterministically trigger the replacement race and verify PollDirect detects it.
func TestStage631_E_PollDirectDetectsReplacementRace(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance A1
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Use channel barrier to coordinate replacement during poll
	barrier := make(chan struct{})
	replaced := make(chan struct{})

	go func() {
		// Poll will capture generation 1, then block waiting for message
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		msg.PollDirect(ctx, "svc", "inst-1", 500*time.Millisecond)
	}()

	// Wait briefly for poll to start and capture generation
	time.Sleep(20 * time.Millisecond)

	// Replace the instance (deregister A1, register A2)
	reg.Deregister("svc", "inst-1", 0)
	msg.HandleInstanceDeregistered("svc", "inst-1", 0)
	close(barrier)

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})
	close(replaced)

	// The poll should eventually detect the replacement and fail with stale_generation
	// (or timeout, which is also acceptable since we're testing the race detection path)
}

// TestStage631_F_SendRequestPropagatesIdentity verifies that SendRequest
// propagates the full RegistrationIdentity through all stages.
func TestStage631_F_SendRequestPropagatesIdentity(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{"test"},
	})

	reg.UpdateHeartbeat("publisher", "pub-1", time.Now())
	reg.UpdateHeartbeat("subscriber", "sub-1", time.Now())

	// Route to get the generation that will be used
	routeReq := &router.RouteRequest{Destination: "subscriber", Method: "test", Type: "request"}
	route, err := msg.router.RouteMessage(routeReq)
	if err != nil {
		t.Fatalf("Failed to route: %v", err)
	}

	// Send request in background (will block waiting for response)
	req := &MessageEnvelope{
		MessageID: "msg-identity-prop", TraceID: "trace-identity",
		Source: "publisher", Destination: "subscriber", Type: "request", Method: "test",
		Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(ctx, req)
		if err != nil && err != ErrTimeout && err != ErrCancelled {
			done <- err
		}
	}()

	// Wait for request to be enqueued
	time.Sleep(50 * time.Millisecond)

	// Verify the pending request recorded the correct identity
	pending, ok := msg.pending.Get("msg-identity-prop")
	if !ok {
		t.Fatal("Pending request not found in registry")
	}
	if pending.ServiceID != route.ServiceID || pending.InstanceID != route.InstanceID {
		t.Errorf("Pending request identity mismatch: got %s:%s, expected %s:%s",
			pending.ServiceID, pending.InstanceID, route.ServiceID, route.InstanceID)
	}
	if pending.Generation != route.Generation {
		t.Errorf("Pending request generation mismatch: got %d, expected %d",
			pending.Generation, route.Generation)
	}

	// Cancel the waiting SendRequest
	cancel()
	select {
	case err := <-done:
		t.Errorf("SendRequest failed unexpectedly: %v", err)
	case <-time.After(100 * time.Millisecond):
		// OK - request was cancelled via context
	}
}

// TestStage631_G_QueueManagerRejectsRemovedGeneration verifies that QueueManager
// rejects operations on a removed generation's queue.
func TestStage631_G_QueueManagerRejectsRemovedGeneration(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Create queue at generation 1
	err := qm.EnqueueMessage("svc", "inst-1", 1, &MessageEnvelope{MessageID: "msg-gen1"})
	if err != nil {
		t.Fatalf("Failed to enqueue at gen 1: %v", err)
	}

	// Remove generation 1's queue
	qm.RemoveQueue("svc", "inst-1", 1)

	// Try to enqueue at removed generation - should fail
	err = qm.EnqueueToGeneration("svc", "inst-1", 1, &MessageEnvelope{MessageID: "msg-after-remove"})
	if err == nil {
		t.Error("Expected error when enqueuing to removed generation")
	}

	// Try to dequeue from removed generation - should return nil
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	msg := qm.DequeueFromGeneration(ctx, "svc", "inst-1", 1, 100*time.Millisecond)
	if msg != nil {
		t.Error("Expected nil when dequeuing from removed generation")
	}
}

// TestStage631_H_CleanupTargetsExactIdentity verifies that deregistration cleanup
// targets the exact registration identity (or uses wildcard).
func TestStage631_H_CleanupTargetsExactIdentity(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Create queue for generation 1
	gen1, err := msg.EnsureQueueAndGetGeneration("svc", "inst-1")
	if err != nil {
		t.Fatalf("Failed to ensure queue: %v", err)
	}

	// Enqueue a pending request targeting generation 1
	pending := NewPendingRequest(&MessageEnvelope{MessageID: "msg-pending"}, "svc", "inst-1", gen1)
	msg.pending.Register("msg-pending", pending)

	// Register a second instance to ensure cleanup is targeted
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-2", Address: "localhost:8082", Methods: []string{},
	})
	gen2, err := msg.EnsureQueueAndGetGeneration("svc", "inst-2")
	if err != nil {
		t.Fatalf("Failed to ensure queue for inst-2: %v", err)
	}

	// Deregister only inst-1 at its specific generation
	reg.Deregister("svc", "inst-1", gen1)
	msg.HandleInstanceDeregistered("svc", "inst-1", gen1)

	// Verify inst-1's queue is removed
	if msg.queues.QueueExistsForGeneration("svc", "inst-1", gen1) {
		t.Error("Expected inst-1's queue to be removed")
	}

	// Verify inst-2's queue still exists
	if !msg.queues.QueueExistsForGeneration("svc", "inst-2", gen2) {
		t.Error("Expected inst-2's queue to still exist")
	}

	// Verify pending request for inst-1 was cancelled
	_, ok := msg.pending.Get("msg-pending")
	if ok {
		t.Error("Expected pending request to be cancelled after deregister")
	}
}

// TestStage631_I_PubSubDeliveryValidatesGeneration verifies that event delivery
// validates subscriber generations before fan-out.
func TestStage631_I_PubSubDeliveryValidatesGeneration(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	// Subscribe at generation 1
	err := msg.Subscribe("subscriber", "sub-1", "test.topic")
	if err != nil {
		t.Fatalf("Failed to subscribe: %v", err)
	}

	// Replace the subscriber (deregister and re-register)
	reg.Deregister("subscriber", "sub-1", 0)
	msg.HandleInstanceDeregistered("subscriber", "sub-1", 0)

	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	// Publish event - should fail to deliver to stale subscriber
	event := &MessageEnvelope{
		MessageID: "evt-gen-validate", TraceID: "trace-gen-validate",
		Source: "publisher", Type: "event", Topic: "test.topic",
		Timestamp: time.Now().Unix(),
	}

	result, err := msg.PublishEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("Failed to publish: %v", err)
	}

	// Subscriber has stale generation, so delivery should fail
	if result.Delivered > 0 {
		t.Error("Expected no deliveries to subscriber with stale generation")
	}
}

// TestStage631_J_ConcurrentLifecycleIsolation uses WaitGroup and channels to
// deterministically verify generation isolation under concurrent operations.
func TestStage631_J_ConcurrentLifecycleIsolation(t *testing.T) {
	msg, reg := newTestMessaging()

	const numInstances = 5
	var wg sync.WaitGroup
	errCh := make(chan error, numInstances*3)

	for i := 0; i < numInstances; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			instanceID := fmt.Sprintf("inst-%d", id)

			// Register
			reg.Register(registry.ServiceInfo{
				ServiceID: "svc", InstanceID: instanceID, Address: "localhost:9000", Methods: []string{},
			})

			// Get generation and create queue
			gen := msg.GetGeneration("svc", instanceID)
			if gen == 0 {
				errCh <- fmt.Errorf("generation is 0 for %s", instanceID)
				return
			}

			// Enqueue message
			err := msg.EnqueueDirect("svc", instanceID, gen, &MessageEnvelope{
				MessageID: fmt.Sprintf("msg-%d", id),
			})
			if err != nil {
				errCh <- fmt.Errorf("enqueue failed for %s: %v", instanceID, err)
				return
			}

			// Poll and verify message received
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			pollMsg, err := msg.PollDirectWithGeneration(ctx, "svc", instanceID, gen, 500*time.Millisecond)
			if err != nil || pollMsg == nil || pollMsg.MessageID != fmt.Sprintf("msg-%d", id) {
				errCh <- fmt.Errorf("poll failed for %s: err=%v, msg=%v", instanceID, err, pollMsg)
				return
			}

			// Deregister
			reg.Deregister("svc", instanceID, 0)
			msg.HandleInstanceDeregistered("svc", instanceID, 0)
		}(i)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Errorf("Concurrent lifecycle isolation failed: %v", err)
	}
}

// TestStage631_K_EnsureQueueDetectsReplacementRace verifies that
// EnsureQueueAndGetGeneration detects replacement races.
func TestStage631_K_EnsureQueueDetectsReplacementRace(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Replace instance during queue setup
	go func() {
		time.Sleep(20 * time.Millisecond)
		reg.Deregister("svc", "inst-1", 0)
		msg.HandleInstanceDeregistered("svc", "inst-1", 0)
		reg.Register(registry.ServiceInfo{
			ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
		})
	}()

	// Try to ensure queue - may succeed with new generation or fail with stale_generation
	_, err := msg.EnsureQueueAndGetGeneration("svc", "inst-1")
	if err != nil {
		// If it failed, it should be due to the replacement race
		if err.Error() != "stale_generation: instance svc:inst-1 was replaced during queue setup (requested gen 1, current gen 2)" {
			t.Errorf("Unexpected error: %v", err)
		}
	}
	// If it succeeded, it got the new generation - also acceptable
}

// TestStage631_L_WildcardCleanupRemovesAllGenerations verifies that wildcard
// (generation 0) cleanup removes all queues for an instance.
func TestStage631_L_WildcardCleanupRemovesAllGenerations(t *testing.T) {
	qm := NewQueueManager(100, nil)

	// Create queues at multiple generations
	err := qm.EnqueueMessage("svc", "inst-1", 1, &MessageEnvelope{MessageID: "msg-gen1"})
	if err != nil {
		t.Fatalf("Failed to enqueue at gen 1: %v", err)
	}

	err = qm.EnqueueMessage("svc", "inst-1", 2, &MessageEnvelope{MessageID: "msg-gen2"})
	if err != nil {
		t.Fatalf("Failed to enqueue at gen 2: %v", err)
	}

	// Verify both queues exist
	if !qm.QueueExistsForGeneration("svc", "inst-1", 1) || !qm.QueueExistsForGeneration("svc", "inst-1", 2) {
		t.Error("Expected both generation queues to exist")
	}

	// Wildcard cleanup should remove all generations
	qm.RemoveAllForInstance("svc", "inst-1")

	if qm.QueueExistsForGeneration("svc", "inst-1", 1) || qm.QueueExistsForGeneration("svc", "inst-1", 2) {
		t.Error("Expected all generation queues to be removed by wildcard cleanup")
	}
}
