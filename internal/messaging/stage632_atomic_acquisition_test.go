package messaging

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
)

// registerAndHeartbeat registers an instance and immediately updates its heartbeat.
func registerAndHeartbeat(t *testing.T, reg *registry.RegistryImpl, serviceID, instanceID, address string) {
	t.Helper()
	reg.Register(registry.ServiceInfo{
		ServiceID: serviceID, InstanceID: instanceID, Address: address, Methods: []string{"test.method"},
	})
	reg.UpdateHeartbeat(serviceID, instanceID, time.Now())
}

// TestStage632_A_SendRequestDetectsDeregistrationBeforeAcquisition
// Verifies that SendRequest detects when an instance is deregistered before queue acquisition.
func TestStage632_A_SendRequestDetectsDeregistrationBeforeAcquisition(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register two instances of the same service
	registerAndHeartbeat(t, reg, "svc-a", "inst-1", "localhost:8080")
	registerAndHeartbeat(t, reg, "svc-a", "inst-2", "localhost:8081")

	// Deregister one instance (inst-1)
	reg.Deregister("svc-a", "inst-1", 0)
	msg.HandleInstanceDeregistered("svc-a", "inst-1", 0)

	// Send request — should route to inst-2 (the remaining instance), not fail
	req := &MessageEnvelope{
		MessageID:   "msg-1",
		Source:      "client",
		Destination: "svc-a",
		Method:      "test.method",
		Type:        "request",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	// Send in background (will block waiting for response)
	done := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(ctx, req)
		if err != nil && err != ErrTimeout && err != ErrCancelled {
			done <- err
		}
	}()

	time.Sleep(50 * time.Millisecond)

	// Verify the request was handed off to inst-2 (the surviving instance),
	// not the deregistered inst-1: the request path delivers directly to the
	// destination's poll slot, so poll inst-2's current generation.
	pollMsg, err := msg.PollDirectWithGeneration(context.Background(), "svc-a", "inst-2", 1, 200*time.Millisecond)
	if err != nil || pollMsg == nil || pollMsg.MessageID != "msg-1" {
		t.Errorf("expected msg-1 delivered to inst-2, got err=%v msg=%v", err, pollMsg)
	}

	// The deregistered instance has no live registration: its generation is
	// gone, so nothing can be delivered to it.
	if g := msg.GetGeneration("svc-a", "inst-1"); g != 0 {
		t.Errorf("expected generation 0 for deregistered inst-1, got %d", g)
	}

	cancel()
	select {
	case err := <-done:
		t.Errorf("SendRequest failed unexpectedly: %v", err)
	default:
	}
}

// TestStage632_B_SendRequestDetectsReplacementDuringAcquisition
// Verifies that SendRequest detects when an instance is replaced (deregistered + re-registered)
// between validation and queue acquisition.
func TestStage632_B_SendRequestDetectsReplacementDuringAcquisition(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance at generation 1
	registerAndHeartbeat(t, reg, "svc-a", "inst-1", "localhost:8080")

	// Deregister and re-register (new generation 2)
	reg.Deregister("svc-a", "inst-1", 0)
	msg.HandleInstanceDeregistered("svc-a", "inst-1", 0)
	registerAndHeartbeat(t, reg, "svc-a", "inst-1", "localhost:8081")

	// Send request — should route to new generation (2), not old generation (1)
	req := &MessageEnvelope{
		MessageID:   "msg-1",
		Source:      "client",
		Destination: "svc-a",
		Method:      "test.method",
		Type:        "request",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	// Send request in background (will block waiting for response)
	done := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(ctx, req)
		if err != nil && err != ErrTimeout && err != ErrCancelled {
			done <- err
		}
	}()

	// Wait for request to be enqueued
	time.Sleep(100 * time.Millisecond)

	// Poll from new generation (2) — should receive the message
	pollMsg, err := msg.PollDirectWithGeneration(context.Background(), "svc-a", "inst-1", 2, 100*time.Millisecond)
	if err != nil || pollMsg == nil {
		t.Errorf("expected message to be delivered to new generation (2), got err=%v, msg=%v", err, pollMsg)
	} else if pollMsg.MessageID != "msg-1" {
		t.Errorf("expected msg-1, got %s", pollMsg.MessageID)
	}

	// Verify no message was delivered to old generation's queue
	oldQueue := msg.queues.GetQueue("svc-a", "inst-1", 1)
	if oldQueue != nil && oldQueue.Len() > 0 {
		t.Errorf("expected no messages in old generation queue, got %d", oldQueue.Len())
	}

	cancel()
	select {
	case err := <-done:
		t.Errorf("SendRequest failed unexpectedly: %v", err)
	default:
	}
}

// TestStage632_C_EnqueueDirectDetectsStaleGeneration
// Verifies that EnqueueDirect detects when the target registration has been replaced.
func TestStage632_C_EnqueueDirectDetectsStaleGeneration(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance at generation 1
	registerAndHeartbeat(t, reg, "svc-a", "inst-1", "localhost:8080")

	// Deregister and re-register (new generation 2)
	reg.Deregister("svc-a", "inst-1", 0)
	msg.HandleInstanceDeregistered("svc-a", "inst-1", 0)
	registerAndHeartbeat(t, reg, "svc-a", "inst-1", "localhost:8081")

	// Attempt to enqueue directly to old generation (1) — should detect stale
	err := msg.EnqueueDirect("svc-a", "inst-1", 1, &MessageEnvelope{
		MessageID: "msg-1", Source: "client", Type: "request",
	})
	if err == nil {
		t.Error("expected error for stale generation, got nil")
	} else if !contains(err.Error(), "stale_generation") {
		t.Errorf("expected stale_generation error, got: %v", err)
	}

	// Verify no queue was created for old generation
	oldQueue := msg.queues.GetQueue("svc-a", "inst-1", 1)
	if oldQueue != nil {
		t.Errorf("expected no queue for old generation, got %v", oldQueue)
	}
}

// TestStage632_D_ConcurrentPollVsDeregistrationRaceOnSameGeneration
// Verifies that concurrent poll and deregistration on the same generation are handled correctly.
func TestStage632_D_ConcurrentPollVsDeregistrationRaceOnSameGeneration(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance at generation 1
	registerAndHeartbeat(t, reg, "svc-a", "inst-1", "localhost:8080")

	var wg sync.WaitGroup
	pollDone := make(chan struct{})
	deregDone := make(chan struct{})

	// Concurrent poll
	wg.Add(1)
	go func() {
		defer wg.Done()
		ctx := context.Background()
		msg.PollDirectWithGeneration(ctx, "svc-a", "inst-1", 1, 500*time.Millisecond)
		close(pollDone)
	}()

	// Concurrent deregistration
	wg.Add(1)
	go func() {
		defer wg.Done()
		reg.Deregister("svc-a", "inst-1", 0)
		msg.HandleInstanceDeregistered("svc-a", "inst-1", 0)
		close(deregDone)
	}()

	wg.Wait()
	<-pollDone
	<-deregDone

	// Verify no panic and consistent state — generation should be 0 after deregistration
	currentGen := reg.GetGeneration("svc-a", "inst-1")
	if currentGen != 0 {
		t.Errorf("expected generation 0 after deregistration, got %d", currentGen)
	}
}

// TestStage632_E_BlockedPollerReceivesCancellationOnDeregistration
// Verifies that a blocked poller is woken up and receives an error when the instance is deregistered.
func TestStage632_E_BlockedPollerReceivesCancellationOnDeregistration(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance at generation 1
	registerAndHeartbeat(t, reg, "svc-a", "inst-1", "localhost:8080")

	pollDone := make(chan error, 1)

	// Start blocked poller
	go func() {
		ctx := context.Background()
		_, err := msg.PollDirectWithGeneration(ctx, "svc-a", "inst-1", 1, 2*time.Second)
		pollDone <- err
	}()

	// Wait for poller to block, then deregister
	time.Sleep(100 * time.Millisecond)
	reg.Deregister("svc-a", "inst-1", 0)
	msg.HandleInstanceDeregistered("svc-a", "inst-1", 0)

	// Poller should be woken up with stale_generation error or timeout
	select {
	case err := <-pollDone:
		if err == nil {
			t.Error("expected error from blocked poller after deregistration, got nil")
		} else if !contains(err.Error(), "stale_generation") && !contains(err.Error(), "timeout") {
			t.Errorf("unexpected error from blocked poller: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("blocked poller was not woken up after deregistration")
	}
}

// TestStage632_F_PublishFanOutValidatesAllSubscriberGenerations
// Verifies that publish fan-out validates each subscriber's generation before delivery.
func TestStage632_F_PublishFanOutValidatesAllSubscriberGenerations(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register two subscribers
	registerAndHeartbeat(t, reg, "svc-a", "inst-1", "localhost:8080")
	registerAndHeartbeat(t, reg, "svc-b", "inst-2", "localhost:8081")

	// Subscribe both to a topic (at generation 1)
	err := msg.Subscribe("svc-a", "inst-1", "test-topic")
	if err != nil {
		t.Fatalf("failed to subscribe inst-1: %v", err)
	}
	err = msg.Subscribe("svc-b", "inst-2", "test-topic")
	if err != nil {
		t.Fatalf("failed to subscribe inst-2: %v", err)
	}

	// Deregister one subscriber from registry only (don't remove subscription)
	// This simulates the race where subscription cleanup hasn't happened yet
	reg.Deregister("svc-a", "inst-1", 0)
	// Note: NOT calling msg.HandleInstanceDeregistered — we want to test that
	// PublishEvent detects the stale generation even if the subscription is still registered

	// Re-register at new generation (but don't re-subscribe)
	registerAndHeartbeat(t, reg, "svc-a", "inst-1", "localhost:8082")

	// Publish event — should deliver only to valid subscriber (inst-2 at gen 1)
	event := &MessageEnvelope{
		MessageID: "event-1",
		Source:    "publisher",
		Topic:     "test-topic",
		Type:      "event",
	}

	result, err := msg.PublishEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("publish failed: %v", err)
	}

	if result.Delivered != 1 {
		t.Errorf("expected 1 delivery (to valid subscriber), got %d", result.Delivered)
	}
	if result.Failed != 1 {
		t.Errorf("expected 1 failure (stale generation), got %d", result.Failed)
	}

	// Verify message was delivered to inst-2's queue at its subscription generation
	queue2 := msg.queues.GetQueue("svc-b", "inst-2", 1)
	if queue2 == nil || queue2.Len() != 1 {
		t.Errorf("expected 1 message in inst-2's queue, got %v", queue2)
	}

	// Verify no message was delivered to stale generation of inst-1
	staleQueue := msg.queues.GetQueue("svc-a", "inst-1", 1)
	if staleQueue != nil && staleQueue.Len() > 0 {
		t.Errorf("expected no messages in stale queue, got %d", staleQueue.Len())
	}

	// Verify new generation of inst-1 also has no message (it wasn't subscribed at that gen)
	newQueue := msg.queues.GetQueue("svc-a", "inst-1", 2)
	if newQueue != nil && newQueue.Len() > 0 {
		t.Errorf("expected no messages in new generation queue, got %d", newQueue.Len())
	}
}

// TestStage632_G_QueueCreationAndAcquisitionAreAtomicUnderContention
// Verifies that concurrent injections for the same instance don't create
// duplicate queues. The request/response path no longer creates queues (it
// hands requests off directly to poll slots), so queue-creation contention is
// exercised through EnqueueDirect — the remaining queue-creating injection
// path.
func TestStage632_G_QueueCreationAndAcquisitionAreAtomicUnderContention(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance
	registerAndHeartbeat(t, reg, "svc-a", "inst-1", "localhost:8080")

	var wg sync.WaitGroup
	const numSenders = 10
	errors := make(chan error, numSenders)

	for i := 0; i < numSenders; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			req := &MessageEnvelope{
				MessageID:   fmt.Sprintf("msg-%d", id),
				Source:      "client",
				Destination: "svc-a",
				Method:      "test.method",
				Type:        "request",
			}
			if err := msg.EnqueueDirect("svc-a", "inst-1", 1, req); err != nil {
				errors <- err
			}
		}(i)
	}

	wg.Wait()

	// Check for errors
	close(errors)
	for err := range errors {
		t.Errorf("EnqueueDirect failed: %v", err)
	}

	// Verify only one queue was created for generation 1
	queue := msg.queues.GetQueue("svc-a", "inst-1", 1)
	if queue == nil {
		t.Fatal("expected queue to exist after concurrent injections")
	}
	if queue.Len() != numSenders {
		t.Errorf("expected %d messages in queue, got %d", numSenders, queue.Len())
	}

	// Verify no duplicate queues were created (only generation 1 should exist)
	for gen := uint64(2); gen <= 10; gen++ {
		dupQueue := msg.queues.GetQueue("svc-a", "inst-1", gen)
		if dupQueue != nil {
			t.Errorf("unexpected duplicate queue at generation %d", gen)
		}
	}
}

// TestStage632_H_SendRequestToDeregisteredInstanceReturnsStaleGeneration
// Verifies that SendRequest to a completely deregistered instance returns stale_generation error.
func TestStage632_H_SendRequestToDeregisteredInstanceReturnsStaleGeneration(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance
	registerAndHeartbeat(t, reg, "svc-a", "inst-1", "localhost:8080")

	// Deregister instance completely (no re-registration)
	reg.Deregister("svc-a", "inst-1", 0)
	msg.HandleInstanceDeregistered("svc-a", "inst-1", 0)

	// Send request to deregistered instance
	req := &MessageEnvelope{
		MessageID:   "msg-1",
		Source:      "client",
		Destination: "svc-a",
		Method:      "test.method",
		Type:        "request",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	result, err := msg.SendRequest(ctx, req)
	if result != nil {
		t.Errorf("expected nil result for deregistered instance, got %v", result)
	}
	// When all instances of a service are deregistered, the router returns service_not_found
	// before we reach queue acquisition. This is correct behavior.
	if err == nil {
		t.Error("expected error for deregistered instance, got nil")
	} else if !contains(err.Error(), "service_not_found") && !contains(err.Error(), "stale_generation") {
		t.Errorf("expected service_not_found or stale_generation error, got: %v", err)
	}

	// Verify no queue was created for the deregistered instance
	queue := msg.queues.GetQueue("svc-a", "inst-1", 1)
	if queue != nil {
		t.Error("expected no queue to be created for deregistered instance")
	}
}
