package messaging

import (
	"context"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
	"meshhub/internal/router"
)

// TestPollBound_OldGenerationCannotReadNewQueue verifies that a poll bound to an old
// generation cannot read messages from a new registration's queue.
func TestPollBound_OldGenerationCannotReadNewQueue(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance A1
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Ensure queue exists and capture generation for A1
	generation, err := msg.EnsureQueueAndGetGeneration("svc", "inst-1")
	if err != nil {
		t.Fatalf("Failed to ensure queue and get generation: %v", err)
	}

	// Start a poll bound to A1's generation (will block)
	pollDone := make(chan *MessageEnvelope, 1)
	go func() {
		msg, err := msg.PollDirectWithGeneration(context.Background(), "svc", "inst-1", generation, 2*time.Second)
		if err == nil && msg != nil {
			pollDone <- msg
		}
		close(pollDone)
	}()

	// Give poll time to start and block
	time.Sleep(50 * time.Millisecond)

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

	// Wait for A1's poll to timeout (should not receive A2's message)
	select {
	case m := <-pollDone:
		if m != nil && m.MessageID == "msg-a2" {
			t.Error("Old poll received message from new registration - generation isolation violated")
		}
		// If m is nil, poll timed out correctly
	case <-time.After(3 * time.Second):
		t.Error("Poll did not complete within timeout")
	}

	// Verify a new poll for A2 can receive the message
	newGen := msg.GetGeneration("svc", "inst-1")
	if newGen == generation {
		t.Error("Expected different generation for A2")
	}

	msgA2Received, err := msg.PollDirectWithGeneration(context.Background(), "svc", "inst-1", newGen, 500*time.Millisecond)
	if err != nil || msgA2Received == nil || msgA2Received.MessageID != "msg-a2" {
		t.Errorf("New poll for A2 failed to receive message: err=%v, msg=%v", err, msgA2Received)
	}
}

// TestPoll_DeregistrationWakesOldPoll verifies that deregistration wakes a blocked
// poll bound to the old generation.
func TestPoll_DeregistrationWakesOldPoll(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance A1
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Ensure queue exists and capture generation for A1
	generation, err := msg.EnsureQueueAndGetGeneration("svc", "inst-1")
	if err != nil {
		t.Fatalf("Failed to ensure queue and get generation: %v", err)
	}

	// Start a poll bound to A1's generation with long timeout
	startTime := time.Now()
	pollDone := make(chan struct{}, 1)
	go func() {
		msg.PollDirectWithGeneration(context.Background(), "svc", "inst-1", generation, 10*time.Second)
		close(pollDone)
	}()

	// Give poll time to start and block
	time.Sleep(50 * time.Millisecond)

	// Deregister A1 - should wake the poll
	reg.Deregister("svc", "inst-1", 0)
	msg.HandleInstanceDeregistered("svc", "inst-1", 0)

	// Poll should terminate promptly (not wait for full timeout)
	select {
	case <-pollDone:
		elapsed := time.Since(startTime)
		if elapsed > 2*time.Second {
			t.Errorf("Poll took too long to terminate after deregistration: %v", elapsed)
		}
	case <-time.After(3 * time.Second):
		t.Error("Poll did not terminate after deregistration")
	}
}

// TestSendRequest_OldRouteCannotEnqueueToNewGeneration verifies that a request
// routed to an old registration cannot be delivered to a new registration.
func TestSendRequest_OldRouteCannotEnqueueToNewGeneration(t *testing.T) {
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

	// Start a request that will be routed to A1
	req := &MessageEnvelope{
		MessageID: "msg-old-route", TraceID: "trace-old-route",
		Source: "publisher", Destination: "subscriber", Type: "request", Method: "test",
		Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
	}

	// Route the request to get target instance
	routeReq := &router.RouteRequest{Destination: "subscriber", Method: "test", Type: "request"}
	route, err := msg.router.RouteMessage(routeReq)
	if err != nil {
		t.Fatalf("Failed to route request: %v", err)
	}

	// Capture the queue reference immediately after routing (simulates SendRequest behavior)
	targetQueue, err := msg.queues.EnsureQueueForGeneration(route.ServiceID, route.InstanceID, route.Generation)
	if err != nil {
		t.Fatalf("Failed to ensure queue for routed instance: %v", err)
	}

	// Deregister A1
	reg.Deregister("subscriber", "sub-1", 0)
	msg.HandleInstanceDeregistered("subscriber", "sub-1", 0)

	// Register A2 with same ID (new generation)
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{"test"},
	})

	// Try to enqueue to the old queue reference - should fail because queue was removed
	err = targetQueue.Enqueue(req)
	if err == nil {
		t.Error("Expected enqueue to old queue reference to fail after deregistration")
	}

	// Verify A2's new queue is empty (old request not delivered)
	newGen := msg.GetGeneration("subscriber", "sub-1")
	msgFromA2, err := msg.PollDirectWithGeneration(context.Background(), "subscriber", "sub-1", newGen, 100*time.Millisecond)
	if err == nil && msgFromA2 != nil {
		t.Errorf("Old request was delivered to new registration: %v", msgFromA2.MessageID)
	}
}

// TestSendRequest_NewRouteCanEnqueueToNewGeneration verifies that a new request
// routed after re-registration can be delivered to the new registration.
func TestSendRequest_NewRouteCanEnqueueToNewGeneration(t *testing.T) {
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

	// Deregister A1
	reg.Deregister("subscriber", "sub-1", 0)
	msg.HandleInstanceDeregistered("subscriber", "sub-1", 0)

	// Register A2 with same ID (new generation)
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{"test"},
	})
	reg.UpdateHeartbeat("subscriber", "sub-1", time.Now())

	// Send a new request - should be routed to A2 and delivered successfully
	req := &MessageEnvelope{
		MessageID: "msg-new-route", TraceID: "trace-new-route",
		Source: "publisher", Destination: "subscriber", Type: "request", Method: "test",
		Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
	}

	// Route and enqueue (simulates SendRequest behavior)
	routeReq := &router.RouteRequest{Destination: "subscriber", Method: "test", Type: "request"}
	route, err := msg.router.RouteMessage(routeReq)
	if err != nil {
		t.Fatalf("Failed to route request: %v", err)
	}

	targetQueue, err := msg.queues.EnsureQueueForGeneration(route.ServiceID, route.InstanceID, route.Generation)
	if err != nil {
		t.Fatalf("Failed to ensure queue for routed instance: %v", err)
	}

	err = targetQueue.Enqueue(req)
	if err != nil {
		t.Fatalf("Failed to enqueue to new registration: %v", err)
	}

	// Verify A2 received the message
	newGen := msg.GetGeneration("subscriber", "sub-1")
	msgFromA2, err := msg.PollDirectWithGeneration(context.Background(), "subscriber", "sub-1", newGen, 500*time.Millisecond)
	if err != nil || msgFromA2 == nil || msgFromA2.MessageID != "msg-new-route" {
		t.Errorf("New request not delivered to new registration: err=%v, msg=%v", err, msgFromA2)
	}
}

// TestSendRequest_EndToEnd_OldRouteFails verifies the complete SendRequest flow
// with old route failing when instance is deregistered.
func TestSendRequest_EndToEnd_OldRouteFails(t *testing.T) {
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

	// Start a request in a goroutine (will block waiting for response)
	req := &MessageEnvelope{
		MessageID: "msg-e2e-old", TraceID: "trace-e2e-old",
		Source: "publisher", Destination: "subscriber", Type: "request", Method: "test",
		Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
	}

	done := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(context.Background(), req)
		done <- err
	}()

	// Give request time to be routed and enqueued
	time.Sleep(50 * time.Millisecond)

	// Deregister A1 - should cancel the pending request
	reg.Deregister("subscriber", "sub-1", 0)
	msg.HandleInstanceDeregistered("subscriber", "sub-1", 0)

	// Register A2 with same ID (new generation)
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{"test"},
	})

	// Send a response from A2 (should not be correlated with old request)
	resp := &MessageEnvelope{
		MessageID: "msg-e2e-old-resp", ParentID: req.MessageID, TraceID: req.TraceID,
		Source: "subscriber", Destination: "publisher", Type: "response", Method: "test",
		Timestamp: time.Now().Unix(), Payload: []byte(`{"result":"ok"}`),
	}
	msg.DeliverResponse(resp)

	// Old request should have been cancelled due to deregistration
	select {
	case err := <-done:
		if err == nil {
			t.Error("Expected old request to fail after deregistration, but it succeeded")
		}
	case <-time.After(2 * time.Second):
		t.Error("Old request did not complete after deregistration")
	}
}

// TestSendRequest_EndToEnd_NewRouteSucceeds verifies the complete SendRequest flow
// with new route succeeding after re-registration.
func TestSendRequest_EndToEnd_NewRouteSucceeds(t *testing.T) {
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

	// Deregister A1
	reg.Deregister("subscriber", "sub-1", 0)
	msg.HandleInstanceDeregistered("subscriber", "sub-1", 0)

	// Register A2 with same ID (new generation)
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{"test"},
	})
	reg.UpdateHeartbeat("subscriber", "sub-1", time.Now())

	// Send a new request - should be routed to A2 and succeed
	req := &MessageEnvelope{
		MessageID: "msg-e2e-new", TraceID: "trace-e2e-new",
		Source: "publisher", Destination: "subscriber", Type: "request", Method: "test",
		Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
	}

	done := make(chan *MessageEnvelope, 1)
	go func() {
		resp, err := msg.SendRequest(context.Background(), req)
		if err == nil && resp != nil {
			done <- resp
		}
		close(done)
	}()

	// Give request time to be routed and enqueued
	time.Sleep(50 * time.Millisecond)

	// Poll A2's queue and deliver response
	newGen := msg.GetGeneration("subscriber", "sub-1")
	pollMsg, err := msg.PollDirectWithGeneration(context.Background(), "subscriber", "sub-1", newGen, 500*time.Millisecond)
	if err != nil || pollMsg == nil {
		t.Fatalf("Failed to poll A2's queue: err=%v", err)
	}

	resp := &MessageEnvelope{
		MessageID: "msg-e2e-new-resp", ParentID: req.MessageID, TraceID: req.TraceID,
		Source: "subscriber", Destination: "publisher", Type: "response", Method: "test",
		Timestamp: time.Now().Unix(), Payload: []byte(`{"result":"ok"}`),
	}
	msg.DeliverResponse(resp)

	// New request should succeed
	select {
	case resp := <-done:
		if resp == nil || resp.Payload == nil {
			t.Error("Expected successful response from new registration")
		}
	case <-time.After(2 * time.Second):
		t.Error("New request did not complete within timeout")
	}
}

// TestConcurrentPollAndDeregister verifies that concurrent poll and deregistration
// operations don't cause data races or incorrect behavior.
func TestConcurrentPollAndDeregister(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	var wg sync.WaitGroup

	// Multiple goroutines polling
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			generation := msg.GetGeneration("svc", "inst-1")
			if generation > 0 {
				msg.PollDirectWithGeneration(context.Background(), "svc", "inst-1", generation, 100*time.Millisecond)
			}
		}()
	}

	// Multiple goroutines deregistering/re-registering
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			reg.Deregister("svc", "inst-1", 0)
			msg.HandleInstanceDeregistered("svc", "inst-1", 0)
			reg.Register(registry.ServiceInfo{
				ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
			})
		}()
	}

	wg.Wait()

	// Final state should be consistent - no panics, no data races
	// (verified by -race flag)
}
