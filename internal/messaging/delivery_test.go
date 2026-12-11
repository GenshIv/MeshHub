package messaging

import (
	"context"
	"fmt"
	"testing"
	"time"

	"meshhub/internal/registry"
	"meshhub/internal/router"
)

func newTestMessaging() (*MessagingImpl, *registry.RegistryImpl) {
	reg := registry.NewRegistry(30 * time.Second)
	rtr := router.NewRouter(reg)
	msg := NewMessaging(rtr, 100, reg)
	return msg, reg
}

func TestSendRequest_Basic(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register a service instance
	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "svc-a-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())

	// Create request envelope
	req := &MessageEnvelope{
		MessageID:   "msg-req-001",
		TraceID:     "trace-001",
		Source:      "client",
		Destination: "svc-a",
		Method:      "test.method",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
		Payload:     []byte(`{"data":"test"}`),
	}

	// Send request in background (will block waiting for response)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(ctx, req)
		done <- err
	}()

	// Wait a bit for request to be queued
	time.Sleep(100 * time.Millisecond)

	// Verify message is in queue
	pollMsg, err := msg.PollDirect(context.Background(), "svc-a", "svc-a-001", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("Failed to poll queued message: %v", err)
	}

	// Send response
	resp := &MessageEnvelope{
		MessageID:   "msg-resp-001",
		ParentID:    req.MessageID,
		TraceID:     req.TraceID,
		Source:      pollMsg.Destination, // Swap source/destination for response
		Destination: pollMsg.Source,
		Method:      pollMsg.Method,
		Type:        "response",
		Timestamp:   time.Now().Unix(),
		Payload:     []byte(`{"result":"ok"}`),
	}

	if !msg.DeliverResponse(resp) {
		t.Fatal("Failed to deliver response")
	}

	// Wait for SendRequest to complete
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("SendRequest failed: %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("Timeout waiting for SendRequest to complete")
	}
}

func TestSendRequest_Timeout(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register a service instance
	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "svc-a-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())

	req := &MessageEnvelope{
		MessageID:   "msg-req-002",
		TraceID:     "trace-002",
		Source:      "client",
		Destination: "svc-a",
		Method:      "test.method",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, err := msg.SendRequest(ctx, req)
	if err == nil {
		t.Fatal("Expected timeout error")
	}
	if err != ErrTimeout {
		t.Errorf("Expected ErrTimeout, got: %v", err)
	}
}

func TestSendRequest_ServiceNotFound(t *testing.T) {
	msg, _ := newTestMessaging()

	req := &MessageEnvelope{
		MessageID:   "msg-req-003",
		TraceID:     "trace-003",
		Source:      "client",
		Destination: "unknown-svc",
		Method:      "test.method",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
	}

	_, err := msg.SendRequest(context.Background(), req)
	if err == nil {
		t.Fatal("Expected service not found error")
	}
}

func TestResponseCorrelation_Mismatch(t *testing.T) {
	msg, _ := newTestMessaging()

	// Create a pending request manually
	pending := NewPendingRequest(&MessageEnvelope{
		MessageID:   "msg-req-004",
		TraceID:     "trace-004",
		Source:      "client",
		Destination: "svc-a",
		Method:      "test.method",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
	}, "svc-a", "svc-a-001", 1)
	msg.pending.Register("msg-req-004", pending)

	// Send response with wrong TraceID
	resp := &MessageEnvelope{
		MessageID:   "msg-resp-004",
		ParentID:    "msg-req-004",
		TraceID:     "wrong-trace",
		Source:      "svc-a",
		Destination: "client",
		Method:      "test.method",
		Type:        "response",
		Timestamp:   time.Now().Unix(),
	}

	if msg.DeliverResponse(resp) {
		t.Error("Expected correlation mismatch for wrong TraceID")
	}

	// Send response with correct TraceID but wrong source/destination
	resp2 := &MessageEnvelope{
		MessageID:   "msg-resp-005",
		ParentID:    "msg-req-004",
		TraceID:     "trace-004",
		Source:      "wrong-source",
		Destination: "wrong-dest",
		Method:      "test.method",
		Type:        "response",
		Timestamp:   time.Now().Unix(),
	}

	if msg.DeliverResponse(resp2) {
		t.Error("Expected correlation mismatch for wrong source/destination")
	}
}

func TestResponseCorrelation_AllMismatchCases(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register the instance so generation validation passes
	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "svc-a-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)

	// Helper to create a pending request and register it
	createPending := func(msgID string) *MessageEnvelope {
		env := &MessageEnvelope{
			MessageID:   msgID,
			TraceID:     "trace-" + msgID,
			Source:      "client",
			Destination: "svc-a",
			Method:      "test.method",
			Type:        "request",
			Timestamp:   time.Now().Unix(),
		}
		pending := NewPendingRequest(env, "svc-a", "svc-a-001", 1)
		msg.pending.Register(msgID, pending)
		return env
	}

	// Test 1: Wrong ParentID (no matching request in registry)
	createPending("msg-parent-orig")
	respWrongParent := &MessageEnvelope{
		MessageID:   "msg-resp-wrong-parent",
		ParentID:    "nonexistent-msg-id",
		TraceID:     "trace-msg-parent-orig",
		Source:      "svc-a",
		Destination: "client",
		Method:      "test.method",
		Type:        "response",
		Timestamp:   time.Now().Unix(),
	}
	if msg.DeliverResponse(respWrongParent) {
		t.Error("Expected delivery failure for wrong ParentID (no matching request)")
	}

	// Test 2: Wrong Method
	reqEnv := createPending("msg-method-orig")
	respWrongMethod := &MessageEnvelope{
		MessageID:   "msg-resp-wrong-method",
		ParentID:    "msg-method-orig",
		TraceID:     reqEnv.TraceID,
		Source:      "svc-a",
		Destination: "client",
		Method:      "wrong.method",
		Type:        "response",
		Timestamp:   time.Now().Unix(),
	}
	if msg.DeliverResponse(respWrongMethod) {
		t.Error("Expected delivery failure for wrong Method")
	}

	// Test 3: Duplicate response (second response to same request should fail)
	reqEnv = createPending("msg-dup-orig")
	respFirst := &MessageEnvelope{
		MessageID:   "msg-resp-first",
		ParentID:    "msg-dup-orig",
		TraceID:     reqEnv.TraceID,
		Source:      "svc-a",
		Destination: "client",
		Method:      "test.method",
		Type:        "response",
		Timestamp:   time.Now().Unix(),
	}
	if !msg.DeliverResponse(respFirst) {
		t.Error("Expected first response to be delivered successfully")
	}

	respSecond := &MessageEnvelope{
		MessageID:   "msg-resp-second",
		ParentID:    "msg-dup-orig",
		TraceID:     reqEnv.TraceID,
		Source:      "svc-a",
		Destination: "client",
		Method:      "test.method",
		Type:        "response",
		Timestamp:   time.Now().Unix(),
	}
	if msg.DeliverResponse(respSecond) {
		t.Error("Expected second (duplicate) response to fail delivery")
	}

	// Test 4: Late response after timeout/cancel
	reqEnv = createPending("msg-late-orig")
	msg.pending.Cancel("msg-late-orig") // Simulate cancellation
	respLate := &MessageEnvelope{
		MessageID:   "msg-resp-late",
		ParentID:    "msg-late-orig",
		TraceID:     reqEnv.TraceID,
		Source:      "svc-a",
		Destination: "client",
		Method:      "test.method",
		Type:        "response",
		Timestamp:   time.Now().Unix(),
	}
	if msg.DeliverResponse(respLate) {
		t.Error("Expected late response (after cancel) to fail delivery")
	}
}

func TestQueue_Backpressure(t *testing.T) {
	msg, reg := newTestMessaging()

	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "svc-a-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())

	// Fill the queue (capacity is 100)
	for i := 0; i < 100; i++ {
		req := &MessageEnvelope{
			MessageID:   "msg-fill-" + fmt.Sprintf("%d", i),
			TraceID:     "trace-fill",
			Source:      "client",
			Destination: "svc-a",
			Method:      "test.method",
			Type:        "request",
			Timestamp:   time.Now().Unix(),
		}
		err := msg.EnqueueDirect("svc-a", "svc-a-001", 1, req)
		if err != nil {
			t.Fatalf("Failed to enqueue message %d: %v", i, err)
		}
	}

	// Next enqueue should fail (queue full)
	req := &MessageEnvelope{
		MessageID:   "msg-overflow",
		TraceID:     "trace-fill",
		Source:      "client",
		Destination: "svc-a",
		Method:      "test.method",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
	}
	err := msg.EnqueueDirect("svc-a", "svc-a-001", 1, req)
	if err == nil {
		t.Error("Expected queue full error")
	}

	// Dequeue one message, then enqueue should succeed
	_, err = msg.PollDirect(context.Background(), "svc-a", "svc-a-001", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("Failed to dequeue: %v", err)
	}

	err = msg.EnqueueDirect("svc-a", "svc-a-001", 1, req)
	if err != nil {
		t.Errorf("Enqueue should succeed after dequeue: %v", err)
	}
}

func TestPollQueue_Timeout(t *testing.T) {
	msg, _ := newTestMessaging()

	_, err := msg.PollDirect(context.Background(), "svc-a", "svc-a-001", 100*time.Millisecond)
	if err == nil {
		t.Error("Expected timeout error for empty queue")
	}
}

func TestInstanceDeregistration(t *testing.T) {
	msg, reg := newTestMessaging()

	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "svc-a-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())

	// Enqueue a message
	req := &MessageEnvelope{
		MessageID:   "msg-dereg-001",
		TraceID:     "trace-dereg",
		Source:      "client",
		Destination: "svc-a",
		Method:      "test.method",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
	}
	err := msg.EnqueueDirect("svc-a", "svc-a-001", 1, req)
	if err != nil {
		t.Fatalf("Failed to enqueue: %v", err)
	}

	// Deregister instance
	msg.HandleInstanceDeregistered("svc-a", "svc-a-001", 0)

	// Queue should be removed (polling returns timeout)
	_, err = msg.PollDirect(context.Background(), "svc-a", "svc-a-001", 100*time.Millisecond)
	if err == nil {
		t.Error("Expected timeout after deregistration")
	}
}

func TestConcurrentSendAndReceive(t *testing.T) {
	msg, reg := newTestMessaging()

	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "svc-a-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())

	const numMessages = 5

	// Send requests sequentially, each in its own goroutine with response handling
	for i := 0; i < numMessages; i++ {
		req := &MessageEnvelope{
			MessageID:   "msg-conc-" + fmt.Sprintf("%d", i),
			TraceID:     "trace-conc",
			Source:      "client",
			Destination: "svc-a",
			Method:      "test.method",
			Type:        "request",
			Timestamp:   time.Now().Unix(),
		}

		resultCh := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, err := msg.SendRequest(ctx, req)
			resultCh <- err
		}()

		// Wait for request to be queued
		time.Sleep(50 * time.Millisecond)

		// Poll and respond
		pollMsg, err := msg.PollDirect(context.Background(), "svc-a", "svc-a-001", 500*time.Millisecond)
		if err != nil {
			t.Fatalf("Failed to poll message %d: %v", i, err)
		}

		resp := &MessageEnvelope{
			MessageID:   "msg-resp-" + fmt.Sprintf("%d", i),
			ParentID:    pollMsg.MessageID,
			TraceID:     pollMsg.TraceID,
			Source:      pollMsg.Destination, // Swap source/destination for response
			Destination: pollMsg.Source,
			Method:      pollMsg.Method,
			Type:        "response",
			Timestamp:   time.Now().Unix(),
		}

		if !msg.DeliverResponse(resp) {
			t.Errorf("Failed to deliver response for parent_id=%s", pollMsg.MessageID)
		}

		// Wait for sender to complete
		select {
		case err := <-resultCh:
			if err != nil {
				t.Errorf("Sender %d failed: %v", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Errorf("Timeout waiting for sender %d", i)
		}
	}
}

func TestShutdown_WakesBlockedOperations(t *testing.T) {
	msg, reg := newTestMessaging()

	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "svc-a-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())

	// Send a request that will block waiting for response
	req := &MessageEnvelope{
		MessageID:   "msg-shutdown-001",
		TraceID:     "trace-shutdown",
		Source:      "client",
		Destination: "svc-a",
		Method:      "test.method",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resultCh := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(ctx, req)
		resultCh <- err
	}()

	// Wait for request to be queued
	time.Sleep(100 * time.Millisecond)

	// Shutdown messaging (should wake blocked SendRequest)
	msg.Shutdown()

	// Verify SendRequest completes with error
	select {
	case err := <-resultCh:
		if err == nil {
			t.Error("Expected error after shutdown")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not complete after shutdown")
	}

	// Verify queues are cleared
	_, err := msg.PollDirect(context.Background(), "svc-a", "svc-a-001", 100*time.Millisecond)
	if err == nil {
		t.Error("Expected timeout after shutdown (queues should be removed)")
	}
}
