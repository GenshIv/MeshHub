package messaging

import (
	"context"
	"fmt"
	"testing"
	"time"

	"meshhub/internal/registry"
)

// The request/response delivery path is a synchronous push (see push_test.go
// for the push coverage). What remains here exercises the queue mechanics that
// survive the push transition: EnqueueDirect/PollDirect capacity behavior and
// deregistration cleanup.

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
