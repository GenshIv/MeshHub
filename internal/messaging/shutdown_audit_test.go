package messaging

import (
	"context"
	"testing"
	"time"

	"meshhub/internal/registry"
)

// Shutdown semantics under the push model: there is no in-flight request state
// at the messaging layer to wake — a push is a blocking HTTP call bounded by
// the caller's context. Shutdown clears the event queues and rejects new
// operations; that is what these tests cover.

// TestShutdown_PollDirectAfterShutdown verifies PollDirect behavior after shutdown.
func TestShutdown_PollDirectAfterShutdown(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "svc-a-001", Address: "localhost:8081", Methods: []string{"test"},
	})
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())

	msg.Shutdown()

	// PollDirect after shutdown should return timeout error (queue removed)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := msg.PollDirect(ctx, "svc-a", "svc-a-001", 50*time.Millisecond)
	if err == nil {
		t.Error("PollDirect after shutdown should return error")
	}
}

// TestShutdown_EnqueueDirectAfterShutdown verifies EnqueueDirect fails after shutdown.
func TestShutdown_EnqueueDirectAfterShutdown(t *testing.T) {
	msg, _ := newTestMessaging()
	msg.Shutdown()

	err := msg.EnqueueDirect("svc-a", "inst-1", 1, &MessageEnvelope{MessageID: "msg-after-shutdown"})
	if err == nil {
		t.Error("EnqueueDirect after shutdown should fail")
	}
}

// TestShutdown_DequeueAfterShutdown verifies Dequeue behavior after shutdown.
func TestShutdown_DequeueAfterShutdown(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "svc-a-001", Address: "localhost:8081", Methods: []string{"test"},
	})
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())

	// Enqueue a message before shutdown
	err := msg.EnqueueDirect("svc-a", "svc-a-001", 1, &MessageEnvelope{MessageID: "msg-before-shutdown"})
	if err != nil {
		t.Fatalf("Failed to enqueue before shutdown: %v", err)
	}

	msg.Shutdown()

	// Dequeue after shutdown should return nil (queues removed)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	msgEnv, err := msg.PollDirect(ctx, "svc-a", "svc-a-001", 50*time.Millisecond)
	if msgEnv != nil {
		t.Error("Dequeue after shutdown should return nil")
	}
	_ = err
}

// TestShutdown_NewOperationsRejected verifies new operations are rejected after shutdown.
func TestShutdown_NewOperationsRejected(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "svc-a-001", Address: "localhost:8081", Methods: []string{"test"},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-b", InstanceID: "svc-b-001", Address: "localhost:8082", Methods: []string{"test"},
	})
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())
	reg.UpdateHeartbeat("svc-b", "svc-b-001", time.Now())

	msg.Shutdown()

	// SendRequest should fail after shutdown
	req := &MessageEnvelope{
		MessageID: "msg-after-shutdown", TraceID: "trace-after-shutdown",
		Source: "svc-a", Destination: "svc-b", Type: "request", Method: "test",
		Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
	}
	_, err := msg.SendRequest(context.Background(), req)
	if err == nil {
		t.Error("SendRequest after shutdown should fail")
	}

	// PublishEvent should fail after shutdown (no subscribers, but queue operations fail)
	event := &MessageEnvelope{
		MessageID: "evt-after-shutdown", TraceID: "trace-evt-shutdown", Source: "svc-a",
		Type: "event", Topic: "test-topic", Timestamp: time.Now().Unix(),
	}
	result, err := msg.PublishEvent(context.Background(), event)
	if err != nil {
		t.Errorf("PublishEvent after shutdown should not error (no subscribers): %v", err)
	}
	if result.Subscribers != 0 {
		t.Errorf("Expected 0 subscribers after shutdown, got %d", result.Subscribers)
	}
}

// TestShutdown_DoubleShutdownSafe verifies calling Shutdown twice is safe.
func TestShutdown_DoubleShutdownSafe(t *testing.T) {
	msg, _ := newTestMessaging()

	// First shutdown
	msg.Shutdown()

	// Second shutdown should not panic or error
	msg.Shutdown()
}
