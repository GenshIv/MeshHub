package messaging

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
)

// TestShutdown_SendRequestBlocked returns ErrMessagingShutdown when blocked during shutdown.
func TestShutdown_SendRequestBlocked(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "svc-a-001", Address: "localhost:8081", Methods: []string{"test"},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-b", InstanceID: "svc-b-001", Address: "localhost:8082", Methods: []string{"test"},
	})
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())
	reg.UpdateHeartbeat("svc-b", "svc-b-001", time.Now())

	req := &MessageEnvelope{
		MessageID: "msg-shutdown-blocked", TraceID: "trace-shutdown-blocked",
		Source: "svc-a", Destination: "svc-b", Type: "request", Method: "test",
		Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
	}

	done := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(context.Background(), req)
		done <- err
	}()

	// Wait for request to be registered and blocked
	time.Sleep(50 * time.Millisecond)

	// Shutdown
	msg.Shutdown()

	select {
	case err := <-done:
		if !errors.Is(err, ErrMessagingShutdown) {
			t.Errorf("Expected ErrMessagingShutdown, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not return after shutdown")
	}
}

// TestShutdown_DeliverResponseAfterShutdown verifies DeliverResponse behavior after shutdown.
func TestShutdown_DeliverResponseAfterShutdown(t *testing.T) {
	msg, _ := newTestMessaging()
	msg.Shutdown()

	// DeliverResponse after shutdown should return false (no pending requests)
	response := &MessageEnvelope{
		MessageID: "msg-response", ParentID: "msg-original", TraceID: "trace-1",
		Source: "svc-b", Destination: "svc-a", Type: "response", Method: "test",
		Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
	}
	result := msg.DeliverResponse(response)
	if result {
		t.Error("DeliverResponse after shutdown should return false")
	}
}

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

// TestShutdown_PendingRequestsWoken verifies all pending requests are woken with correct error.
func TestShutdown_PendingRequestsWoken(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "svc-a-001", Address: "localhost:8081", Methods: []string{"test"},
	})
	// Three distinct svc-b instances: under mailbox(1) semantics each of the
	// three concurrent requests must land on its own destination generation,
	// otherwise the extra ones would be rejected as destination_busy before
	// shutdown ever happens.
	for _, inst := range []string{"svc-b-001", "svc-b-002", "svc-b-003"} {
		reg.Register(registry.ServiceInfo{
			ServiceID: "svc-b", InstanceID: inst, Address: "localhost:8082", Methods: []string{"test"},
		})
		reg.UpdateHeartbeat("svc-b", inst, time.Now())
	}
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())

	var wg sync.WaitGroup
	errCh := make(chan error, 3)

	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			req := &MessageEnvelope{
				MessageID: fmt.Sprintf("msg-pending-%d", id), TraceID: fmt.Sprintf("trace-pending-%d", id),
				Source: "svc-a", Destination: "svc-b", Type: "request", Method: "test",
				Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
			}
			_, err := msg.SendRequest(context.Background(), req)
			errCh <- err
		}(i)
	}

	// Wait for all requests to be registered and blocked
	time.Sleep(100 * time.Millisecond)

	// Shutdown
	msg.Shutdown()

	// Wait for all requests to return
	wg.Wait()
	close(errCh)

	// All should have received ErrMessagingShutdown
	count := 0
	for err := range errCh {
		if errors.Is(err, ErrMessagingShutdown) {
			count++
		} else {
			t.Errorf("Expected ErrMessagingShutdown, got: %v", err)
		}
	}

	if count != 3 {
		t.Errorf("Expected 3 shutdown errors, got %d", count)
	}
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

// TestShutdown_DeregisterStillReturnsDistinctError verifies deregistration still returns ErrInstanceDeregistered.
func TestShutdown_DeregisterStillReturnsDistinctError(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "svc-a-001", Address: "localhost:8081", Methods: []string{"test"},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-b", InstanceID: "svc-b-001", Address: "localhost:8082", Methods: []string{"test"},
	})
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())
	reg.UpdateHeartbeat("svc-b", "svc-b-001", time.Now())

	req := &MessageEnvelope{
		MessageID: "msg-dereg-distinct", TraceID: "trace-dereg-distinct",
		Source: "svc-a", Destination: "svc-b", Type: "request", Method: "test",
		Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
	}

	done := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(context.Background(), req)
		done <- err
	}()

	// Wait for request to be registered and blocked
	time.Sleep(50 * time.Millisecond)

	// Deregister (not shutdown)
	reg.Deregister("svc-b", "svc-b-001", 0)
	msg.HandleInstanceDeregistered("svc-b", "svc-b-001", 0)

	select {
	case err := <-done:
		if !errors.Is(err, ErrInstanceDeregistered) {
			t.Errorf("Expected ErrInstanceDeregistered, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not return after deregistration")
	}
}
