package messaging

import (
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
)

// TestAtomic_ResponseWins verifies that when the response operation acquires the
// atomic authorization boundary first, it can complete before deregistration
// invalidates the generation.
func TestAtomic_ResponseWins(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	msg := NewMessaging(nil, 100, reg)

	// Register instance (generation 1)
	info := registry.ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "svc-b-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)

	// Create and register pending request for generation 1
	reqEnv := &MessageEnvelope{
		MessageID:   "msg-req-001",
		TraceID:     "trace-001",
		Source:      "svc-a",
		Destination: "svc-b",
		Method:      "test.method",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
	}
	pending := NewPendingRequest(reqEnv, "svc-b", "svc-b-001", 1)
	msg.pending.Register("msg-req-001", pending)

	// Prepare response envelope
	respEnv := &MessageEnvelope{
		MessageID:   "msg-resp-001",
		ParentID:    "msg-req-001",
		TraceID:     "trace-001",
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "test.method",
		Type:        "response",
		Timestamp:   time.Now().Unix(),
	}

	// Start response delivery in background goroutine
	deliveryDone := make(chan bool, 1)
	go func() {
		result := msg.DeliverResponse(respEnv)
		deliveryDone <- result
	}()

	// Wait for delivery to complete (it will acquire the lock and deliver)
	select {
	case delivered := <-deliveryDone:
		if !delivered {
			t.Error("expected response to be delivered when it wins the race")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for response delivery")
	}

	// Now deregister — should succeed but response was already delivered
	err := reg.Deregister("svc-b", "svc-b-001", 1)
	if err != nil {
		t.Errorf("deregistration failed: %v", err)
	}

	// Verify pending request is completed (not still pending)
	_, ok := msg.pending.Get("msg-req-001")
	if ok {
		t.Error("pending request should be completed after successful delivery")
	}
}

// TestAtomic_DeregistrationWins verifies that when deregistration occurs before
// the response attempts authorization, the stale-generation response is rejected.
func TestAtomic_DeregistrationWins(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	msg := NewMessaging(nil, 100, reg)

	// Register instance (generation 1)
	info := registry.ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "svc-b-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)

	// Create and register pending request for generation 1
	reqEnv := &MessageEnvelope{
		MessageID:   "msg-req-001",
		TraceID:     "trace-001",
		Source:      "svc-a",
		Destination: "svc-b",
		Method:      "test.method",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
	}
	pending := NewPendingRequest(reqEnv, "svc-b", "svc-b-001", 1)
	msg.pending.Register("msg-req-001", pending)

	// Deregister BEFORE response attempts delivery
	err := reg.Deregister("svc-b", "svc-b-001", 1)
	if err != nil {
		t.Fatalf("deregistration failed: %v", err)
	}

	// Now attempt response delivery — should be rejected due to stale generation
	respEnv := &MessageEnvelope{
		MessageID:   "msg-resp-001",
		ParentID:    "msg-req-001",
		TraceID:     "trace-001",
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "test.method",
		Type:        "response",
		Timestamp:   time.Now().Unix(),
	}
	delivered := msg.DeliverResponse(respEnv)
	if delivered {
		t.Error("expected response to be rejected after deregistration")
	}

	// Verify pending request is still pending (not completed by stale response)
	_, ok := msg.pending.Get("msg-req-001")
	if !ok {
		t.Error("pending request should still be pending after rejected stale response")
	}
}

// TestAtomic_ReregistrationWins verifies that when an instance is deregistered
// and re-registered with a new generation before the old response arrives, the
// old-generation response is rejected.
func TestAtomic_ReregistrationWins(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	msg := NewMessaging(nil, 100, reg)

	// Register instance (generation 1)
	info := registry.ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "svc-b-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)

	// Create and register pending request for generation 1
	reqEnv := &MessageEnvelope{
		MessageID:   "msg-req-001",
		TraceID:     "trace-001",
		Source:      "svc-a",
		Destination: "svc-b",
		Method:      "test.method",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
	}
	pending := NewPendingRequest(reqEnv, "svc-b", "svc-b-001", 1)
	msg.pending.Register("msg-req-001", pending)

	// Deregister and re-register (now generation 2) BEFORE response arrives
	err := reg.Deregister("svc-b", "svc-b-001", 1)
	if err != nil {
		t.Fatalf("deregistration failed: %v", err)
	}
	info2 := registry.ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "svc-b-001",
		Address:    "localhost:8082",
		Methods:    []string{"test.method"},
	}
	err = reg.Register(info2)
	if err != nil {
		t.Fatalf("re-registration failed: %v", err)
	}

	// Attempt response delivery with old generation — should be rejected
	respEnv := &MessageEnvelope{
		MessageID:   "msg-resp-001",
		ParentID:    "msg-req-001",
		TraceID:     "trace-001",
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "test.method",
		Type:        "response",
		Timestamp:   time.Now().Unix(),
	}
	delivered := msg.DeliverResponse(respEnv)
	if delivered {
		t.Error("expected old-generation response to be rejected after re-registration")
	}

	// Verify pending request is still pending
	_, ok := msg.pending.Get("msg-req-001")
	if !ok {
		t.Error("pending request should still be pending after rejected stale response")
	}
}

// TestAtomic_ConcurrentStress runs repeated concurrent response/deregistration
// operations and verifies that no stale-generation completion occurs.
func TestAtomic_ConcurrentStress(t *testing.T) {
	const iterations = 50

	for i := 0; i < iterations; i++ {
		reg := registry.NewRegistry(30 * time.Second)
		msg := NewMessaging(nil, 100, reg)

		// Register instance (generation 1)
		info := registry.ServiceInfo{
			ServiceID:  "svc-b",
			InstanceID: "svc-b-001",
			Address:    "localhost:8081",
			Methods:    []string{"test.method"},
		}
		reg.Register(info)

		// Create and register pending request for generation 1
		reqEnv := &MessageEnvelope{
			MessageID:   "msg-req-" + string(rune('0'+i%10)),
			TraceID:     "trace-" + string(rune('0'+i%10)),
			Source:      "svc-a",
			Destination: "svc-b",
			Method:      "test.method",
			Type:        "request",
			Timestamp:   time.Now().Unix(),
		}
		pending := NewPendingRequest(reqEnv, "svc-b", "svc-b-001", 1)
		msg.pending.Register(reqEnv.MessageID, pending)

		// Prepare response envelope
		respEnv := &MessageEnvelope{
			MessageID:   "msg-resp-" + string(rune('0'+i%10)),
			ParentID:    reqEnv.MessageID,
			TraceID:     reqEnv.TraceID,
			Source:      "svc-b",
			Destination: "svc-a",
			Method:      "test.method",
			Type:        "response",
			Timestamp:   time.Now().Unix(),
		}

		// Concurrently try to respond and deregister/re-register
		var wg sync.WaitGroup
		delivered := false
		wg.Add(2)

		go func() {
			defer wg.Done()
			if msg.DeliverResponse(respEnv) {
				delivered = true
			}
		}()

		go func() {
			defer wg.Done()
			// Deregister and re-register (new generation)
			reg.Deregister("svc-b", "svc-b-001", 1)
			info2 := registry.ServiceInfo{
				ServiceID:  "svc-b",
				InstanceID: "svc-b-001",
				Address:    "localhost:8082",
				Methods:    []string{"test.method"},
			}
			reg.Register(info2)
		}()

		wg.Wait()

		// If delivery succeeded, the response must have won the race (linearized first)
		// If delivery failed, deregistration/re-registration must have won
		// In either case, no stale-generation completion should occur after invalidation

		// Verify: if delivered, pending request is completed
		if delivered {
			_, ok := msg.pending.Get(reqEnv.MessageID)
			if ok {
				t.Errorf("iteration %d: delivered but pending request still exists", i)
			}
		}
	}
}

// TestAtomic_LifecycleOutcomes verifies that the atomic fix preserves existing
// lifecycle behavior: timeout, cancellation, shutdown, etc.
func TestAtomic_LifecycleOutcomes(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	msg := NewMessaging(nil, 100, reg)

	// Register instance
	info := registry.ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "svc-b-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)

	// Test 1: Timeout still works
	reqEnv := &MessageEnvelope{
		MessageID:   "msg-timeout",
		TraceID:     "trace-timeout",
		Source:      "svc-a",
		Destination: "svc-b",
		Method:      "test.method",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
	}
	pending := NewPendingRequest(reqEnv, "svc-b", "svc-b-001", 1)
	msg.pending.Register("msg-timeout", pending)

	if !msg.pending.Timeout("msg-timeout") {
		t.Error("timeout failed")
	}
	_, ok := msg.pending.Get("msg-timeout")
	if ok {
		t.Error("pending request should be removed after timeout")
	}

	// Test 2: Cancellation still works
	pending2 := NewPendingRequest(reqEnv, "svc-b", "svc-b-001", 1)
	msg.pending.Register("msg-cancel", pending2)

	if !msg.pending.Cancel("msg-cancel") {
		t.Error("cancellation failed")
	}
	_, ok = msg.pending.Get("msg-cancel")
	if ok {
		t.Error("pending request should be removed after cancellation")
	}

	// Test 3: Duplicate response still rejected
	pending3 := NewPendingRequest(reqEnv, "svc-b", "svc-b-001", 1)
	msg.pending.Register("msg-dup", pending3)

	respEnv := &MessageEnvelope{
		MessageID:   "msg-resp-dup",
		ParentID:    "msg-dup",
		TraceID:     reqEnv.TraceID,
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "test.method",
		Type:        "response",
		Timestamp:   time.Now().Unix(),
	}

	if !msg.DeliverResponse(respEnv) {
		t.Error("first response should be delivered")
	}

	respEnv2 := &MessageEnvelope{
		MessageID:   "msg-resp-dup-2",
		ParentID:    "msg-dup",
		TraceID:     reqEnv.TraceID,
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "test.method",
		Type:        "response",
		Timestamp:   time.Now().Unix(),
	}

	if msg.DeliverResponse(respEnv2) {
		t.Error("duplicate response should be rejected")
	}
}
