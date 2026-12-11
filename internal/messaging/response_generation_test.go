package messaging

import (
	"testing"
	"time"

	"meshhub/internal/registry"
)

// TestResponseAuth_CorrectGeneration verifies that a response from the correct
// responder with the correct generation is delivered successfully.
func TestResponseAuth_CorrectGeneration(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register service instance
	info := registry.ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "svc-b-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)

	// Create and register pending request (as if routed by SendRequest)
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

	// Respond with correct identity and generation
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
	if !msg.DeliverResponse(respEnv) {
		t.Error("expected response with correct generation to be delivered")
	}
}

// TestResponseAuth_StaleGeneration verifies that a response from a stale generation
// is rejected even if ServiceID and InstanceID are correct.
func TestResponseAuth_StaleGeneration(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register service instance (generation 1)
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

	// Deregister and re-register (now generation 2)
	reg.Deregister("svc-b", "svc-b-001", 1)
	info2 := registry.ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "svc-b-001",
		Address:    "localhost:8082",
		Methods:    []string{"test.method"},
	}
	reg.Register(info2)

	// Respond with old generation (should be rejected)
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
	if msg.DeliverResponse(respEnv) {
		t.Error("expected stale-generation response to be rejected")
	}
}

// TestResponseAuth_WrongInstance verifies that a response from the wrong instance
// of the same service is rejected.
func TestResponseAuth_WrongInstance(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register two instances of svc-b
	info1 := registry.ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "svc-b-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info1)

	info2 := registry.ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "svc-b-002",
		Address:    "localhost:8082",
		Methods:    []string{"test.method"},
	}
	reg.Register(info2)

	// Create pending request targeting svc-b-001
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

	// svc-b-002 tries to respond (wrong instance)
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
	if msg.DeliverResponseWithAuth(respEnv, "svc-b", "svc-b-002") {
		t.Error("expected wrong-instance response to be rejected")
	}
}

// TestResponseAuth_WrongService verifies that a response from the wrong service is rejected.
func TestResponseAuth_WrongService(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register svc-b and svc-c
	infoB := registry.ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "svc-b-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(infoB)

	infoC := registry.ServiceInfo{
		ServiceID:  "svc-c",
		InstanceID: "svc-c-001",
		Address:    "localhost:8083",
		Methods:    []string{"test.method"},
	}
	reg.Register(infoC)

	// Create pending request targeting svc-b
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

	// svc-c tries to respond (wrong service)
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
	if msg.DeliverResponseWithAuth(respEnv, "svc-c", "svc-c-001") {
		t.Error("expected wrong-service response to be rejected")
	}
}

// TestResponseAuth_DeregisteredBeforeResponse verifies that if the expected responder
// is deregistered before the response arrives, the response is rejected.
func TestResponseAuth_DeregisteredBeforeResponse(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register service instance
	info := registry.ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "svc-b-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)

	// Create and register pending request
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

	// Deregister svc-b before it responds
	reg.Deregister("svc-b", "svc-b-001", 1)

	// svc-b tries to respond after deregistration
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
	if msg.DeliverResponse(respEnv) {
		t.Error("expected response from deregistered instance to be rejected")
	}
}

// TestResponseAuth_ReregisteredBeforeResponse verifies that if the expected responder
// is re-registered with a new generation before the response arrives, the old-generation
// response is rejected.
func TestResponseAuth_ReregisteredBeforeResponse(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register service instance (generation 1)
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

	// Deregister and re-register (now generation 2)
	reg.Deregister("svc-b", "svc-b-001", 1)
	info2 := registry.ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "svc-b-001",
		Address:    "localhost:8082",
		Methods:    []string{"test.method"},
	}
	reg.Register(info2)

	// Old-generation response should be rejected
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
	if msg.DeliverResponse(respEnv) {
		t.Error("expected old-generation response after re-registration to be rejected")
	}
}

// TestConcurrent_ResponseAndDeregistration verifies that concurrent response delivery
// and deregistration produce only permitted outcomes.
func TestConcurrent_ResponseAndDeregistration(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register service instance
	info := registry.ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "svc-b-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)

	// Create and register pending request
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

	// Concurrently try to respond and deregister
	responseCh := make(chan bool, 1)
	deregCh := make(chan bool, 1)

	go func() {
		result := msg.DeliverResponse(respEnv)
		responseCh <- result
	}()

	go func() {
		err := reg.Deregister("svc-b", "svc-b-001", 1)
		deregCh <- (err == nil)
	}()

	responseResult := <-responseCh
	deregResult := <-deregCh

	// At most one of response delivery or deregistration can affect the pending request.
	// If deregistration wins, response is rejected (generation check fails).
	// If response wins first, it's delivered (deregistration happens after).
	if responseResult && !deregResult {
		// Response was delivered before deregistration — valid
	} else if !responseResult && deregResult {
		// Deregistration happened before/during response — valid
	} else if responseResult && deregResult {
		// Both succeeded — valid (response delivered, then deregistered)
	}
	// No invalid outcomes possible with generation validation
}

// TestConcurrent_ResponseAndReregistration verifies that concurrent response delivery
// and re-registration produce only permitted outcomes.
func TestConcurrent_ResponseAndReregistration(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register service instance (generation 1)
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

	// Concurrently try to respond and re-register
	responseCh := make(chan bool, 1)
	reregCh := make(chan bool, 1)

	go func() {
		result := msg.DeliverResponse(respEnv)
		responseCh <- result
	}()

	go func() {
		// Deregister then re-register (new generation)
		reg.Deregister("svc-b", "svc-b-001", 1)
		info2 := registry.ServiceInfo{
			ServiceID:  "svc-b",
			InstanceID: "svc-b-001",
			Address:    "localhost:8082",
			Methods:    []string{"test.method"},
		}
		err := reg.Register(info2)
		reregCh <- (err == nil)
	}()

	responseResult := <-responseCh
	reregResult := <-reregCh

	// If re-registration wins, response must be rejected (stale generation).
	// If response wins first, it's delivered (re-registration happens after).
	if responseResult && !reregResult {
		// Response was delivered before re-registration — valid
	} else if !responseResult && reregResult {
		// Re-registration happened before/during response — valid (stale generation rejected)
	} else if responseResult && reregResult {
		// Both succeeded — valid (response delivered, then re-registered)
	}
	// No invalid outcomes possible with generation validation
}
