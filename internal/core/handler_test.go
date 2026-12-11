package core

import (
	"context"
	"strings"
	"testing"
	"time"

	"meshhub/internal/messaging"
	"meshhub/internal/registry"
	"meshhub/internal/router"
)

func TestCore_StartStop(t *testing.T) {
	core := NewCore()
	ctx := context.Background()

	// Initial state: not ready
	if core.IsReady() {
		t.Error("Core should not be ready before Start")
	}

	// Start
	err := core.Start(ctx)
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	if !core.IsReady() {
		t.Error("Core should be ready after Start")
	}

	// Idempotent start
	err = core.Start(ctx)
	if err != nil {
		t.Fatalf("Second Start failed: %v", err)
	}

	// Stop
	err = core.Stop(ctx)
	if err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	if core.IsReady() {
		t.Error("Core should not be ready after Stop")
	}

	// Idempotent stop
	err = core.Stop(ctx)
	if err != nil {
		t.Fatalf("Second Stop failed: %v", err)
	}
}

func TestCore_HandleIncoming_NotReady(t *testing.T) {
	core := NewCore()
	ctx := context.Background()

	msg := &messaging.MessageEnvelope{
		MessageID:   "msg-001",
		TraceID:     "trace-001",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "test",
		Timestamp:   1700000000,
	}

	_, err := core.HandleIncoming(ctx, msg)
	if err == nil {
		t.Fatal("HandleIncoming should fail when Core is not ready")
	}

	coreErr, ok := err.(*CoreError)
	if !ok || coreErr.Code != ErrNotReady {
		t.Errorf("Expected ErrNotReady, got: %v", err)
	}
}

func TestCore_HandleIncoming_ValidRequest(t *testing.T) {
	core := NewCore()
	ctx := context.Background()

	err := core.Start(ctx)
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer core.Stop(ctx)

	// Register a service instance to receive the request
	info := registry.ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "svc-b-001",
		Address:    "localhost:8081",
		Methods:    []string{"calculate"},
	}
	if err := core.RegisterService(info); err != nil {
		t.Fatalf("RegisterService failed: %v", err)
	}

	msg := &messaging.MessageEnvelope{
		MessageID:   "msg-002",
		TraceID:     "trace-002",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "calculate",
		Timestamp:   1700000000,
		Payload:     []byte(`{"x":10}`),
	}

	// Send request - it will block waiting for response, so use a timeout context
	reqCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
	defer cancel()

	_, err = core.HandleIncoming(reqCtx, msg)
	if err == nil {
		t.Fatal("HandleIncoming should return an error since no healthy instance can serve the request")
	}

	// The instance is registered but never heartbeated, so it is not healthy
	// yet: routing fails with a typed RoutingError (E-1 fix — errors are no
	// longer wrapped into a generic CoreError).
	routingErr, ok := err.(*router.RoutingError)
	if !ok || routingErr.Code != router.ErrNoHealthyInstances {
		t.Errorf("Expected *router.RoutingError with no_healthy_instances, got: %v", err)
	}
}

func TestCore_HandleIncoming_MissingMessageID(t *testing.T) {
	core := NewCore()
	ctx := context.Background()

	err := core.Start(ctx)
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer core.Stop(ctx)

	msg := &messaging.MessageEnvelope{
		TraceID:     "trace-003",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "test",
		Timestamp:   1700000000,
	}

	_, err = core.HandleIncoming(ctx, msg)
	if err == nil {
		t.Fatal("HandleIncoming should fail with missing message_id")
	}

	valErr, ok := err.(*ValidationError)
	if !ok || valErr.Field != "message_id" {
		t.Errorf("Expected ValidationError for message_id, got: %v", err)
	}
}

func TestCore_HandleIncoming_MissingMethodForRequest(t *testing.T) {
	core := NewCore()
	ctx := context.Background()

	err := core.Start(ctx)
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer core.Stop(ctx)

	msg := &messaging.MessageEnvelope{
		MessageID:   "msg-004",
		TraceID:     "trace-004",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Timestamp:   1700000000,
	}

	_, err = core.HandleIncoming(ctx, msg)
	if err == nil {
		t.Fatal("HandleIncoming should fail with missing method for request")
	}

	valErr, ok := err.(*ValidationError)
	if !ok || valErr.Field != "method" {
		t.Errorf("Expected ValidationError for method, got: %v", err)
	}
}

func TestCore_HandleIncoming_MissingTopicForEvent(t *testing.T) {
	core := NewCore()
	ctx := context.Background()

	err := core.Start(ctx)
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer core.Stop(ctx)

	msg := &messaging.MessageEnvelope{
		MessageID:   "msg-005",
		TraceID:     "trace-005",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "event",
		Timestamp:   1700000000,
	}

	_, err = core.HandleIncoming(ctx, msg)
	if err == nil {
		t.Fatal("HandleIncoming should fail with missing topic for event")
	}

	valErr, ok := err.(*ValidationError)
	if !ok || valErr.Field != "topic" {
		t.Errorf("Expected ValidationError for topic, got: %v", err)
	}
}

func TestCore_HandleIncoming_UnknownMessageType(t *testing.T) {
	core := NewCore()
	ctx := context.Background()

	err := core.Start(ctx)
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer core.Stop(ctx)

	msg := &messaging.MessageEnvelope{
		MessageID:   "msg-006",
		TraceID:     "trace-006",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "unknown_type",
		Timestamp:   1700000000,
	}

	_, err = core.HandleIncoming(ctx, msg)
	if err == nil {
		t.Fatal("HandleIncoming should fail with unknown message type")
	}

	valErr, ok := err.(*ValidationError)
	if !ok || valErr.Field != "type" {
		t.Errorf("Expected ValidationError for type, got: %v", err)
	}
}

func TestCore_HandleIncoming_ValidHTTPMethodNormalized(t *testing.T) {
	core := NewCore()
	ctx := context.Background()

	err := core.Start(ctx)
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer core.Stop(ctx)

	// Lower-case input must pass validation and be normalized to upper case.
	// Delivery then fails (no healthy instances) — the assertion is on the
	// normalization side effect, not on delivery.
	msg := &messaging.MessageEnvelope{
		MessageID:   "msg-hm-001",
		TraceID:     "trace-hm-001",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "test",
		HTTPMethod:  "delete",
		Timestamp:   1700000000,
	}

	_, err = core.HandleIncoming(ctx, msg)
	if msg.HTTPMethod != "DELETE" {
		t.Errorf("HTTPMethod = %q, want normalized %q", msg.HTTPMethod, "DELETE")
	}
	if _, ok := err.(*ValidationError); ok {
		t.Errorf("valid http_method must not fail validation, got: %v", err)
	}
}

func TestCore_HandleIncoming_InvalidHTTPMethod(t *testing.T) {
	core := NewCore()
	ctx := context.Background()

	err := core.Start(ctx)
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer core.Stop(ctx)

	// Non-standard verbs are rejected against the whitelist.
	msg := &messaging.MessageEnvelope{
		MessageID:   "msg-hm-002",
		TraceID:     "trace-hm-002",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "test",
		HTTPMethod:  "FETCH",
		Timestamp:   1700000000,
	}

	_, err = core.HandleIncoming(ctx, msg)
	valErr, ok := err.(*ValidationError)
	if !ok || valErr.Field != "http_method" {
		t.Errorf("Expected ValidationError for http_method, got: %v", err)
	}
}

func TestCore_HandleIncoming_HTTPMethodOnEventRejected(t *testing.T) {
	core := NewCore()
	ctx := context.Background()

	err := core.Start(ctx)
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer core.Stop(ctx)

	// http_method is a request-only concept; events must leave it empty.
	msg := &messaging.MessageEnvelope{
		MessageID:   "msg-hm-003",
		TraceID:     "trace-hm-003",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "event",
		Topic:       "orders.created",
		HTTPMethod:  "POST",
		Timestamp:   1700000000,
	}

	_, err = core.HandleIncoming(ctx, msg)
	valErr, ok := err.(*ValidationError)
	if !ok || valErr.Field != "http_method" {
		t.Errorf("Expected ValidationError for http_method on event, got: %v", err)
	}
}

func TestCore_HandleIncoming_RequestAuthPassesValidation(t *testing.T) {
	core := NewCore()
	ctx := context.Background()

	err := core.Start(ctx)
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer core.Stop(ctx)

	// A caller-supplied per-destination key must pass validation unchanged;
	// delivery then fails (no healthy instances) — the assertion is on the
	// validation side, not on delivery.
	msg := &messaging.MessageEnvelope{
		MessageID:   "msg-auth-001",
		TraceID:     "trace-auth-001",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "test",
		Auth:        "per-service-key",
		Timestamp:   1700000000,
	}

	_, err = core.HandleIncoming(ctx, msg)
	if _, ok := err.(*ValidationError); ok {
		t.Errorf("caller-supplied auth must not fail validation, got: %v", err)
	}
	if msg.Auth != "per-service-key" {
		t.Errorf("Auth = %q, want it transited unchanged", msg.Auth)
	}
}

func TestCore_HandleIncoming_RequestMHAuthRejected(t *testing.T) {
	core := NewCore()
	ctx := context.Background()

	err := core.Start(ctx)
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer core.Stop(ctx)

	// Hub credentials must never be transited, even when set explicitly in
	// the request body. The error must not echo the credential value.
	msg := &messaging.MessageEnvelope{
		MessageID:   "msg-auth-002",
		TraceID:     "trace-auth-002",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "test",
		Auth:        "mh_svc_a_deadbeef",
		Timestamp:   1700000000,
	}

	_, err = core.HandleIncoming(ctx, msg)
	valErr, ok := err.(*ValidationError)
	if !ok || valErr.Field != "auth" {
		t.Fatalf("Expected ValidationError for auth, got: %v", err)
	}
	if strings.Contains(valErr.Error(), "mh_svc_a_deadbeef") {
		t.Error("validation error echoes the rejected credential value")
	}
}

func TestCore_HandleIncoming_HTTPMethodOnResponseRejected(t *testing.T) {
	core := NewCore()
	ctx := context.Background()

	err := core.Start(ctx)
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer core.Stop(ctx)

	// Responses mirror the event rule: the field must be empty.
	msg := &messaging.MessageEnvelope{
		MessageID:   "msg-hm-004",
		TraceID:     "trace-hm-004",
		Source:      "svc-b",
		Destination: "svc-a",
		Type:        "response",
		Method:      "test",
		HTTPMethod:  "GET",
		Timestamp:   1700000000,
	}

	_, err = core.HandleIncoming(ctx, msg)
	valErr, ok := err.(*ValidationError)
	if !ok || valErr.Field != "http_method" {
		t.Errorf("Expected ValidationError for http_method on response, got: %v", err)
	}
}
