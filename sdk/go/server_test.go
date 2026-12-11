package sdk

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// These tests cover PushHandler — the SDK server component a destination
// service mounts at PushPath to receive MeshHub pushes. The handler runs the
// application RequestHandler synchronously inside the push call and writes the
// response envelope as that call's HTTP response. Every assertion here is on
// the wire contract the hub relies on: the response shape, the error codes,
// and the guarantee that a handler error never leaks its text.

// doPush invokes handler directly with the given method/path/body and returns
// the recorder. ServeHTTP-in-test is the stand-in for a real push call: no
// network, no goroutines, the handler runs synchronously.
func doPush(t *testing.T, handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	return w
}

// validPushRequest is a request envelope in the exact wire form the hub pushes:
// hand-built so the test exercises PushHandler's own parsing, not the SDK's
// marshaller.
const validPushRequest = `{"message_id":"req-1","trace_id":"trace-1","source":"svc-a","destination":"svc-b","method":"ping","http_method":"POST","auth":"caller-key","type":"request","timestamp":1718000001,"payload":{"x":1}}`

// noopHandler is a handler that records nothing and answers with a fixed
// payload; used by the rejection tests that must prove the handler never runs.
func noopHandler(payload string) RequestHandler {
	return func(ctx context.Context, req *IncomingRequest) (RawMessage, error) {
		return RawMessage(payload), nil
	}
}

// TestPushHandler_Success verifies the happy path: a valid request envelope
// runs the handler and answers 200 with a response envelope echoing the
// request's correlation fields and carrying the handler's payload. The
// response carries no auth — auth is a request-path concept only.
func TestPushHandler_Success(t *testing.T) {
	var got *IncomingRequest
	handler := func(ctx context.Context, req *IncomingRequest) (RawMessage, error) {
		got = req
		return RawMessage(`{"result":42}`), nil
	}
	h := PushHandler("svc-b", handler)

	w := doPush(t, h, http.MethodPost, PushPath, validPushRequest)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body %s", w.Code, w.Body.String())
	}
	if ct := w.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}

	// The handler saw the decoded request, verbatim.
	if got == nil {
		t.Fatal("handler was not invoked")
	}
	if got.MessageID != "req-1" || got.TraceID != "trace-1" || got.Source != "svc-a" ||
		got.Destination != "svc-b" || got.Method != "ping" {
		t.Errorf("handler received %+v, want req-1/trace-1/svc-a/svc-b/ping", got)
	}
	if got.HTTPMethod != "POST" {
		t.Errorf("handler HTTPMethod = %q, want POST", got.HTTPMethod)
	}
	if got.Auth != "caller-key" {
		t.Errorf("handler Auth = %q, want caller-key", got.Auth)
	}
	if string(got.Payload) != `{"x":1}` {
		t.Errorf("handler payload = %s, want {\"x\":1}", got.Payload)
	}

	// The response envelope echoes correlation and carries the handler payload.
	resp, err := parseEnvelope(w.Body.Bytes())
	if err != nil {
		t.Fatalf("parse response envelope: %v (body %s)", err, w.Body.String())
	}
	if resp.Type != TypeResponse {
		t.Errorf("response type = %q, want %q", resp.Type, TypeResponse)
	}
	if resp.ParentID != "req-1" {
		t.Errorf("response parent_id = %q, want req-1 (the request's message_id)", resp.ParentID)
	}
	if resp.TraceID != "trace-1" {
		t.Errorf("response trace_id = %q, want trace-1", resp.TraceID)
	}
	if resp.Source != "svc-b" {
		t.Errorf("response source = %q, want svc-b (the service ID)", resp.Source)
	}
	if resp.Destination != "svc-a" {
		t.Errorf("response destination = %q, want svc-a (the request's source)", resp.Destination)
	}
	if resp.Method != "ping" {
		t.Errorf("response method = %q, want ping", resp.Method)
	}
	if resp.MessageID == "" {
		t.Error("response message_id is empty; each response needs a unique ID")
	}
	if resp.Auth != "" {
		t.Errorf("response carries auth %q; the response path must not carry auth", resp.Auth)
	}
	if string(resp.Payload) != `{"result":42}` {
		t.Errorf("response payload = %s, want {\"result\":42}", resp.Payload)
	}
}

// TestPushHandler_HandlerError verifies that a handler error fails the
// exchange with 500 and never transmits the error text — it may carry
// sensitive material, and the hub maps any non-2xx to a delivery failure
// regardless of the body.
func TestPushHandler_HandlerError(t *testing.T) {
	const secret = "db-password=hunter2"
	handler := func(ctx context.Context, req *IncomingRequest) (RawMessage, error) {
		return nil, errors.New("connection failed: " + secret)
	}
	h := PushHandler("svc-b", handler)

	w := doPush(t, h, http.MethodPost, PushPath, validPushRequest)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", w.Code)
	}
	body := w.Body.String()
	if !strings.Contains(body, "handler_error") {
		t.Errorf("error body = %s, want code handler_error", body)
	}
	for _, leak := range []string{secret, "hunter2", "connection failed"} {
		if strings.Contains(body, leak) {
			t.Errorf("error body leaks the handler error text (%q): %s", leak, body)
		}
	}
}

// TestPushHandler_MethodNotAllowed verifies a non-POST push is rejected with
// 405 before the body is read and the handler runs.
func TestPushHandler_MethodNotAllowed(t *testing.T) {
	called := false
	handler := func(ctx context.Context, req *IncomingRequest) (RawMessage, error) {
		called = true
		return nil, nil
	}
	h := PushHandler("svc-b", handler)

	w := doPush(t, h, http.MethodGet, PushPath, "")
	if w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", w.Code)
	}
	if !strings.Contains(w.Body.String(), "method_not_allowed") {
		t.Errorf("error body = %s, want code method_not_allowed", w.Body.String())
	}
	if called {
		t.Error("handler ran for a non-POST request")
	}
}

// TestPushHandler_InvalidJSON verifies a malformed envelope is rejected with
// 400 invalid_json.
func TestPushHandler_InvalidJSON(t *testing.T) {
	h := PushHandler("svc-b", noopHandler(`{}`))

	w := doPush(t, h, http.MethodPost, PushPath, `{"message_id":`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
	if !strings.Contains(w.Body.String(), "invalid_json") {
		t.Errorf("error body = %s, want code invalid_json", w.Body.String())
	}
}

// TestPushHandler_NonRequestTypeRejected verifies a well-formed envelope that
// is not a request is rejected with 400 validation_error — the push path
// carries requests only; a response or event pushed here is a contract
// violation.
func TestPushHandler_NonRequestTypeRejected(t *testing.T) {
	ran := false
	handler := func(ctx context.Context, req *IncomingRequest) (RawMessage, error) {
		ran = true
		return nil, nil
	}
	h := PushHandler("svc-b", handler)

	body := `{"message_id":"x","trace_id":"t","source":"svc-a","destination":"svc-b","type":"response","timestamp":1,"payload":{}}`
	w := doPush(t, h, http.MethodPost, PushPath, body)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
	if !strings.Contains(w.Body.String(), "validation_error") {
		t.Errorf("error body = %s, want code validation_error", w.Body.String())
	}
	if ran {
		t.Error("handler ran for a non-request envelope")
	}
}

// TestPushHandler_BodyTooLarge verifies an oversized push body is rejected
// with 413 before the handler runs. The read limit is a hygiene bound, so the
// body only has to exceed it — it is never parsed.
func TestPushHandler_BodyTooLarge(t *testing.T) {
	ran := false
	handler := func(ctx context.Context, req *IncomingRequest) (RawMessage, error) {
		ran = true
		return nil, nil
	}
	h := PushHandler("svc-b", handler)

	// One byte past the handler's read limit.
	big := strings.Repeat("a", maxPushBodyBytes+1)
	w := doPush(t, h, http.MethodPost, PushPath, big)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", w.Code)
	}
	if !strings.Contains(w.Body.String(), "request_entity_too_large") {
		t.Errorf("error body = %s, want code request_entity_too_large", w.Body.String())
	}
	if ran {
		t.Error("handler ran for an oversized body")
	}
}

// TestPushHandler_ConstructionGuards verifies the constructor rejects an empty
// service ID and a nil handler. Both are programming errors, checked once at
// construction (panic), not per request.
func TestPushHandler_ConstructionGuards(t *testing.T) {
	handler := noopHandler(`{}`)
	if !didPanic(func() { PushHandler("", handler) }) {
		t.Error("PushHandler with empty service ID did not panic")
	}
	if !didPanic(func() { PushHandler("svc-b", nil) }) {
		t.Error("PushHandler with nil handler did not panic")
	}
}

// didPanic reports whether f panicked.
func didPanic(f func()) (panicked bool) {
	defer func() {
		if recover() != nil {
			panicked = true
		}
	}()
	f()
	return
}
