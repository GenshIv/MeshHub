package http

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"meshhub/internal/core"
)

// These tests cover the envelope's optional http_method transit field: the
// hub validates it (whitelist, normalized to upper case) and transits it
// unchanged to the destination. The hub never executes the HTTP request
// itself — interpretation is the destination's job. Under the push model the
// request is delivered to a live push responder, which captures the exact
// envelope that arrived.

// hmSetup starts a core and a plain (no-auth) test server, registers the
// destination svc-b as healthy with a live push responder address, and
// returns the server and the responder.
func hmSetup(t *testing.T) (core.Core, *httptest.Server, *pushTestResponder) {
	t.Helper()
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("core start failed: %v", err)
	}

	ts := newPubSubTestServer(t, coreInstance)
	responder := newPushTestResponder(t)

	// Register the destination with the live responder address and heartbeat
	// it so routing can push to it.
	regBody := fmt.Sprintf(`{"service_id":"svc-b","instance_id":"inst-b","name":"svc-b","address":%q,"methods":["test"]}`, responder.url)
	if status, body := jtPostJSON(t, ts.URL, "/v1/services/register", regBody, ""); status != http.StatusOK {
		t.Fatalf("svc-b registration failed: status %d, body %s", status, body)
	}
	hbBody := `{"service_id":"svc-b","instance_id":"inst-b","generation":1}`
	if status, body := jtPostJSON(t, ts.URL, "/v1/services/heartbeat", hbBody, ""); status != http.StatusOK {
		t.Fatalf("svc-b heartbeat failed: status %d, body %s", status, body)
	}

	return coreInstance, ts, responder
}

// hmTeardown stops the core and closes the test server.
func hmTeardown(t *testing.T, coreInstance core.Core, ts *httptest.Server) {
	t.Helper()
	ts.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	coreInstance.Stop(ctx)
}

// TestHTTPMethodTransit_RequestCarriesMethodToDestination verifies the happy
// path: a request declaring http_method "post" (lower case) is pushed to the
// destination normalized to upper case.
func TestHTTPMethodTransit_RequestCarriesMethodToDestination(t *testing.T) {
	coreInstance, ts, responder := hmSetup(t)
	defer hmTeardown(t, coreInstance, ts)

	reqBody := `{"message_id":"msg-hm-001","trace_id":"trace-hm","source":"svc-a","destination":"svc-b","type":"request","method":"test","http_method":"post","timestamp":1700000000,"payload":{}}`
	status, body := jtPostJSON(t, ts.URL, "/v1/messages/request", reqBody, "")
	if status != http.StatusOK {
		t.Fatalf("request POST failed: status %d, body %s", status, body)
	}

	env, ok := responder.findByMessageID("msg-hm-001")
	if !ok {
		t.Fatalf("svc-b did not receive the request envelope (responder got %d envelopes)", responder.count())
	}
	if env.HTTPMethod != "POST" {
		t.Errorf("pushed envelope carries http_method %q, want normalized %q", env.HTTPMethod, "POST")
	}
}

// TestHTTPMethodTransit_InvalidMethodRejected verifies that a non-standard
// verb is rejected with the canonical validation error before anything is
// pushed.
func TestHTTPMethodTransit_InvalidMethodRejected(t *testing.T) {
	coreInstance, ts, responder := hmSetup(t)
	defer hmTeardown(t, coreInstance, ts)

	reqBody := `{"message_id":"msg-hm-002","trace_id":"trace-hm","source":"svc-a","destination":"svc-b","type":"request","method":"test","http_method":"FETCH","timestamp":1700000000,"payload":{}}`
	status, body := jtPostJSON(t, ts.URL, "/v1/messages/request", reqBody, "")
	if status != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid http_method, got %d, body %s", status, body)
	}
	if !strings.Contains(body, `"error":"validation_error"`) || !strings.Contains(body, `"field":"http_method"`) {
		t.Errorf("unexpected error contract for invalid http_method: %s", body)
	}
	if n := responder.count(); n != 0 {
		t.Errorf("responder received %d envelopes after rejected request, want 0", n)
	}
}

// TestHTTPMethodTransit_EmptyFieldUnchanged verifies backward compatibility:
// without http_method the standard path is untouched and the field is
// omitted from the pushed envelope.
func TestHTTPMethodTransit_EmptyFieldUnchanged(t *testing.T) {
	coreInstance, ts, responder := hmSetup(t)
	defer hmTeardown(t, coreInstance, ts)

	reqBody := `{"message_id":"msg-hm-003","trace_id":"trace-hm","source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{}}`
	status, body := jtPostJSON(t, ts.URL, "/v1/messages/request", reqBody, "")
	if status != http.StatusOK {
		t.Fatalf("request POST failed: status %d, body %s", status, body)
	}

	env, ok := responder.findByMessageID("msg-hm-003")
	if !ok {
		t.Fatalf("svc-b did not receive the request envelope (responder got %d envelopes)", responder.count())
	}
	if env.HTTPMethod != "" {
		t.Errorf("pushed envelope carries http_method %q, want empty", env.HTTPMethod)
	}
	// Wire form: the empty field must be omitted (omitempty).
	wire, err := env.MarshalEnvelope()
	if err != nil {
		t.Fatalf("marshal captured envelope: %v", err)
	}
	if strings.Contains(string(wire), "http_method") {
		t.Errorf("empty http_method must be omitted from the pushed envelope; wire: %s", wire)
	}
}
