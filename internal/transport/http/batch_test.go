package http

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"meshhub/internal/auth"
	"meshhub/internal/core"
)

// These tests cover the batch form of POST /v1/messages/request: a JSON array
// body carries multiple request envelopes in one call (all-or-nothing
// validation/routing), and the 200 body is a JSON array of response envelopes
// in request order. Under the push model the batch is synchronous: each leg is
// a full push to its destination instance, answered inline, and the call
// returns only when every leg has an answer. The single-envelope object form
// must remain untouched.

// newBatchTestServer mirrors newPubSubTestServer but allows overriding
// MaxBatchRequests (the over-limit test needs a small configured bound).
func newBatchTestServer(t *testing.T, coreInstance core.Core, maxBatchRequests int) *httptest.Server {
	t.Helper()
	config := DefaultServerConfig()
	config.MaxBatchRequests = maxBatchRequests
	server := NewServer(coreInstance, config, testLogger())

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/messages/request", server.handleMessageRequest)
	mux.HandleFunc("/v1/messages/poll", server.handlePollQueue)
	mux.HandleFunc("/v1/services/register", server.handleRegister)
	mux.HandleFunc("/v1/services/heartbeat", server.handleHeartbeat)
	mux.HandleFunc("/v1/services/unregister", server.handleUnregister)
	mux.HandleFunc("/v1/services/", server.handleServiceGet)
	mux.HandleFunc("/v1/services", server.handleServiceGet)

	return httptest.NewServer(mux)
}

// btSetup starts a core and a plain (no-auth) batch test server, and
// registers svc-b as a healthy destination with method "test" and a live push
// responder address. It returns the core, the server and the responder.
func btSetup(t *testing.T) (core.Core, *httptest.Server, *pushTestResponder) {
	t.Helper()
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("core start failed: %v", err)
	}

	ts := newBatchTestServer(t, coreInstance, DefaultMaxBatchRequests)
	responder := newPushTestResponder(t)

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

func btTeardown(t *testing.T, coreInstance core.Core, ts *httptest.Server) {
	t.Helper()
	ts.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	coreInstance.Stop(ctx)
}

// btEnvelope builds a request envelope JSON targeting svc-b.
func btEnvelope(messageID, traceID string) string {
	return fmt.Sprintf(`{"message_id":%q,"trace_id":%q,"source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{}}`, messageID, traceID)
}

// btPostBatch posts a batch (or object) body synchronously and returns the
// status and body. Under the push model the call completes when every leg has
// been answered, so no async hand-off machinery is needed.
func btPostBatch(t *testing.T, url, body string) (int, string) {
	t.Helper()
	return jtPostJSON(t, url, "/v1/messages/request", body, "")
}

// TestBatch_TwoRequestsRoundTrip verifies the happy path: a batch of two
// requests is pushed to destination instances, and the 200 body is a JSON
// array of response envelopes in request order. The legs may complete in any
// order — the result array is index-based, not completion-based.
func TestBatch_TwoRequestsRoundTrip(t *testing.T) {
	coreInstance, ts, responder := btSetup(t)
	defer btTeardown(t, coreInstance, ts)

	// Second instance of svc-b so the batch's two legs spread across
	// instances (round-robin); both point at the same live responder.
	regBody := fmt.Sprintf(`{"service_id":"svc-b","instance_id":"inst-b2","name":"svc-b","address":%q,"methods":["test"]}`, responder.url)
	if status, body := jtPostJSON(t, ts.URL, "/v1/services/register", regBody, ""); status != http.StatusOK {
		t.Fatalf("inst-b2 registration failed: status %d, body %s", status, body)
	}
	hbBody := `{"service_id":"svc-b","instance_id":"inst-b2","generation":1}`
	if status, body := jtPostJSON(t, ts.URL, "/v1/services/heartbeat", hbBody, ""); status != http.StatusOK {
		t.Fatalf("inst-b2 heartbeat failed: status %d, body %s", status, body)
	}

	batch := "[" + btEnvelope("m-batch-1", "t-batch-1") + "," + btEnvelope("m-batch-2", "t-batch-2") + "]"
	status, result := btPostBatch(t, ts.URL, batch)
	if status != http.StatusOK {
		t.Fatalf("batch POST failed: status %d, body %s", status, result)
	}

	if !strings.HasPrefix(strings.TrimSpace(result), "[") {
		t.Fatalf("batch response body is not a JSON array: %s", result)
	}
	first := strings.Index(result, "m-batch-1")
	second := strings.Index(result, "m-batch-2")
	if first < 0 || second < 0 {
		t.Fatalf("batch response does not reference both requests: %s", result)
	}
	if first > second {
		t.Errorf("batch response order broken: m-batch-2 appears before m-batch-1 in %s", result)
	}

	// Both legs reached the destination.
	if responder.count() != 2 {
		t.Errorf("responder received %d envelopes, want 2", responder.count())
	}
	if _, ok := responder.findByMessageID("m-batch-1"); !ok {
		t.Errorf("m-batch-1 was not pushed to the destination")
	}
	if _, ok := responder.findByMessageID("m-batch-2"); !ok {
		t.Errorf("m-batch-2 was not pushed to the destination")
	}
}

// TestBatch_ObjectFormUnchanged verifies the single-envelope object body
// still works exactly as before (200 body is one response envelope object,
// not an array).
func TestBatch_ObjectFormUnchanged(t *testing.T) {
	coreInstance, ts, responder := btSetup(t)
	defer btTeardown(t, coreInstance, ts)

	reqBody := btEnvelope("m-obj-1", "t-obj-1")
	status, result := btPostBatch(t, ts.URL, reqBody)
	if status != http.StatusOK {
		t.Fatalf("object-form request failed: status %d, body %s", status, result)
	}
	trimmed := strings.TrimSpace(result)
	if strings.HasPrefix(trimmed, "[") {
		t.Errorf("object-form request returned an array body: %s", result)
	}
	if !strings.Contains(result, "resp-m-obj-1") {
		t.Errorf("object-form response missing: %s", result)
	}
	if responder.count() != 1 {
		t.Errorf("responder received %d envelopes, want 1", responder.count())
	}
}

// TestBatch_EmptyArrayRejected verifies an empty JSON array is a validation
// error with field "batch".
func TestBatch_EmptyArrayRejected(t *testing.T) {
	coreInstance, ts, _ := btSetup(t)
	defer btTeardown(t, coreInstance, ts)

	status, body := jtPostJSON(t, ts.URL, "/v1/messages/request", "[]", "")
	if status != http.StatusBadRequest {
		t.Fatalf("expected 400 for empty batch, got %d, body %s", status, body)
	}
	if !strings.Contains(body, `"error":"validation_error"`) || !strings.Contains(body, `"field":"batch"`) {
		t.Errorf("unexpected error contract for empty batch: %s", body)
	}
}

// TestBatch_OverLimitRejected verifies the configured batch bound: a batch
// larger than MaxBatchRequests is rejected with 400 batch_too_large.
func TestBatch_OverLimitRejected(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("core start failed: %v", err)
	}
	defer func() {
		coreInstance.Stop(ctx)
	}()

	ts := newBatchTestServer(t, coreInstance, 2)
	defer ts.Close()

	regBody := `{"service_id":"svc-b","instance_id":"inst-b","name":"svc-b","methods":["test"]}`
	if status, body := jtPostJSON(t, ts.URL, "/v1/services/register", regBody, ""); status != http.StatusOK {
		t.Fatalf("svc-b registration failed: status %d, body %s", status, body)
	}

	batch := "[" + btEnvelope("m-big-1", "t-1") + "," + btEnvelope("m-big-2", "t-2") + "," + btEnvelope("m-big-3", "t-3") + "]"
	status, body := jtPostJSON(t, ts.URL, "/v1/messages/request", batch, "")
	if status != http.StatusBadRequest {
		t.Fatalf("expected 400 for over-limit batch, got %d, body %s", status, body)
	}
	if !strings.Contains(body, `"error":"batch_too_large"`) {
		t.Errorf("expected batch_too_large error code, got: %s", body)
	}
}

// TestBatch_OneInvalidRejectsWhole verifies all-or-nothing validation: one
// invalid envelope fails the batch with 400 and nothing is pushed.
func TestBatch_OneInvalidRejectsWhole(t *testing.T) {
	coreInstance, ts, responder := btSetup(t)
	defer btTeardown(t, coreInstance, ts)

	// Second envelope is missing trace_id (invalid).
	invalid := `{"message_id":"m-bad-2","source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{}}`
	batch := "[" + btEnvelope("m-bad-1", "t-bad-1") + "," + invalid + "]"
	status, body := jtPostJSON(t, ts.URL, "/v1/messages/request", batch, "")
	if status != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid batch, got %d, body %s", status, body)
	}
	if !strings.Contains(body, `"field":"trace_id"`) {
		t.Errorf("expected trace_id validation error, got: %s", body)
	}

	// All-or-nothing: nothing was pushed to the destination.
	if n := responder.count(); n != 0 {
		t.Errorf("responder received %d envelopes after rejected batch, want 0", n)
	}
}

// TestBatch_PerElementAuth verifies per-envelope auth stamping in a batch:
// an explicit "auth" is transited as-is, an empty one is stamped from the
// Authorization header — both within the same batch. The captured push
// envelopes carry the auth each leg arrived with.
func TestBatch_PerElementAuth(t *testing.T) {
	ts := setupJWTTransitTest(t, auth.PhaseProtected, jwtTransitSecret)
	defer ts.close()
	responder := newPushTestResponder(t)

	apiKeyB := ts.issueCredential(t, "svc-b", "inst-b")
	apiKeyB2 := ts.issueCredential(t, "svc-b", "inst-b2")

	claimsA := `{"service_id":"svc-a","instance_id":"inst-a"}`
	jwtA := signJWTTransit(t, jwtTransitSecret, claimsA)
	if status := ts.registerInstance(t, "svc-a", "inst-a", jwtA); status != http.StatusOK {
		t.Fatalf("svc-a registration with JWT failed: status %d", status)
	}
	// Both destination instances point at the same live responder; round-robin
	// spreads the two legs across them, and the capture is matched by
	// message_id, so leg placement is not asserted.
	if status := ts.registerInstanceAt(t, "svc-b", "inst-b", apiKeyB, responder.url, []string{"test"}); status != http.StatusOK {
		t.Fatalf("svc-b registration failed: status %d", status)
	}
	jtHeartbeat(t, ts, "svc-b", "inst-b", apiKeyB)
	if status := ts.registerInstanceAt(t, "svc-b", "inst-b2", apiKeyB2, responder.url, []string{"test"}); status != http.StatusOK {
		t.Fatalf("svc-b inst-b2 registration failed: status %d", status)
	}
	jtHeartbeat(t, ts, "svc-b", "inst-b2", apiKeyB2)

	destKey := "per-service-key-in-batch"
	batch := "[" +
		fmt.Sprintf(`{"message_id":"m-auth-1","trace_id":"t-auth-1","source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{},"auth":%q}`, destKey) + "," +
		`{"message_id":"m-auth-2","trace_id":"t-auth-2","source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{}}` +
		"]"

	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/messages/request", strings.NewReader(batch))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+jwtA)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("batch request failed: %v", err)
	}
	defer resp.Body.Close()
	body := new(bytes.Buffer)
	io.Copy(body, resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("batch POST failed: status %d, body %s", resp.StatusCode, body.String())
	}

	wants := []struct {
		messageID string
		authPart  string
	}{
		{"m-auth-1", destKey},
		{"m-auth-2", jwtA},
	}
	for _, want := range wants {
		env, ok := responder.findByMessageID(want.messageID)
		if !ok {
			t.Errorf("batch envelope %s was not delivered", want.messageID)
			continue
		}
		if env.Auth != want.authPart {
			t.Errorf("envelope %s carries auth %q, want %q", want.messageID, env.Auth, want.authPart)
		}
	}
}

// TestBatch_SourceMismatch verifies the principal check applies per
// envelope: a batch whose source does not match the authenticated principal
// is rejected with 403 source_mismatch before anything is pushed.
func TestBatch_SourceMismatch(t *testing.T) {
	ts := setupJWTTransitTest(t, auth.PhaseProtected, jwtTransitSecret)
	defer ts.close()

	apiKeyB := ts.issueCredential(t, "svc-b", "inst-b")

	// Service A registers with a JWT claiming identity svc-a.
	claimsA := `{"service_id":"svc-a","instance_id":"inst-a"}`
	jwtA := signJWTTransit(t, jwtTransitSecret, claimsA)
	if status := ts.registerInstance(t, "svc-a", "inst-a", jwtA); status != http.StatusOK {
		t.Fatalf("svc-a registration with JWT failed: status %d", status)
	}
	if status := ts.registerInstanceWithMethods(t, "svc-b", "inst-b", apiKeyB, []string{"test"}); status != http.StatusOK {
		t.Fatalf("svc-b registration failed: status %d", status)
	}
	jtHeartbeat(t, ts, "svc-b", "inst-b", apiKeyB)

	// The batch claims a different source (svc-evil) than the principal.
	batch := "[" + fmt.Sprintf(`{"message_id":"m-src-1","trace_id":"t-src-1","source":"svc-evil","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{}}`) + "]"
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/messages/request", strings.NewReader(batch))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+jwtA)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("batch request failed: %v", err)
	}
	defer resp.Body.Close()
	body := new(bytes.Buffer)
	io.Copy(body, resp.Body)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for source mismatch, got %d, body %s", resp.StatusCode, body.String())
	}
	if !strings.Contains(body.String(), "source_mismatch") {
		t.Errorf("expected source_mismatch error code, got: %s", body.String())
	}
}
