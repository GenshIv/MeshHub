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
// admission), and the 200 body is a JSON array of response envelopes in
// request order. The single-envelope object form must remain untouched.

// newBatchTestServer mirrors newPubSubTestServer but allows overriding
// MaxBatchRequests (the over-limit test needs a small configured bound).
func newBatchTestServer(t *testing.T, coreInstance core.Core, maxBatchRequests int) *httptest.Server {
	t.Helper()
	config := DefaultServerConfig()
	config.MaxBatchRequests = maxBatchRequests
	server := NewServer(coreInstance, config, testLogger())

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/messages/request", server.handleMessageRequest)
	mux.HandleFunc("/v1/messages/response", server.handleMessageResponse)
	mux.HandleFunc("/v1/messages/poll", server.handlePollQueue)
	mux.HandleFunc("/v1/services/register", server.handleRegister)
	mux.HandleFunc("/v1/services/heartbeat", server.handleHeartbeat)
	mux.HandleFunc("/v1/services/unregister", server.handleUnregister)
	mux.HandleFunc("/v1/services/", server.handleServiceGet)
	mux.HandleFunc("/v1/services", server.handleServiceGet)

	return httptest.NewServer(mux)
}

// btSetup starts a core and a plain (no-auth) batch test server, and
// registers svc-b as a healthy destination with method "test".
func btSetup(t *testing.T) (core.Core, *httptest.Server) {
	t.Helper()
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("core start failed: %v", err)
	}

	ts := newBatchTestServer(t, coreInstance, DefaultMaxBatchRequests)

	regBody := `{"service_id":"svc-b","instance_id":"inst-b","name":"svc-b","methods":["test"]}`
	if status, body := jtPostJSON(t, ts.URL, "/v1/services/register", regBody, ""); status != http.StatusOK {
		t.Fatalf("svc-b registration failed: status %d, body %s", status, body)
	}
	hbBody := `{"service_id":"svc-b","instance_id":"inst-b","generation":1}`
	if status, body := jtPostJSON(t, ts.URL, "/v1/services/heartbeat", hbBody, ""); status != http.StatusOK {
		t.Fatalf("svc-b heartbeat failed: status %d, body %s", status, body)
	}

	return coreInstance, ts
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

// btPostBatchAsync posts a batch body in a goroutine and fails the test on an
// early non-2xx response. It returns a channel carrying the 200 body.
func btPostBatchAsync(t *testing.T, url, batchBody string) chan string {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url+"/v1/messages/request", strings.NewReader(batchBody))
	req.Header.Set("Content-Type", "application/json")
	outCh := make(chan string, 1)
	errCh := make(chan string, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			errCh <- "transport error: " + err.Error()
			return
		}
		defer resp.Body.Close()
		buf := new(bytes.Buffer)
		io.Copy(buf, resp.Body)
		if resp.StatusCode != http.StatusOK {
			errCh <- fmt.Sprintf("status %d: %s", resp.StatusCode, buf.String())
			return
		}
		outCh <- buf.String()
	}()
	select {
	case msg := <-errCh:
		t.Fatalf("batch POST failed before enqueue: %s", msg)
	case <-time.After(300 * time.Millisecond):
	}
	return outCh
}

// btWaitResult waits for the async batch POST to complete and fails the test
// if it errored or timed out.
func btWaitResult(t *testing.T, outCh chan string, timeout time.Duration) string {
	t.Helper()
	select {
	case body := <-outCh:
		return body
	case <-time.After(timeout):
		t.Fatalf("batch POST did not complete within %s", timeout)
		return ""
	}
}

// btPollDest fetches the next envelope for the given instance — from its
// event queue or from its poll-slot mailbox (the request path delivers
// directly to the mailbox, never to a queue).
func btPollDest(t *testing.T, url, serviceID, instanceID string) string {
	t.Helper()
	pollURL := fmt.Sprintf("%s/v1/messages/poll?service_id=%s&instance_id=%s&timeout=3s", url, serviceID, instanceID)
	pollReq, _ := http.NewRequest(http.MethodGet, pollURL, nil)
	resp, err := http.DefaultClient.Do(pollReq)
	if err != nil {
		t.Fatalf("%s/%s poll failed: %v", serviceID, instanceID, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		buf := new(bytes.Buffer)
		io.Copy(buf, resp.Body)
		t.Fatalf("%s/%s poll failed: status %d, body %s", serviceID, instanceID, resp.StatusCode, buf.String())
	}
	buf := new(bytes.Buffer)
	io.Copy(buf, resp.Body)
	return buf.String()
}

// btPoll fetches the next envelope for svc-b/inst-b.
func btPoll(t *testing.T, url string) string {
	t.Helper()
	return btPollDest(t, url, "svc-b", "inst-b")
}

// btRespond delivers a response for the given request so the blocked batch
// handler is released before the test server shuts down. bearer may be empty
// on plain (no-auth) test servers.
func btRespond(t *testing.T, url, parentID, traceID, bearer string) {
	t.Helper()
	respBody := fmt.Sprintf(`{"message_id":"resp-%s","parent_id":%q,"trace_id":%q,"source":"svc-b","destination":"svc-a","type":"response","method":"test","timestamp":1700000001,"payload":{}}`, parentID, parentID, traceID)
	if status, body := jtPostJSON(t, url, "/v1/messages/response", respBody, bearer); status != http.StatusOK {
		t.Fatalf("response for %s failed: status %d, body %s", parentID, status, body)
	}
}

// TestBatch_TwoRequestsRoundTrip verifies the happy path: a batch of two
// requests is delivered to the destination, and the 200 body is a JSON array
// of response envelopes in request order. The two legs target two distinct
// instances of svc-b: under mailbox(1) semantics a single destination
// generation holds at most one outstanding request, so a batch parallelizes
// across destinations, never against one destination's mailbox.
func TestBatch_TwoRequestsRoundTrip(t *testing.T) {
	coreInstance, ts := btSetup(t)
	defer btTeardown(t, coreInstance, ts)

	// Second instance of svc-b so the batch's two legs have distinct poll
	// slots (round-robin spreads the two routes across the instances).
	regBody := `{"service_id":"svc-b","instance_id":"inst-b2","name":"svc-b","methods":["test"]}`
	if status, body := jtPostJSON(t, ts.URL, "/v1/services/register", regBody, ""); status != http.StatusOK {
		t.Fatalf("inst-b2 registration failed: status %d, body %s", status, body)
	}
	hbBody := `{"service_id":"svc-b","instance_id":"inst-b2","generation":1}`
	if status, body := jtPostJSON(t, ts.URL, "/v1/services/heartbeat", hbBody, ""); status != http.StatusOK {
		t.Fatalf("inst-b2 heartbeat failed: status %d, body %s", status, body)
	}

	batch := "[" + btEnvelope("m-batch-1", "t-batch-1") + "," + btEnvelope("m-batch-2", "t-batch-2") + "]"
	outCh := btPostBatchAsync(t, ts.URL, batch)

	// Poll both instances (handoff order across parallel legs is
	// unspecified — match by message_id).
	var got []string
	for _, inst := range []string{"inst-b", "inst-b2"} {
		body := btPollDest(t, ts.URL, "svc-b", inst)
		if !strings.Contains(body, "m-batch-") {
			t.Fatalf("svc-b did not receive a batch envelope on %s; body: %s", inst, body)
		}
		got = append(got, body)
	}
	joined := strings.Join(got, " ")
	if !strings.Contains(joined, "m-batch-1") || !strings.Contains(joined, "m-batch-2") {
		t.Errorf("polled envelopes do not contain both batch requests; body: %s", joined)
	}

	// Respond in reverse order — the batch response must still preserve the
	// request order (results are indexed, not completion-ordered).
	btRespond(t, ts.URL, "m-batch-2", "t-batch-2", "")
	btRespond(t, ts.URL, "m-batch-1", "t-batch-1", "")

	result := btWaitResult(t, outCh, 5*time.Second)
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
}

// TestBatch_ObjectFormUnchanged verifies the single-envelope object body
// still works exactly as before (200 body is one response envelope object,
// not an array).
func TestBatch_ObjectFormUnchanged(t *testing.T) {
	coreInstance, ts := btSetup(t)
	defer btTeardown(t, coreInstance, ts)

	reqBody := btEnvelope("m-obj-1", "t-obj-1")
	outCh := btPostBatchAsync(t, ts.URL, reqBody)

	body := btPoll(t, ts.URL)
	if !strings.Contains(body, "m-obj-1") {
		t.Fatalf("svc-b did not receive the request envelope; body: %s", body)
	}

	btRespond(t, ts.URL, "m-obj-1", "t-obj-1", "")

	result := btWaitResult(t, outCh, 5*time.Second)
	trimmed := strings.TrimSpace(result)
	if strings.HasPrefix(trimmed, "[") {
		t.Errorf("object-form request returned an array body: %s", result)
	}
	if !strings.Contains(result, "resp-m-obj-1") {
		t.Errorf("object-form response missing: %s", result)
	}
}

// TestBatch_EmptyArrayRejected verifies an empty JSON array is a validation
// error with field "batch".
func TestBatch_EmptyArrayRejected(t *testing.T) {
	coreInstance, ts := btSetup(t)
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

// TestBatch_OneInvalidRejectsWhole verifies all-or-nothing admission: one
// invalid envelope fails the batch with 400 and nothing is enqueued.
func TestBatch_OneInvalidRejectsWhole(t *testing.T) {
	coreInstance, ts := btSetup(t)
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

	// All-or-nothing: a short poll must time out (queue empty), not return
	// the first envelope.
	pollURL := ts.URL + "/v1/messages/poll?service_id=svc-b&instance_id=inst-b&timeout=1s"
	pollReq, _ := http.NewRequest(http.MethodGet, pollURL, nil)
	resp, err := http.DefaultClient.Do(pollReq)
	if err != nil {
		t.Fatalf("poll failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		buf := new(bytes.Buffer)
		io.Copy(buf, resp.Body)
		t.Errorf("queue not empty after rejected batch; polled: %s", buf.String())
	}
}

// TestBatch_PerElementAuth verifies per-envelope auth stamping in a batch:
// an explicit "auth" is transited as-is, an empty one is stamped from the
// Authorization header — both within the same batch.
func TestBatch_PerElementAuth(t *testing.T) {
	ts := setupJWTTransitTest(t, auth.PhaseProtected, jwtTransitSecret)
	defer ts.close()

	apiKeyB := ts.issueCredential(t, "svc-b", "inst-b")
	apiKeyB2 := ts.issueCredential(t, "svc-b", "inst-b2")

	claimsA := `{"service_id":"svc-a","instance_id":"inst-a"}`
	jwtA := signJWTTransit(t, jwtTransitSecret, claimsA)
	if status := ts.registerInstance(t, "svc-a", "inst-a", jwtA); status != http.StatusOK {
		t.Fatalf("svc-a registration with JWT failed: status %d", status)
	}
	if status := ts.registerInstanceWithMethods(t, "svc-b", "inst-b", apiKeyB, []string{"test"}); status != http.StatusOK {
		t.Fatalf("svc-b registration failed: status %d", status)
	}
	jtHeartbeat(t, ts, "svc-b", "inst-b", apiKeyB)
	// Second instance of svc-b: under mailbox(1) semantics the batch's two
	// legs need distinct poll slots, so round-robin spreads them across the
	// two instances.
	if status := ts.registerInstanceWithMethods(t, "svc-b", "inst-b2", apiKeyB2, []string{"test"}); status != http.StatusOK {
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
	outCh := make(chan string, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			outCh <- "transport error: " + err.Error()
			return
		}
		defer resp.Body.Close()
		buf := new(bytes.Buffer)
		io.Copy(buf, resp.Body)
		if resp.StatusCode != http.StatusOK {
			outCh <- fmt.Sprintf("status %d: %s", resp.StatusCode, buf.String())
			return
		}
		outCh <- buf.String()
	}()

	// Poll both instances. Handoff order across parallel legs is not
	// deterministic, so collect by instance and match by message_id. Respond
	// before asserting so the blocked batch handler is always released before
	// ts.close().
	bodies := make(map[string]string, 2)
	for _, ik := range []struct{ inst, key string }{{"inst-b", apiKeyB}, {"inst-b2", apiKeyB2}} {
		pollURL := fmt.Sprintf("%s/v1/messages/poll?service_id=svc-b&instance_id=%s&timeout=3s", ts.url, ik.inst)
		pollReq, _ := http.NewRequest(http.MethodGet, pollURL, nil)
		pollReq.Header.Set("Authorization", "Bearer "+ik.key)
		resp, err := http.DefaultClient.Do(pollReq)
		if err != nil {
			t.Fatalf("svc-b/%s poll failed: %v", ik.inst, err)
		}
		body := new(bytes.Buffer)
		io.Copy(body, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("svc-b/%s poll failed: status %d, body %s", ik.inst, resp.StatusCode, body.String())
		}
		bodies[ik.inst] = body.String()
	}
	joined := bodies["inst-b"] + " " + bodies["inst-b2"]

	wants := []struct {
		messageID string
		traceID   string
		authPart  string
	}{
		{"m-auth-1", "t-auth-1", `"auth":"` + destKey + `"`},
		{"m-auth-2", "t-auth-2", `"auth":"` + jwtA + `"`},
	}
	for _, want := range wants {
		if !strings.Contains(joined, want.messageID) {
			t.Errorf("batch envelope %s was not delivered; bodies: %s", want.messageID, joined)
			continue
		}
		if !strings.Contains(joined, want.authPart) {
			t.Errorf("envelope %s does not carry %s; bodies: %s", want.messageID, want.authPart, joined)
		}
	}

	// Respond each message from the instance that received it: with auth
	// transit the response principal must match the pending request's
	// destination instance.
	responded := make(map[string]bool, len(wants))
	for _, ik := range []struct{ inst, key string }{{"inst-b", apiKeyB}, {"inst-b2", apiKeyB2}} {
		for _, want := range wants {
			if !responded[want.messageID] && strings.Contains(bodies[ik.inst], want.messageID) {
				btRespond(t, ts.url, want.messageID, want.traceID, ik.key)
				responded[want.messageID] = true
			}
		}
	}

	select {
	case msg := <-outCh:
		if strings.HasPrefix(msg, "status 4") || strings.HasPrefix(msg, "status 5") || strings.HasPrefix(msg, "transport") {
			t.Fatalf("batch POST failed: %s", msg)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("batch POST did not complete within 5s")
	}
}

// TestBatch_SourceMismatch verifies the principal check applies per
// envelope: a batch whose source does not match the authenticated principal
// is rejected with 403 source_mismatch before anything is enqueued.
func TestBatch_SourceMismatch(t *testing.T) {
	ts := setupJWTTransitTest(t, auth.PhaseProtected, jwtTransitSecret)
	defer ts.close()

	apiKeyB := ts.issueCredential(t, "svc-b", "inst-b")

	// Service A registers with a JWT claiming identity svc-a.
	claimsA := `{"service_id":"svc-a","instance_id":"inst-a"}`
	jwtA := signJWTTransit(t, jwtTransitSecret, claimsA)
	if status := ts.registerInstance(t, "svc-a", "inst-a", jwtA); status != http.StatusOK {
		t.Fatalf("svc-a registration failed: status %d", status)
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
