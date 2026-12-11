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

	sj "github.com/GenshIv/silentjson/v2"

	"meshhub/internal/core"
	"meshhub/internal/logging"
	"meshhub/internal/observability"
)

// waitFor polls cond until it returns true or the timeout elapses, failing the
// test with a message naming the condition. The sink is delivered asynchronously,
// on the logger's drain goroutine, so delivery must be awaited.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// newObservabilityTestServer mirrors newBufferTestServer but injects the
// processor-wired logger — the same construction main.go uses at startup.
func newObservabilityTestServer(t *testing.T, coreInstance core.Core, buf *bytes.Buffer, p *observability.Processor) *httptest.Server {
	t.Helper()
	config := DefaultServerConfig()
	logger := logging.New(buf, logging.LevelInfo)
	logger.SetSink(p.Add)
	server := NewServer(coreInstance, config, logger)

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/messages/request", server.handleMessageRequest)
	mux.HandleFunc("/v1/messages/poll", server.handlePollQueue)
	mux.HandleFunc("/health", server.handleHealth)

	return httptest.NewServer(mux)
}

// TestObservability_ReceivesRealRuntimeRecords proves that records produced by
// MeshHub through the real HTTP path — the same construction main.go uses —
// reach the observability processor, and that existing log output is intact.
func TestObservability_ReceivesRealRuntimeRecords(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	buf := &bytes.Buffer{}
	processor := observability.NewProcessor(0)
	server := newObservabilityTestServer(t, coreInstance, buf, processor)
	defer server.Close()

	// Drive real traffic: one request, one poll, and a health check.
	body := `{
		"message_id": "msg-obs-001",
		"trace_id": "trace-obs-001",
		"source": "svc-a",
		"destination": "svc-b",
		"type": "request",
		"method": "calculate",
		"timestamp": 1700000000,
		"payload": {"x": 10}
	}`
	req, err := http.NewRequest("POST", server.URL+"/v1/messages/request", strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do failed: %v", err)
	}
	resp.Body.Close()
	// Unregistered destination surfaces as a typed 404 not_found (E-1 fixed).
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 (no service registered), got %d", resp.StatusCode)
	}

	pollResp, err := http.Get(server.URL + "/v1/messages/poll?service_id=svc-a&instance_id=inst-a")
	if err != nil {
		t.Fatalf("poll GET failed: %v", err)
	}
	pollResp.Body.Close()
	if pollResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 (instance not registered), got %d", pollResp.StatusCode)
	}

	healthResp, err := http.Get(server.URL + "/health")
	if err != nil {
		t.Fatalf("health GET failed: %v", err)
	}
	healthResp.Body.Close()
	if healthResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /health, got %d", healthResp.StatusCode)
	}

	// Existing log output must still be intact: the server emitted records
	// through the real path, so the buffer holds them.
	if buf.Len() == 0 {
		t.Fatal("expected log output from the real server path, got none")
	}
	buffered := parseBufferedRecords(t, buf.String())
	if len(buffered) == 0 {
		t.Fatal("expected parsed records from the real server path, got none")
	}

	// The sink is delivered asynchronously; wait for the processor to observe
	// the same records, one entry per emitted record — no duplication, no loss.
	waitFor(t, "processor delivery of all emitted lines", func() bool {
		return processor.Len() == len(buffered)
	})
	if processor.Len() != len(buffered) {
		t.Fatalf("processor retained %d records, want %d (one per emitted line)", processor.Len(), len(buffered))
	}
	if processor.Dropped() != 0 {
		t.Errorf("dropped %d records, want 0 at this volume", processor.Dropped())
	}

	// The real request record must carry the caller-supplied identifiers.
	var httpReq *logging.LogRecord
	for _, rec := range processor.Events() {
		if rec.Event == "http.request" {
			recCopy := rec
			httpReq = &recCopy
			break
		}
	}
	if httpReq == nil {
		t.Fatal("processor has no http.request record from the real HTTP path")
	}
	if httpReq.Method != "POST" || httpReq.Path != "/v1/messages/request" ||
		httpReq.TraceID != "trace-obs-001" || httpReq.Status != http.StatusNotFound {
		t.Errorf("http.request record mismatch: %+v", httpReq)
	}
	if httpReq.Timestamp == 0 || httpReq.Level != "info" {
		t.Errorf("http.request record not finalized: %+v", httpReq)
	}

	// The poll record must be present with the caller-supplied identity.
	var poll *logging.LogRecord
	for _, rec := range processor.Events() {
		if rec.Event == "http.poll" {
			recCopy := rec
			poll = &recCopy
			break
		}
	}
	if poll == nil {
		t.Fatal("processor has no http.poll record from the real HTTP path")
	}
	if poll.ServiceID != "svc-a" || poll.InstanceID != "inst-a" {
		t.Errorf("http.poll record mismatch: %+v", poll)
	}

	// Cross-check: the processor's events correspond 1:1 to the buffered lines.
	pEvents := processor.Events()
	if len(pEvents) != len(buffered) {
		t.Fatalf("processor events %d, buffer lines %d", len(pEvents), len(buffered))
	}
}

// newChainLoggingTestServer registers the full communication route set —
// register, heartbeat, request, response, poll — with the processor-wired
// logger: the minimal surface a real request chain needs.
func newChainLoggingTestServer(t *testing.T, coreInstance core.Core, buf *bytes.Buffer, p *observability.Processor) *httptest.Server {
	t.Helper()
	config := DefaultServerConfig()
	logger := logging.New(buf, logging.LevelInfo)
	logger.SetSink(p.Add)
	server := NewServer(coreInstance, config, logger)

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/services/register", server.handleRegister)
	mux.HandleFunc("/v1/services/heartbeat", server.handleHeartbeat)
	mux.HandleFunc("/v1/messages/request", server.handleMessageRequest)
	mux.HandleFunc("/v1/messages/poll", server.handlePollQueue)

	return httptest.NewServer(mux)
}

// bringHealthy registers a service instance (with the methods it serves and an
// optional push address) and heartbeats it with the assigned generation,
// bringing it to the healthy state the method router and the push path require.
// An empty address registers a sender-only instance with no push target.
func bringHealthy(t *testing.T, baseURL, serviceID, instanceID, address string, methods ...string) {
	t.Helper()
	methodsJSON := "[]"
	if len(methods) > 0 {
		quoted := make([]string, len(methods))
		for i, m := range methods {
			quoted[i] = fmt.Sprintf("%q", m)
		}
		methodsJSON = "[" + strings.Join(quoted, ",") + "]"
	}
	regBody := fmt.Sprintf(`{"service_id":%q,"instance_id":%q,"methods":%s}`, serviceID, instanceID, methodsJSON)
	if address != "" {
		regBody = fmt.Sprintf(`{"service_id":%q,"instance_id":%q,"address":%q,"methods":%s}`, serviceID, instanceID, address, methodsJSON)
	}
	regResp, err := http.Post(baseURL+"/v1/services/register", "application/json", strings.NewReader(regBody))
	if err != nil {
		t.Fatalf("register %s/%s failed: %v", serviceID, instanceID, err)
	}
	defer regResp.Body.Close()
	body, _ := io.ReadAll(regResp.Body)
	if regResp.StatusCode != http.StatusOK {
		t.Fatalf("register %s/%s: status %d, body %s", serviceID, instanceID, regResp.StatusCode, body)
	}
	var reg RegistrationResponse
	if err := sj.ParseObject(body, registrationResponseRegistry, reqPtr(&reg)); err != nil {
		t.Fatalf("parse register response: %v", err)
	}
	if reg.Generation == 0 {
		t.Fatalf("register %s/%s returned no generation", serviceID, instanceID)
	}
	hbBody := fmt.Sprintf(`{"service_id":%q,"instance_id":%q,"generation":%d}`, serviceID, instanceID, reg.Generation)
	hbResp, err := http.Post(baseURL+"/v1/services/heartbeat", "application/json", strings.NewReader(hbBody))
	if err != nil {
		t.Fatalf("heartbeat %s/%s failed: %v", serviceID, instanceID, err)
	}
	defer hbResp.Body.Close()
	hbBodyBytes, _ := io.ReadAll(hbResp.Body)
	if hbResp.StatusCode != http.StatusOK {
		t.Fatalf("heartbeat %s/%s: status %d, body %s", serviceID, instanceID, hbResp.StatusCode, hbBodyBytes)
	}
}

// TestObservability_ChainLoggingThroughRealTransport models correct TraceID
// semantics end-to-end through the real HTTP path under the push model:
//
//   - one request cycle carries one unique TraceID. The cycle is a single
//     synchronous exchange: the sender's POST is pushed to the destination and
//     answered inline, so the transport logs exactly one http.request record
//     for the cycle, carrying that TraceID (there is no separate poll or
//     response leg to log — the response returns on the request's own call);
//   - after the cycle completes the service forgets the ID: the next
//     independent request gets its own new TraceID and is never merged into
//     the previous trace's group.
//
// MeshHub does not enforce TraceID uniqueness — that is logic inside each
// microservice — so the test only verifies what the transport logs for a
// correctly behaved client.
func TestObservability_ChainLoggingThroughRealTransport(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	buf := &bytes.Buffer{}
	processor := observability.NewProcessor(0)
	server := newChainLoggingTestServer(t, coreInstance, buf, processor)
	defer server.Close()

	// svc-b must be a live push target: the request from svc-a is pushed to
	// its registered address, so it points at a real responder that answers
	// inline. svc-a is only a sender and needs no address.
	responder := newPushTestResponder(t)
	bringHealthy(t, server.URL, "svc-a", "inst-a", "", "calculate")
	bringHealthy(t, server.URL, "svc-b", "inst-b", responder.url, "calculate")

	client := &http.Client{Timeout: 15 * time.Second}
	// runCycle drives one complete request cycle: svc-a sends a request
	// carrying the given TraceID; the hub pushes it to svc-b's responder and
	// returns the inline answer on the same call. Under the push model there
	// is no separate poll or response leg — one synchronous POST, one answer.
	runCycle := func(traceID, messageID string) {
		t.Helper()
		requestBody := fmt.Sprintf(
			`{"message_id":%q,"trace_id":%q,"source":"svc-a","destination":"svc-b","type":"request","method":"calculate","timestamp":%d,"payload":{"x":1}}`,
			messageID, traceID, time.Now().UnixMilli())
		resp, err := client.Post(server.URL+"/v1/messages/request", "application/json", strings.NewReader(requestBody))
		if err != nil {
			t.Fatalf("request cycle %s: POST failed: %v", traceID, err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("request cycle %s: status %d, want 200, body %s", traceID, resp.StatusCode, body)
		}
	}

	// Cycle 1: one request, one unique TraceID for the whole cycle.
	runCycle("trace-chain-1", "msg-chain-1")
	// Cycle 2: an independent request — svc-a has forgotten trace-chain-1, so
	// it carries its own new TraceID and must never merge into chain-1's group.
	runCycle("trace-independent-1", "msg-independent-1")

	// The sink is asynchronous; wait for both cycles' records to arrive. Each
	// cycle logs exactly one http.request record under the push model.
	waitFor(t, "one http.request record per cycle in the processor", func() bool {
		return len(processor.ByTrace("trace-chain-1")) == 1 &&
			len(processor.ByTrace("trace-independent-1")) == 1
	})

	// Every record of a cycle carries that cycle's TraceID, and the logged set
	// is exactly {http.request} — under the push model the whole exchange is
	// one synchronous call, so it is one record, not a request/poll/response
	// chain.
	for _, traceID := range []string{"trace-chain-1", "trace-independent-1"} {
		recs := processor.ByTrace(traceID)
		if len(recs) != 1 {
			t.Fatalf("ByTrace(%s) = %d records, want 1", traceID, len(recs))
		}
		events := map[string]bool{}
		for _, rec := range recs {
			if rec.TraceID != traceID {
				t.Errorf("record %s carries trace %q, want %q", rec.Event, rec.TraceID, traceID)
			}
			events[rec.Event] = true
		}
		if len(events) != 1 || !events["http.request"] {
			t.Errorf("ByTrace(%s) events = %v, want {http.request}", traceID, events)
		}
	}

	// Independent requests never share a TraceID: each forms its own trace
	// group of exactly one admitted exchange.
	view := processor.Behavior()
	if view.Exchanges != 2 {
		t.Errorf("behavior exchanges = %d, want 2 (one per independent request)", view.Exchanges)
	}
	if len(view.Traces) != 2 {
		t.Fatalf("behavior traces = %d, want 2 (chain-1 and the independent request, never merged)", len(view.Traces))
	}
	for _, tr := range view.Traces {
		if tr.Records != 1 {
			t.Errorf("trace %s records = %d, want 1 (each independent request is its own trace)", tr.TraceID, tr.Records)
		}
	}
	// Direction svc-a → svc-b: two exchanges, split across two separate traces.
	if len(view.ByDirection) != 1 {
		t.Fatalf("directions = %d, want 1 (svc-a → svc-b only)", len(view.ByDirection))
	}
	dir := view.ByDirection[0]
	if dir.Source != "svc-a" || dir.Destination != "svc-b" || dir.Total != 2 {
		t.Errorf("direction svc-a→svc-b = %+v, want svc-a→svc-b Total 2", dir)
	}
}
