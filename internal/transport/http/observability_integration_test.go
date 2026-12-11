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
	mux.HandleFunc("/v1/messages/response", server.handleMessageResponse)
	mux.HandleFunc("/v1/messages/poll", server.handlePollQueue)

	return httptest.NewServer(mux)
}

// bringHealthy registers a service instance (with the methods it serves) and
// heartbeats it with the assigned generation, bringing it to the healthy state
// the poll handler and the method router require.
func bringHealthy(t *testing.T, baseURL, serviceID, instanceID string, methods ...string) {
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
// semantics end-to-end through the real HTTP path:
//
//   - one request cycle carries one unique TraceID, and every record logged
//     for that cycle (request, poll, response) carries that same ID;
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

	// Both endpoints must be registered and healthy before a chain can flow;
	// svc-b must serve the "calculate" method the request targets.
	bringHealthy(t, server.URL, "svc-a", "inst-a", "calculate")
	bringHealthy(t, server.URL, "svc-b", "inst-b", "calculate")

	// runCycle drives one complete request cycle: svc-a sends a request
	// carrying the given TraceID; svc-b polls (the delivered message carries
	// the ID) and posts the response back; the blocking request POST completes
	// with the delivered response. The request POST is cancellable so a
	// failure path can unblock the handler before the server closes —
	// otherwise server.Close would wait for a request that can never complete.
	client := &http.Client{Timeout: 15 * time.Second}
	runCycle := func(traceID, messageID string) {
		t.Helper()
		requestBody := fmt.Sprintf(
			`{"message_id":%q,"trace_id":%q,"source":"svc-a","destination":"svc-b","type":"request","method":"calculate","timestamp":%d,"payload":{"x":1}}`,
			messageID, traceID, time.Now().UnixMilli())
		reqCtx, reqCancel := context.WithCancel(context.Background())
		defer reqCancel()
		type result struct {
			status int
			err    error
		}
		done := make(chan result, 1)
		go func() {
			req, err := http.NewRequestWithContext(reqCtx, "POST", server.URL+"/v1/messages/request", strings.NewReader(requestBody))
			if err != nil {
				done <- result{err: err}
				return
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				done <- result{err: err}
				return
			}
			defer resp.Body.Close()
			io.Copy(io.Discard, resp.Body)
			done <- result{status: resp.StatusCode}
		}()

		// svc-b polls for the delivered message. Since the T-1 fix (2026-12-05)
		// MeshHub's instance queue wakes blocked waiters on enqueue, so a
		// single poll normally retrieves the message. The retrying short-poll
		// loop is kept anyway: a real client must tolerate 408s regardless,
		// and this test should not depend on the wakeup mechanism.
		deadline := time.Now().Add(5 * time.Second)
		for {
			pollResp, err := client.Get(server.URL + "/v1/messages/poll?service_id=svc-b&instance_id=inst-b&timeout=150ms")
			if err != nil {
				reqCancel()
				t.Fatalf("poll failed: %v", err)
			}
			pollBody, _ := io.ReadAll(pollResp.Body)
			pollResp.Body.Close()
			if pollResp.StatusCode == http.StatusOK {
				break
			}
			if pollResp.StatusCode != http.StatusRequestTimeout {
				reqCancel()
				select {
				case res := <-done:
					t.Fatalf("poll: status %d, body %s (request POST already finished: status %d, err %v)", pollResp.StatusCode, pollBody, res.status, res.err)
				default:
					t.Fatalf("poll: status %d, body %s (request POST still in flight)", pollResp.StatusCode, pollBody)
				}
			}
			if time.Now().After(deadline) {
				reqCancel()
				select {
				case res := <-done:
					t.Fatalf("message for %s never delivered to poll within 5s (request POST: status %d, err %v)", traceID, res.status, res.err)
				default:
					t.Fatalf("message for %s never delivered to poll within 5s (request POST still in flight)", traceID)
				}
			}
		}

		// svc-b posts the response back: same TraceID, parent = the request's
		// message ID, swapped source/destination, same method.
		responseBody := fmt.Sprintf(
			`{"message_id":%q,"parent_id":%q,"trace_id":%q,"source":"svc-b","destination":"svc-a","type":"response","method":"calculate","timestamp":%d,"payload":{}}`,
			"resp-"+messageID, messageID, traceID, time.Now().UnixMilli())
		respReq, err := http.NewRequest("POST", server.URL+"/v1/messages/response", strings.NewReader(responseBody))
		if err != nil {
			reqCancel()
			t.Fatalf("response request build failed: %v", err)
		}
		respReq.Header.Set("Content-Type", "application/json")
		respResp, err := client.Do(respReq)
		if err != nil {
			reqCancel()
			t.Fatalf("response POST failed: %v", err)
		}
		respBody, _ := io.ReadAll(respResp.Body)
		respResp.Body.Close()
		if respResp.StatusCode != http.StatusOK {
			reqCancel()
			t.Fatalf("response POST: status %d, body %s", respResp.StatusCode, respBody)
		}

		select {
		case res := <-done:
			if res.err != nil {
				reqCancel()
				t.Fatalf("request cycle %s: %v", traceID, res.err)
			}
			if res.status != http.StatusOK {
				reqCancel()
				t.Fatalf("request cycle %s: status %d, want 200", traceID, res.status)
			}
		case <-time.After(5 * time.Second):
			reqCancel()
			t.Fatalf("request cycle %s did not complete", traceID)
		}
	}

	// Cycle 1: one request, one unique TraceID for the whole cycle.
	runCycle("trace-chain-1", "msg-chain-1")
	// Cycle 2: an independent request — svc-a has forgotten trace-chain-1, so
	// it carries its own new TraceID and must never merge into chain-1's group.
	runCycle("trace-independent-1", "msg-independent-1")

	// The sink is asynchronous; wait for both cycles' records to arrive.
	waitFor(t, "3 records per cycle in the processor", func() bool {
		return len(processor.ByTrace("trace-chain-1")) == 3 &&
			len(processor.ByTrace("trace-independent-1")) == 3
	})

	// Every record of a cycle carries that cycle's TraceID, and the logged set
	// is exactly {http.request, http.poll, http.response} — the chain of the
	// request, its delivery, and its response under one ID.
	for _, traceID := range []string{"trace-chain-1", "trace-independent-1"} {
		recs := processor.ByTrace(traceID)
		if len(recs) != 3 {
			t.Fatalf("ByTrace(%s) = %d records, want 3", traceID, len(recs))
		}
		events := map[string]bool{}
		for _, rec := range recs {
			if rec.TraceID != traceID {
				t.Errorf("record %s carries trace %q, want %q", rec.Event, rec.TraceID, traceID)
			}
			events[rec.Event] = true
		}
		if len(events) != 3 || !events["http.request"] || !events["http.poll"] || !events["http.response"] {
			t.Errorf("ByTrace(%s) events = %v, want {http.request http.poll http.response}", traceID, events)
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
