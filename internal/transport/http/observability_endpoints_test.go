package http

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"meshhub/internal/core"
	"meshhub/internal/logging"
	"meshhub/internal/observability"
)

// Stage 9.7 — Transport Activity view: read-only endpoints over the
// observability processor. Tests assert the data contract, the admin gating,
// method restriction, the empty-window behavior, that serving the view emits
// no new log records (the view must not contaminate the analytical model with
// its own queries), and the TraceID semantics the fixture models: one ID per
// request or chain, independent requests never share one.

const obsTestAdminSecret = "obs-test-admin-secret"

// obsExchangeRecord builds a completed-exchange record as the real transport
// path would: http.request with a trace ID, direction, duration, and status.
func obsExchangeRecord(ts int64, traceID, src, dst string, durMs int64, status int) logging.LogRecord {
	return logging.LogRecord{
		Timestamp:   ts,
		Level:       "info",
		Event:       "http.request",
		TraceID:     traceID,
		Method:      "POST",
		Path:        "/v1/messages/request",
		Status:      status,
		DurationMs:  durMs,
		Source:      src,
		Destination: dst,
	}
}

// obsFixtureProcessor builds a bounded window with a known composition that
// models correct TraceID semantics (a TraceID is unique per request or its
// chain — two independent requests never share one, and a service that
// receives a request with a ready TraceID propagates/logs under it and then
// forgets it until a new one arrives):
//   - chain-1: a 2-hop chain — svc-a→svc-b (hop 1), then svc-b→svc-c (hop 2,
//     the receiving service propagating the ready ID downstream), plus the
//     chain's context records (http.poll and http.response under the same ID).
//   - indep-1/2/3: three independent requests, each with its own TraceID.
//     indep-3 deliberately reuses the same direction (svc-a→svc-b) as chain
//     hop 1: it must never merge into chain-1's trace group.
//   - one http.request without a TraceID (admission-excluded).
//
// Composition: 5 completed exchanges over 4 trace IDs and 4 directions,
// 2 non-request context records under chain-1, and 1 no-trace-ID record.
func obsFixtureProcessor() *observability.Processor {
	p := observability.NewProcessor(0)
	base := int64(1700000000000)
	// chain-1: hop 1 — svc-a sends to svc-b carrying the chain's TraceID.
	p.Add(obsExchangeRecord(base+100, "chain-1", "svc-a", "svc-b", 10, 200))
	// chain-1: hop 2 — svc-b received the request with a ready TraceID, so it
	// propagates it downstream to svc-c under the same ID.
	p.Add(obsExchangeRecord(base+150, "chain-1", "svc-b", "svc-c", 15, 200))
	// chain-1: context — svc-b polls (the delivered message carries the ID).
	p.Add(logging.LogRecord{Timestamp: base + 160, Level: "info", Event: "http.poll", TraceID: "chain-1", ServiceID: "svc-b", InstanceID: "inst-b"})
	// chain-1: context — svc-b's response back to svc-a.
	p.Add(logging.LogRecord{Timestamp: base + 170, Level: "info", Event: "http.response", TraceID: "chain-1", ServiceID: "svc-b", InstanceID: "inst-b"})
	// indep-1: an independent request — its own TraceID, never chain-1's.
	p.Add(obsExchangeRecord(base+200, "indep-1", "svc-a", "svc-c", 20, 200))
	// indep-2: another independent request — its own TraceID; 4xx/5xx count
	// like successes in the exchange statistics.
	p.Add(obsExchangeRecord(base+300, "indep-2", "svc-b", "svc-a", 30, 500))
	// indep-3: an independent request to the SAME direction as chain hop 1 —
	// its own TraceID, and it must not merge into chain-1's trace group.
	p.Add(obsExchangeRecord(base+350, "indep-3", "svc-a", "svc-b", 12, 200))
	// Admission-excluded: http.request without a TraceID.
	p.Add(logging.LogRecord{Timestamp: base + 400, Level: "info", Event: "http.request", Method: "POST", Path: "/v1/messages/request", Status: 400})
	return p
}

// newObsEndpointServer builds a server with the processor wired and the
// observability routes registered, plus a log buffer to prove the view emits
// no records of its own.
func newObsEndpointServer(t *testing.T, p *observability.Processor) (*httptest.Server, *bytes.Buffer) {
	t.Helper()
	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: obsTestAdminSecret}
	config.Processor = p
	buf := &bytes.Buffer{}
	logger := logging.New(buf, logging.LevelInfo)
	server := NewServer(core.NewCore(), config, logger)

	mux := http.NewServeMux()
	server.registerObservabilityRoutes(mux)
	return httptest.NewServer(mux), buf
}

func obsGet(t *testing.T, url string) *http.Response {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s failed: %v", url, err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func obsGetWithSecret(t *testing.T, url, secret string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	if secret != "" {
		req.Header.Set("X-Admin-Secret", secret)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s failed: %v", url, err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

// readAll drains a response body for substring assertions (raw body — the
// repo forbids encoding/json even in tests; tools/check_json_imports scans
// every .go file).
func readAll(t *testing.T, resp *http.Response) string {
	t.Helper()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading response body failed: %v", err)
	}
	return string(body)
}

// TestObservabilityRoutesDisabledWithoutProcessor proves the view does not
// exist when no processor is wired: nothing is registered, requests 404.
func TestObservabilityRoutesDisabledWithoutProcessor(t *testing.T) {
	config := DefaultServerConfig() // Processor == nil
	logger := logging.New(io.Discard, logging.LevelInfo)
	server := NewServer(core.NewCore(), config, logger)

	mux := http.NewServeMux()
	server.registerObservabilityRoutes(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	for _, path := range []string{"/v1/observability/behavior", "/v1/observability/events", "/v1/observability/ui", "/v1/observability/trace/chain-1"} {
		resp := obsGet(t, srv.URL+path)
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("GET %s without processor: got %d, want 404", path, resp.StatusCode)
		}
	}
}

// TestObservabilityBehaviorEndpoint checks the behavior response over the
// fixture: exchange count, directions, traces, exclusions invariant, window.
func TestObservabilityBehaviorEndpoint(t *testing.T) {
	srv, _ := newObsEndpointServer(t, obsFixtureProcessor())
	defer srv.Close()

	resp := obsGetWithSecret(t, srv.URL+"/v1/observability/behavior", obsTestAdminSecret)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("content-type = %q, want application/json", ct)
	}
	body := readAll(t, resp)

	for _, want := range []string{
		`"exchanges":5`,
		`"with_duration":5`,
		`"retained":8`,
		`"dropped":0`,
		`"by_direction":[`,
		`"source":"svc-a","destination":"svc-b"`,
		`"source":"svc-a","destination":"svc-c"`,
		`"source":"svc-b","destination":"svc-a"`,
		`"source":"svc-b","destination":"svc-c"`,
		`"trace_id":"chain-1","records":2`, // the 2-hop chain, grouped under one ID
		`"trace_id":"indep-1","records":1`,
		`"trace_id":"indep-2","records":1`,
		`"trace_id":"indep-3","records":1`, // same direction as chain hop 1, separate trace
		`"non_request_events":2`,
		`"no_trace_id":1`,
		`"total":3`,
		`"services":[`,
		`"counterparties":[`,
		`"deviations":[`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("behavior response missing %s\ngot: %s", want, body)
		}
	}

	// Honesty invariant: exchanges + exclusions == retained.
	if !strings.Contains(body, `"exchanges":5`) || !strings.Contains(body, `"retained":8`) {
		t.Fatal("expected 5 exchanges over 8 retained records")
	}
}

// TestObservabilityBehaviorEmptyWindow checks the empty-sample contract: the
// endpoints answer 200 with explicit zero/empty values — never an error, never
// fabricated content.
func TestObservabilityBehaviorEmptyWindow(t *testing.T) {
	srv, _ := newObsEndpointServer(t, observability.NewProcessor(0))
	defer srv.Close()

	resp := obsGetWithSecret(t, srv.URL+"/v1/observability/behavior", obsTestAdminSecret)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}
	body := readAll(t, resp)
	for _, want := range []string{`"exchanges":0`, `"retained":0`, `"dropped":0`, `"by_direction":[`, `"traces":[`, `"deviations":[`} {
		if !strings.Contains(body, want) {
			t.Errorf("empty-window behavior missing %s\ngot: %s", want, body)
		}
	}

	evResp := obsGetWithSecret(t, srv.URL+"/v1/observability/events", obsTestAdminSecret)
	if evResp.StatusCode != http.StatusOK {
		t.Fatalf("events got %d, want 200", evResp.StatusCode)
	}
	if body := readAll(t, evResp); !strings.Contains(body, `"records":[`) {
		t.Errorf("empty events missing records array: %s", body)
	}

	trResp := obsGetWithSecret(t, srv.URL+"/v1/observability/trace/anything", obsTestAdminSecret)
	if trResp.StatusCode != http.StatusOK {
		t.Fatalf("trace got %d, want 200 (unknown ID is absence, not an error)", trResp.StatusCode)
	}
	if body := readAll(t, trResp); !strings.Contains(body, `"records":[`) {
		t.Errorf("unknown-trace response missing empty records: %s", body)
	}
}

// TestObservabilityEventsEndpoint checks the raw record view: all retained
// records in observed order, shown exactly as received.
func TestObservabilityEventsEndpoint(t *testing.T) {
	srv, _ := newObsEndpointServer(t, obsFixtureProcessor())
	defer srv.Close()

	resp := obsGetWithSecret(t, srv.URL+"/v1/observability/events", obsTestAdminSecret)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}
	body := readAll(t, resp)
	for _, want := range []string{
		`"event":"http.request"`,
		`"event":"http.poll"`,
		`"event":"http.response"`,
		`"trace_id":"chain-1"`,
		`"source":"svc-a"`,
		`"destination":"svc-b"`,
		`"status":500`, // error results are present, never hidden
	} {
		if !strings.Contains(body, want) {
			t.Errorf("events response missing %s", want)
		}
	}
}

// TestObservabilityTraceEndpoint checks the per-trace detail view: ByTrace
// semantics (every record class under the ID), the 400 on an empty ID, and
// the 200-with-empty-list on an unknown ID.
func TestObservabilityTraceEndpoint(t *testing.T) {
	srv, _ := newObsEndpointServer(t, obsFixtureProcessor())
	defer srv.Close()

	// chain-1 carries 2 exchanges + 1 http.poll + 1 http.response record — all
	// returned, unfiltered (the context records are the chain's own log trail).
	resp := obsGetWithSecret(t, srv.URL+"/v1/observability/trace/chain-1", obsTestAdminSecret)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}
	body := readAll(t, resp)
	if !strings.Contains(body, `"trace_id":"chain-1"`) {
		t.Errorf("trace response missing trace_id: %s", body)
	}
	if !strings.Contains(body, `"event":"http.poll"`) {
		t.Errorf("trace response must carry the poll record as context: %s", body)
	}
	if !strings.Contains(body, `"event":"http.response"`) {
		t.Errorf("trace response must carry the response record as context: %s", body)
	}
	if strings.Count(body, `"event":"http.request"`) != 2 {
		t.Errorf("trace chain-1 must carry exactly its 2 hop records: %s", body)
	}

	// Unknown ID: 200 with an empty list — absence of observations.
	unk := obsGetWithSecret(t, srv.URL+"/v1/observability/trace/no-such-id", obsTestAdminSecret)
	if unk.StatusCode != http.StatusOK {
		t.Fatalf("unknown trace got %d, want 200", unk.StatusCode)
	}
	if body := readAll(t, unk); !strings.Contains(body, `"records":[`) {
		t.Errorf("unknown trace missing empty records: %s", body)
	}

	// Empty ID: 400.
	bad := obsGetWithSecret(t, srv.URL+"/v1/observability/trace/", obsTestAdminSecret)
	if bad.StatusCode != http.StatusBadRequest {
		t.Fatalf("empty trace ID got %d, want 400", bad.StatusCode)
	}
}

// TestObservabilityTraceChainSemantics verifies the TraceID semantics the
// service-side logic must produce and the tests must model: a TraceID is
// unique per request or its chain — two independent requests never share one;
// a service that receives a request with a ready TraceID uses it (propagates
// and logs under it) and then forgets it until a new one arrives. MeshHub does
// not enforce this (it is each microservice's own logic), but the observation
// layer must group records correctly: all records of one chain under its ID,
// and each independent request in its own group — even when two requests share
// the same direction.
func TestObservabilityTraceChainSemantics(t *testing.T) {
	p := obsFixtureProcessor()

	// 1. One chain under one ID: ByTrace(chain-1) returns the chain's records
	//    only — the two hops plus the poll/response context, never an
	//    independent request's records.
	chain := p.ByTrace("chain-1")
	if len(chain) != 4 {
		t.Fatalf("ByTrace(chain-1) = %d records, want 4 (2 hops + poll + response)", len(chain))
	}
	for _, rec := range chain {
		if rec.TraceID != "chain-1" {
			t.Errorf("chain record carries %q, want chain-1", rec.TraceID)
		}
	}

	// 2. Independent requests never merge: each carries its own ID and forms
	//    its own group. indep-3 deliberately shares the direction svc-a→svc-b
	//    with chain hop 1 — direction alone must never merge groups.
	for _, id := range []string{"indep-1", "indep-2", "indep-3"} {
		recs := p.ByTrace(id)
		if len(recs) != 1 {
			t.Errorf("ByTrace(%s) = %d records, want 1 (independent request)", id, len(recs))
		}
	}

	// 3. The trace observation groups the chain's admitted exchanges: 2
	//    records over 2 distinct pairs (a→b hop 1, b→c hop 2), one each.
	view := p.Behavior()
	if len(view.Traces) != 4 {
		t.Fatalf("behavior traces = %d, want 4 (chain-1 + 3 independent requests)", len(view.Traces))
	}
	var chainObs *observability.TraceObservation
	for i := range view.Traces {
		if view.Traces[i].TraceID == "chain-1" {
			chainObs = &view.Traces[i]
		}
	}
	if chainObs == nil {
		t.Fatal("chain-1 missing from behavior traces")
	}
	if chainObs.Records != 2 {
		t.Errorf("chain-1 records = %d, want 2 (the two hops)", chainObs.Records)
	}
	if len(chainObs.Pairs) != 2 {
		t.Fatalf("chain-1 pairs = %d, want 2 (svc-a→svc-b and svc-b→svc-c)", len(chainObs.Pairs))
	}
	if chainObs.Pairs[0].Source != "svc-a" || chainObs.Pairs[0].Destination != "svc-b" || chainObs.Pairs[0].Records != 1 {
		t.Errorf("chain-1 pair[0] = %+v, want svc-a→svc-b records 1", chainObs.Pairs[0])
	}
	if chainObs.Pairs[1].Source != "svc-b" || chainObs.Pairs[1].Destination != "svc-c" || chainObs.Pairs[1].Records != 1 {
		t.Errorf("chain-1 pair[1] = %+v, want svc-b→svc-c records 1", chainObs.Pairs[1])
	}
}

// TestObservabilityAdminGating proves the data endpoints require the admin
// secret (record-level identifiers are never anonymous), while the UI shell
// itself carries no data and loads without it.
func TestObservabilityAdminGating(t *testing.T) {
	srv, _ := newObsEndpointServer(t, obsFixtureProcessor())
	defer srv.Close()

	for _, path := range []string{"/v1/observability/behavior", "/v1/observability/events", "/v1/observability/trace/chain-1"} {
		noSecret := obsGet(t, srv.URL+path)
		if noSecret.StatusCode != http.StatusUnauthorized {
			t.Errorf("GET %s without secret: got %d, want 401", path, noSecret.StatusCode)
		}
		wrong := obsGetWithSecret(t, srv.URL+path, "wrong-secret")
		if wrong.StatusCode != http.StatusUnauthorized {
			t.Errorf("GET %s with wrong secret: got %d, want 401", path, wrong.StatusCode)
		}
		ok := obsGetWithSecret(t, srv.URL+path, obsTestAdminSecret)
		if ok.StatusCode != http.StatusOK {
			t.Errorf("GET %s with admin secret: got %d, want 200", path, ok.StatusCode)
		}
	}

	// The UI shell is a static page with no data — it loads without the secret.
	ui := obsGet(t, srv.URL+"/v1/observability/ui")
	if ui.StatusCode != http.StatusOK {
		t.Fatalf("UI page got %d, want 200", ui.StatusCode)
	}
}

// TestObservabilityMethodRestriction proves the view is read-only: non-GET
// requests are rejected with 405 on every endpoint.
func TestObservabilityMethodRestriction(t *testing.T) {
	srv, _ := newObsEndpointServer(t, obsFixtureProcessor())
	defer srv.Close()

	for _, path := range []string{"/v1/observability/behavior", "/v1/observability/events", "/v1/observability/trace/chain-1", "/v1/observability/ui"} {
		req, err := http.NewRequest(http.MethodPost, srv.URL+path, strings.NewReader("{}"))
		if err != nil {
			t.Fatalf("NewRequest failed: %v", err)
		}
		req.Header.Set("X-Admin-Secret", obsTestAdminSecret)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s failed: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("POST %s: got %d, want 405", path, resp.StatusCode)
		}
	}
}

// TestObservabilityViewEmitsNoLogRecords proves serving the view does not
// add records to the logging pipeline: the view's own queries must never
// appear as exchanges or as any new event in the analytical window.
func TestObservabilityViewEmitsNoLogRecords(t *testing.T) {
	p := obsFixtureProcessor()
	srv, buf := newObsEndpointServer(t, p)
	defer srv.Close()

	retainedBefore := p.Len()
	droppedBefore := p.Dropped()

	obsGetWithSecret(t, srv.URL+"/v1/observability/behavior", obsTestAdminSecret).Body.Close()
	obsGetWithSecret(t, srv.URL+"/v1/observability/events", obsTestAdminSecret).Body.Close()
	obsGetWithSecret(t, srv.URL+"/v1/observability/trace/chain-1", obsTestAdminSecret).Body.Close()
	obsGet(t, srv.URL+"/v1/observability/ui").Body.Close()

	if buf.Len() != 0 {
		t.Errorf("the view emitted log records, want none: %s", buf.String())
	}
	if p.Len() != retainedBefore || p.Dropped() != droppedBefore {
		t.Errorf("processor window changed while serving reads: len %d->%d dropped %d->%d",
			retainedBefore, p.Len(), droppedBefore, p.Dropped())
	}
}

// TestObservabilityUIPage checks the served page: HTML content type and the
// four Transport Activity panels.
func TestObservabilityUIPage(t *testing.T) {
	srv, _ := newObsEndpointServer(t, obsFixtureProcessor())
	defer srv.Close()

	resp := obsGet(t, srv.URL+"/v1/observability/ui")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Errorf("content-type = %q, want text/html", ct)
	}
	body := readAll(t, resp)
	for _, want := range []string{
		"Transport Activity",
		"Activity overview",
		"Directions (From → To)",
		"TraceID chains",
		"Deviations",
		"/v1/observability/behavior",
		"/v1/observability/events",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("UI page missing %q", want)
		}
	}
}
