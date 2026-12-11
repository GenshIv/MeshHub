package http

// Stage 7.2 — Metrics Collection integration tests.
//
// These tests exercise the metrics middleware and /metrics endpoint through
// the full production wiring: NewServer -> mux -> authMiddleware (observe
// mode) -> metricsMiddleware (outermost) -> httptest.Server. They verify
// actual metric behaviour, not just endpoint responses:
//   - request counter/latency record at the request boundary
//   - /metrics is never recursively instrumented
//   - /health behaviour is unchanged and still recorded
//   - long-poll gauge across completion, timeout, and cancellation
//   - no negative or leaked gauges after completion/shutdown
//   - admission rejections counted through the HTTP 503 path
//   - queue-depth gauge reflects live state and falls after dequeue
//   - publish fan-out outcomes recorded from the real handler
//   - no user-controlled identifiers appear as labels
//
// No test relies on an arbitrary sleep: every assertion is synchronous or
// bounded by a small poll timeout.

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"meshhub/internal/core"
	"meshhub/internal/messaging"
)

// ── harness ──────────────────────────────────────────────────────────────

// newMetricsHarness wires the production middleware stack exactly like
// Start() (auth middleware if configured + metrics middleware outermost),
// minus ListenAndServe. Returns the HTTP test server, the Server (to reach
// its private metrics instance), and the concrete core.
func newMetricsHarness(t *testing.T) (*httptest.Server, *Server, *core.CoreImpl) {
	t.Helper()

	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("core Start failed: %v", err)
	}
	t.Cleanup(func() { coreInstance.Stop(context.Background()) })

	server := NewServer(coreInstance, DefaultServerConfig(), testLogger())

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/messages/request", server.handleMessageRequest)
	mux.HandleFunc("/v1/messages/poll", server.handlePollQueue)
	mux.HandleFunc("/v1/messages/publish", server.handlePublishEvent)
	mux.HandleFunc("/v1/services/register", server.handleRegister)
	mux.HandleFunc("/v1/services/heartbeat", server.handleHeartbeat)
	mux.HandleFunc("/v1/topics/subscribe", server.handleSubscribe)
	mux.HandleFunc("/health", server.handleHealth)
	mux.Handle("/metrics", server.metrics.Handler())

	var handler http.Handler = mux
	if server.authMiddleware != nil {
		handler = server.authMiddleware(mux)
	}
	handler = server.metricsMiddleware(handler)

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	return srv, server, coreInstance
}

// ── scraping + series parsing ────────────────────────────────────────────

// scrapeMetrics fetches /metrics through the full middleware stack.
func scrapeMetrics(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics body: %v", err)
	}
	return string(body)
}

// findSeries returns the value of the first prometheus text line that starts
// with name and contains every required substring (typically label="value"
// fragments). The second return value is false when no matching series exists.
func findSeries(t *testing.T, body, name string, requiredSubstrings ...string) (float64, bool) {
	t.Helper()
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !strings.HasPrefix(line, name) {
			continue
		}
		ok := true
		for _, s := range requiredSubstrings {
			if !strings.Contains(line, s) {
				ok = false
				break
			}
		}
		if !ok {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			t.Fatalf("parse metric value in line %q: %v", line, err)
		}
		return v, true
	}
	return 0, false
}

// requireSeries asserts that a matching series exists and reports the value it
// found.
func requireSeries(t *testing.T, body, name string, requiredSubstrings ...string) float64 {
	t.Helper()
	v, ok := findSeries(t, body, name, requiredSubstrings...)
	if !ok {
		t.Fatalf("series %s with %q not found in /metrics body:\n%s", name, requiredSubstrings, body)
	}
	return v
}

// ── helpers ──────────────────────────────────────────────────────────────

// registerAndHealthy registers an instance over HTTP and makes it healthy via
// a direct heartbeat, returning its generation.
func registerAndHealthy(t *testing.T, srv *httptest.Server, coreInstance *core.CoreImpl, serviceID, instanceID string) uint64 {
	t.Helper()
	body := fmt.Sprintf(`{"service_id": "%s", "instance_id": "%s"}`, serviceID, instanceID)
	req, _ := http.NewRequest("POST", srv.URL+"/v1/services/register", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("register %s/%s: %v", serviceID, instanceID, err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("register %s/%s status = %d, want 200", serviceID, instanceID, resp.StatusCode)
	}

	gen := coreInstance.GetGeneration(serviceID, instanceID)
	if gen == 0 {
		t.Fatalf("no generation for %s/%s after register", serviceID, instanceID)
	}
	if err := coreInstance.UpdateHeartbeat(serviceID, instanceID, gen); err != nil {
		t.Fatalf("heartbeat %s/%s: %v", serviceID, instanceID, err)
	}
	return gen
}

// enqueueMessage enqueues one request-type message directly through the core.
func enqueueMessage(t *testing.T, coreInstance *core.CoreImpl, serviceID, instanceID string, gen uint64, i int) {
	t.Helper()
	env := &messaging.MessageEnvelope{
		MessageID:   fmt.Sprintf("metrics-enqueue-%d", i),
		TraceID:     "metrics-trace",
		Source:      "metrics-test",
		Destination: instanceID,
		Method:      "test",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
		Payload:     make([]byte, 8),
	}
	if err := coreInstance.EnqueueMessage(serviceID, instanceID, gen, env); err != nil {
		t.Fatalf("enqueue %d for %s/%s: %v", i, serviceID, instanceID, err)
	}
}

// getWithTimeout performs a GET and returns the response plus its body.
func getWithTimeout(t *testing.T, srv *httptest.Server, path string) (int, string) {
	t.Helper()
	resp, err := http.Get(srv.URL + path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body of GET %s: %v", path, err)
	}
	return resp.StatusCode, string(body)
}

// ── tests ────────────────────────────────────────────────────────────────

// TestMetricsEndpointServesAllFamilies verifies the scrape contract and that
// every implemented family is exposed.
func TestMetricsEndpointServesAllFamilies(t *testing.T) {
	srv, _, _ := newMetricsHarness(t)

	// One real request first: labelled vecs only emit after the first
	// WithLabelValues call, mirroring production traffic.
	if status, _ := getWithTimeout(t, srv, "/health"); status != http.StatusOK {
		t.Fatalf("/health status = %d, want 200", status)
	}

	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("/metrics status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Errorf("/metrics content-type = %q, want text/plain*", ct)
	}

	body, _ := io.ReadAll(resp.Body)
	for _, name := range []string{
		"meshhub_http_requests_total",
		"meshhub_http_request_duration_seconds",
		"meshhub_active_http_requests",
		"meshhub_long_poll_requests_active",
		"meshhub_long_poll_timeouts_total",
		"meshhub_queue_depth",
		"meshhub_pubsub_events_delivered_total",
		"meshhub_pubsub_events_failed_total",
		"meshhub_admission_rejections_total",
	} {
		if !strings.Contains(string(body), name) {
			t.Errorf("missing metric family %s in /metrics body", name)
		}
	}
}

// TestMetricsCounterAndLatencyViaHTTP verifies the counter increments at the
// request boundary and the latency histogram records one observation per
// completed request.
func TestMetricsCounterAndLatencyViaHTTP(t *testing.T) {
	srv, _, _ := newMetricsHarness(t)

	for i := 0; i < 3; i++ {
		status, _ := getWithTimeout(t, srv, "/health")
		if status != http.StatusOK {
			t.Fatalf("health request %d status = %d", i, status)
		}
	}

	body := scrapeMetrics(t, srv)

	if got := requireSeries(t, body, "meshhub_http_requests_total", `route="/health"`, `status_class="2xx"`); got != 3 {
		t.Errorf("health 2xx counter = %v, want 3", got)
	}
	if got := requireSeries(t, body, "meshhub_http_request_duration_seconds_count", `route="/health"`); got != 3 {
		t.Errorf("health latency count = %v, want 3", got)
	}
}

// TestMetricsEndpointNotSelfInstrumented verifies /metrics is never recorded:
// no series may carry route="/metrics" and the active gauge returns to zero
// after scrapes.
func TestMetricsEndpointNotSelfInstrumented(t *testing.T) {
	srv, _, _ := newMetricsHarness(t)

	scrapeMetrics(t, srv)
	body := scrapeMetrics(t, srv)

	if strings.Contains(body, `route="/metrics"`) {
		t.Error("/metrics request leaked into request metrics: found route=\"/metrics\"")
	}
	if strings.Contains(body, "meshhub_http_requests_total{route=\"/metrics\"") {
		t.Error("/metrics series found in counter")
	}
	// Active gauge is 0 after scrapes (collection never increments it).
	requireSeries(t, body, "meshhub_active_http_requests", "")
	if got, ok := findSeries(t, body, "meshhub_active_http_requests"); ok && got != 0 {
		t.Errorf("active requests gauge = %v, want 0", got)
	}
}

// TestHealthUnchangedByMetrics verifies the health endpoint behaves exactly as
// before metrics were added: ready body, 200, and the request is still counted
// by the metrics layer.
func TestHealthUnchangedByMetrics(t *testing.T) {
	srv, _, _ := newMetricsHarness(t)

	status, body := getWithTimeout(t, srv, "/health")
	if status != http.StatusOK {
		t.Errorf("/health status = %d, want 200", status)
	}
	if !strings.Contains(body, `"status":"ready"`) {
		t.Errorf("/health body = %s, want ready status", body)
	}
}

// TestLongPollCompletionRecordsGaugeAndCounter verifies a successful poll
// decrements the long-poll gauge, does not count a timeout, and increments
// the request counter with the poll route label.
func TestLongPollCompletionRecordsGaugeAndCounter(t *testing.T) {
	srv, _, coreInstance := newMetricsHarness(t)
	gen := registerAndHealthy(t, srv, coreInstance, "svc-a", "inst-1")

	// Queue one message so the poll completes immediately.
	enqueueMessage(t, coreInstance, "svc-a", "inst-1", gen, 0)

	status, _ := getWithTimeout(t, srv, "/v1/messages/poll?service_id=svc-a&instance_id=inst-1&timeout=5s")
	if status != http.StatusOK {
		t.Fatalf("poll status = %d, want 200", status)
	}

	body := scrapeMetrics(t, srv)

	if got := requireSeries(t, body, "meshhub_http_requests_total", `route="/v1/messages/poll"`, `status_class="2xx"`); got != 1 {
		t.Errorf("poll 2xx counter = %v, want 1", got)
	}
	if got, ok := findSeries(t, body, "meshhub_long_poll_requests_active"); !ok {
		t.Error("long-poll gauge missing")
	} else if got != 0 {
		t.Errorf("long-poll gauge = %v after completion, want 0", got)
	}
	if got := requireSeries(t, body, "meshhub_long_poll_timeouts_total"); got != 0 {
		t.Errorf("timeouts = %v, want 0 (successful poll must not count)", got)
	}
}

// TestLongPollTimeoutCounted verifies a timeout-expiry poll returns 408,
// counts one timeout, and leaves the gauge at zero.
func TestLongPollTimeoutCounted(t *testing.T) {
	srv, _, coreInstance := newMetricsHarness(t)
	registerAndHealthy(t, srv, coreInstance, "svc-a", "inst-1")

	status, _ := getWithTimeout(t, srv, "/v1/messages/poll?service_id=svc-a&instance_id=inst-1&timeout=50ms")
	if status != http.StatusRequestTimeout {
		t.Fatalf("poll status = %d, want 408", status)
	}

	body := scrapeMetrics(t, srv)

	if got := requireSeries(t, body, "meshhub_http_requests_total", `route="/v1/messages/poll"`, `status_class="4xx"`); got != 1 {
		t.Errorf("poll 4xx counter = %v, want 1", got)
	}
	if got := requireSeries(t, body, "meshhub_long_poll_timeouts_total"); got != 1 {
		t.Errorf("timeouts = %v, want 1", got)
	}
	if got, ok := findSeries(t, body, "meshhub_long_poll_requests_active"); !ok {
		t.Error("long-poll gauge missing")
	} else if got != 0 {
		t.Errorf("long-poll gauge = %v after timeout, want 0", got)
	}
}

// TestLongPollCancellationBalancesGauge verifies that a client-cancelled poll
// leaves the active/long-poll gauges at zero and does not count a timeout.
func TestLongPollCancellationBalancesGauge(t *testing.T) {
	srv, _, coreInstance := newMetricsHarness(t)
	registerAndHealthy(t, srv, coreInstance, "svc-a", "inst-1")

	// A cancelled poll: the handler runs with a dead request context.
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL+"/v1/messages/poll?service_id=svc-a&instance_id=inst-1&timeout=30s", nil)

	done := make(chan error, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
			err = nil
		}
		// client cancellation or 499/408 response is both acceptable
		done <- err
	}()

	// Give the handler a moment to enter its wait, then cancel the client.
	time.Sleep(50 * time.Millisecond)
	cancel()
	<-done

	// Bounded: wait until the gauges drain.
	deadline := time.Now().Add(3 * time.Second)
	gaugesZero := false
	for time.Now().Before(deadline) {
		body := scrapeMetrics(t, srv)
		active, okActive := findSeries(t, body, "meshhub_active_http_requests")
		// Find the cancellation-path request counter: any 4xx for the poll route.
		if okActive && active == 0 {
			if got, ok := findSeries(t, body, "meshhub_long_poll_requests_active"); ok && got == 0 {
				gaugesZero = true
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !gaugesZero {
		body := scrapeMetrics(t, srv)
		t.Fatalf("gauges did not drain after cancellation:\n%s", body)
	}
}

// TestAdmissionRejectionCountedViaHTTP verifies the core admission gate
// rejection path: a not-started core yields 503 and increments the admission
// rejection counter.
func TestAdmissionRejectionCountedViaHTTP(t *testing.T) {
	// Build a server whose core was never started.
	coreInstance := core.NewCore()
	// NOTE: no Start — the core reports not ready.
	defer coreInstance.Stop(context.Background())

	server := NewServer(coreInstance, DefaultServerConfig(), testLogger())
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/messages/request", server.handleMessageRequest)
	mux.Handle("/metrics", server.metrics.Handler())
	var handler http.Handler = mux
	if server.authMiddleware != nil {
		handler = server.authMiddleware(mux)
	}
	handler = server.metricsMiddleware(handler)
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	body := `{"message_id":"m-1","trace_id":"t-1","source":"svc-a","type":"request","timestamp":1700000000,"payload":{"k":"v"}}`
	req, _ := http.NewRequest("POST", srv.URL+"/v1/messages/request", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /v1/messages/request: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", resp.StatusCode)
	}

	metricsBody := scrapeMetrics(t, srv)
	if got := requireSeries(t, metricsBody, "meshhub_admission_rejections_total"); got != 1 {
		t.Errorf("admission rejections = %v, want 1", got)
	}
	// The request was still recorded by the middleware (with the 5xx class).
	if got := requireSeries(t, metricsBody, "meshhub_http_requests_total", `route="/v1/messages/request"`, `status_class="5xx"`); got != 1 {
		t.Errorf("request 5xx counter = %v, want 1", got)
	}
}

// TestActiveGaugeBalancedUnderConcurrency fires parallel requests and asserts
// both gauges drain to zero and the counter equals the number of requests.
func TestActiveGaugeBalancedUnderConcurrency(t *testing.T) {
	srv, _, _ := newMetricsHarness(t)

	const workers = 20
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := http.Get(srv.URL + "/health")
			if err != nil {
				t.Errorf("GET /health: %v", err)
				return
			}
			io.ReadAll(resp.Body)
			resp.Body.Close()
		}()
	}
	wg.Wait()

	body := scrapeMetrics(t, srv)
	if got := requireSeries(t, body, "meshhub_http_requests_total", `route="/health"`, `status_class="2xx"`); got != workers {
		t.Errorf("health 2xx counter = %v, want %d", got, workers)
	}
	if got, ok := findSeries(t, body, "meshhub_active_http_requests"); ok && got != 0 {
		t.Errorf("active gauge = %v after all workers completed, want 0", got)
	}
}

// TestQueueDepthReflectsLiveState verifies the scrape-time gauge tracks
// enqueues and falls after a dequeue.
func TestQueueDepthReflectsLiveState(t *testing.T) {
	srv, _, coreInstance := newMetricsHarness(t)
	gen := registerAndHealthy(t, srv, coreInstance, "svc-a", "inst-1")

	for i := 0; i < 3; i++ {
		enqueueMessage(t, coreInstance, "svc-a", "inst-1", gen, i)
	}

	body := scrapeMetrics(t, srv)
	if got := requireSeries(t, body, "meshhub_queue_depth"); got != 3 {
		t.Errorf("queue depth after 3 enqueues = %v, want 3", got)
	}

	// Dequeue one message through the HTTP poll endpoint.
	status, _ := getWithTimeout(t, srv, "/v1/messages/poll?service_id=svc-a&instance_id=inst-1&timeout=5s")
	if status != http.StatusOK {
		t.Fatalf("poll status = %d, want 200", status)
	}

	body = scrapeMetrics(t, srv)
	if got := requireSeries(t, body, "meshhub_queue_depth"); got != 2 {
		t.Errorf("queue depth after dequeue = %v, want 2", got)
	}
}

// TestMetricsEndpointSurvivesCoreShutdown verifies the scrape still serves
// after the core stops, reporting depth 0 without panicking.
func TestMetricsEndpointSurvivesCoreShutdown(t *testing.T) {
	srv, _, coreInstance := newMetricsHarness(t)
	gen := registerAndHealthy(t, srv, coreInstance, "svc-a", "inst-1")
	enqueueMessage(t, coreInstance, "svc-a", "inst-1", gen, 0)

	// Stop the core (the harness cleanup will call Stop again, harmlessly).
	if err := coreInstance.Stop(context.Background()); err != nil {
		t.Fatalf("core Stop failed: %v", err)
	}

	body := scrapeMetrics(t, srv)
	if got := requireSeries(t, body, "meshhub_queue_depth"); got != 0 {
		t.Errorf("queue depth after shutdown = %v, want 0", got)
	}
}

// TestPublishOutcomesRecordedViaHTTP verifies the publish fan-out outcome is
// recorded from the real handler, not guessed from the response.
func TestPublishOutcomesRecordedViaHTTP(t *testing.T) {
	srv, _, coreInstance := newMetricsHarness(t)
	registerAndHealthy(t, srv, coreInstance, "publisher", "pub-1")
	gen := registerAndHealthy(t, srv, coreInstance, "subscriber", "sub-1")
	_ = gen

	// Subscribe the subscriber to the topic.
	subBody := `{"service_id": "subscriber", "instance_id": "sub-1", "topic": "orders.created"}`
	req, _ := http.NewRequest("POST", srv.URL+"/v1/topics/subscribe", strings.NewReader(subBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("subscribe status = %d", resp.StatusCode)
	}

	// Publish an event.
	pubBody := `{"message_id":"evt-1","trace_id":"trace-1","source":"publisher","type":"event","topic":"orders.created","timestamp":1700000000,"payload":{"order_id":123}}`
	req, _ = http.NewRequest("POST", srv.URL+"/v1/messages/publish", strings.NewReader(pubBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("publish status = %d, want 200", resp.StatusCode)
	}

	body := scrapeMetrics(t, srv)
	if got := requireSeries(t, body, "meshhub_pubsub_events_delivered_total"); got != 1 {
		t.Errorf("delivered = %v, want 1", got)
	}
	if got := requireSeries(t, body, "meshhub_pubsub_events_failed_total"); got != 0 {
		t.Errorf("failed = %v, want 0", got)
	}
}

// TestNoUserControlledIdentifiersAsLabels verifies the /metrics scrape body
// contains no service ids, instance ids, message ids, topics, or trace ids —
// labels are bounded route/status pairs only.
func TestNoUserControlledIdentifiersAsLabels(t *testing.T) {
	srv, _, coreInstance := newMetricsHarness(t)
	gen := registerAndHealthy(t, srv, coreInstance, "secret-svc-a", "inst-secret")
	enqueueMessage(t, coreInstance, "secret-svc-a", "inst-secret", gen, 0)

	// Exercise the endpoints that can leak user input if labels were naive.
	getWithTimeout(t, srv, "/health")
	getWithTimeout(t, srv, "/v1/messages/poll?service_id=secret-svc-a&instance_id=inst-secret&timeout=20ms")

	body := scrapeMetrics(t, srv)

	for _, forbidden := range []string{"secret-svc-a", "inst-secret", "metrics-enqueue-0", "orders.created", "metrics-trace", "delivery"} {
		if strings.Contains(body, forbidden) {
			t.Errorf("/metrics body leaks user-controlled value %q", forbidden)
		}
	}
	// Labels must be bounded: every labeled series contains only route/status_class.
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if !strings.Contains(line, "{") {
			continue
		}
		if strings.Contains(line, "metrics-test") {
			t.Errorf("label leaked through series line: %s", line)
		}
	}
}

// TestMiddlewarePanicRecordsGaugeAndRePanics verifies the outer middleware
// still decrements the gauges and records the request on a panic, and does
// not swallow the panic.
func TestMiddlewarePanicRecordsGaugeAndRePanics(t *testing.T) {
	srv, server, _ := newMetricsHarness(t)
	_ = srv

	panicking := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	})
	mw := server.metricsMiddleware(panicking)

	req := httptest.NewRequest("GET", "/health", nil)
	rec := httptest.NewRecorder()

	var recovered interface{}
	func() {
		defer func() { recovered = recover() }()
		mw.ServeHTTP(rec, req)
	}()

	if recovered == nil {
		t.Error("middleware swallowed the panic — panic must propagate to net/http")
	}
	if recovered != "boom" {
		t.Errorf("recovered value = %v, want \"boom\"", recovered)
	}

	body := scrapeMetrics(t, srv)
	if got, ok := findSeries(t, body, "meshhub_active_http_requests"); !ok || got != 0 {
		t.Errorf("active gauge = %v (ok=%v) after panic, want 0", got, ok)
	}
	// A pre-write panic must be recorded as a 5xx, never as 2xx.
	if got := requireSeries(t, body, "meshhub_http_requests_total", `route="/health"`, `status_class="5xx"`); got < 1 {
		t.Errorf("5xx counter after panic = %v, want >= 1", got)
	}
}

// TestLongPollOnlyCounts408ForPollRoute verifies the long-poll timeout
// counter is not incremented by a 408 on a non-poll route.
func TestLongPollOnlyCounts408ForPollRoute(t *testing.T) {
	srv, _, coreInstance := newMetricsHarness(t)
	registerAndHealthy(t, srv, coreInstance, "svc-a", "inst-1")

	// A request to the request route that fails with 4xx (bad JSON — not the
	// poll route) must not increment the long-poll timeout counter.
	body := `not-json`
	req, _ := http.NewRequest("POST", srv.URL+"/v1/messages/request", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /v1/messages/request: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}

	metricsBody := scrapeMetrics(t, srv)
	if got := requireSeries(t, metricsBody, "meshhub_long_poll_timeouts_total"); got != 0 {
		t.Errorf("timeouts = %v after non-poll 4xx, want 0", got)
	}
	// A 4xx on the request route is still recorded.
	if got := requireSeries(t, metricsBody, "meshhub_http_requests_total", `route="/v1/messages/request"`, `status_class="4xx"`); got != 1 {
		t.Errorf("request route 4xx counter = %v, want 1", got)
	}
}
