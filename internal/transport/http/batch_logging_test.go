package http

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"meshhub/internal/core"
	"meshhub/internal/logging"
)

// These tests cover the access-log representation of batch calls: one
// http.request record per envelope, each carrying its own trace/source/
// destination, so every logical exchange of a batch keeps an individual
// representation in the analytics model. Before this, a batch collapsed into
// a single record with the first envelope's attributes. The single-envelope
// path and the pre-admission rejection forms must remain unchanged.

// syncBuffer is a bytes.Buffer safe for concurrent use: the logger writes
// records while the test snapshots them. The logger emits each record as one
// locked Write of a full line, so every snapshot is line-aligned.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (sb *syncBuffer) Write(p []byte) (int, error) {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	return sb.b.Write(p)
}

func (sb *syncBuffer) String() string {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	return sb.b.String()
}

// newBatchBufferTestServer mirrors newBatchTestServer but logs into buf so a
// test can assert on the emitted access-log records.
func newBatchBufferTestServer(t *testing.T, coreInstance core.Core, buf *syncBuffer) *httptest.Server {
	t.Helper()
	config := DefaultServerConfig()
	server := NewServer(coreInstance, config, logging.New(buf, logging.LevelInfo))

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/messages/request", server.handleMessageRequest)
	mux.HandleFunc("/v1/messages/poll", server.handlePollQueue)
	mux.HandleFunc("/v1/services/register", server.handleRegister)
	mux.HandleFunc("/v1/services/heartbeat", server.handleHeartbeat)

	return httptest.NewServer(mux)
}

// btEnvelopeTo builds a request envelope JSON like btEnvelope but with a
// caller-chosen destination.
func btEnvelopeTo(messageID, traceID, destination string) string {
	return fmt.Sprintf(`{"message_id":%q,"trace_id":%q,"source":"svc-a","destination":%q,"type":"request","method":"test","timestamp":1700000000,"payload":{}}`, messageID, traceID, destination)
}

// waitRequestRecords waits until at least n http.request records have been
// emitted and returns them. The handler's log defer runs after the client can
// already see the response body, so the wait is required, not stylistic.
func waitRequestRecords(t *testing.T, buf *syncBuffer, n int) []*logging.LogRecord {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var recs []*logging.LogRecord
	for {
		recs = nil
		for _, rec := range parseBufferedRecords(t, buf.String()) {
			if rec.Event == "http.request" {
				recs = append(recs, rec)
			}
		}
		if len(recs) >= n || time.Now().After(deadline) {
			return recs
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestBatchLog_OneRecordPerEnvelope verifies the core fix: a batch whose
// envelopes span several traces and destinations emits one http.request
// record per envelope — each with its own trace_id/destination — instead of
// a single record carrying only the first envelope's attributes.
func TestBatchLog_OneRecordPerEnvelope(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("core start failed: %v", err)
	}

	buf := &syncBuffer{}
	ts := newBatchBufferTestServer(t, coreInstance, buf)
	defer ts.Close()
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		coreInstance.Stop(stopCtx)
	}()

	// Three services with one instance each, all pointing at one live push
	// responder: every envelope carries its own trace and destination — the
	// shape the analytics model must see individually.
	responder := newPushTestResponder(t)
	registerInstance := func(svc, inst string) {
		regBody := fmt.Sprintf(`{"service_id":%q,"instance_id":%q,"name":%q,"address":%q,"methods":["test"]}`, svc, inst, svc, responder.url)
		if status, body := jtPostJSON(t, ts.URL, "/v1/services/register", regBody, ""); status != http.StatusOK {
			t.Fatalf("%s registration failed: status %d, body %s", svc, status, body)
		}
		hbBody := fmt.Sprintf(`{"service_id":%q,"instance_id":%q,"generation":1}`, svc, inst)
		if status, body := jtPostJSON(t, ts.URL, "/v1/services/heartbeat", hbBody, ""); status != http.StatusOK {
			t.Fatalf("%s heartbeat failed: status %d, body %s", svc, status, body)
		}
	}
	registerInstance("svc-b", "inst-b")
	registerInstance("svc-c", "inst-c")
	registerInstance("svc-d", "inst-d")

	batch := "[" +
		btEnvelopeTo("m-log-1", "t-log-1", "svc-b") + "," +
		btEnvelopeTo("m-log-2", "t-log-2", "svc-c") + "," +
		btEnvelopeTo("m-log-3", "t-log-3", "svc-d") + "]"
	status, result := jtPostJSON(t, ts.URL, "/v1/messages/request", batch, "")
	if status != http.StatusOK {
		t.Fatalf("batch POST failed: status %d, body %s", status, result)
	}
	if !strings.HasPrefix(strings.TrimSpace(result), "[") {
		t.Fatalf("batch response body is not a JSON array: %s", result)
	}
	if responder.count() != 3 {
		t.Errorf("responder received %d envelopes, want 3", responder.count())
	}

	recs := waitRequestRecords(t, buf, 3)
	if len(recs) != 3 {
		t.Fatalf("expected exactly 3 http.request records (one per envelope), got %d", len(recs))
	}
	seen := map[string]*logging.LogRecord{}
	for _, rec := range recs {
		if rec.BatchSize != 3 {
			t.Errorf("record trace_id=%q: batch_size = %d, want 3", rec.TraceID, rec.BatchSize)
		}
		// Clean-path convention: the success path does not stamp
		// X-HTTP-Status, so the record carries status 0 (omitted) —
		// exactly like a successful single-envelope request. Error
		// paths stamp their status (see the failed-batch test).
		if rec.Status != 0 {
			t.Errorf("record trace_id=%q: status = %d, want 0 (clean-path convention)", rec.TraceID, rec.Status)
		}
		if rec.Source != "svc-a" {
			t.Errorf("record trace_id=%q: source = %q, want svc-a", rec.TraceID, rec.Source)
		}
		if rec.Method != http.MethodPost || rec.Path != "/v1/messages/request" {
			t.Errorf("record trace_id=%q: method/path = %s %s, want POST /v1/messages/request", rec.TraceID, rec.Method, rec.Path)
		}
		if _, dup := seen[rec.TraceID]; dup {
			t.Errorf("duplicate http.request record for trace_id=%q", rec.TraceID)
		}
		seen[rec.TraceID] = rec
	}
	for traceID, wantDest := range map[string]string{
		"t-log-1": "svc-b",
		"t-log-2": "svc-c",
		"t-log-3": "svc-d",
	} {
		rec, ok := seen[traceID]
		if !ok {
			t.Errorf("no access-log record for trace %q — the exchange lost its individual representation", traceID)
			continue
		}
		if rec.Destination != wantDest {
			t.Errorf("record trace_id=%q: destination = %q, want %q", traceID, rec.Destination, wantDest)
		}
	}
}

// TestBatchLog_FailedBatchRecordsEveryEnvelope verifies the failure parity:
// when the routing pre-check rejects the batch (unregistered destinations),
// every admitted-for-processing envelope still keeps its access-log record —
// the same parity the single path has, where a failed request logs its
// envelope's attributes.
func TestBatchLog_FailedBatchRecordsEveryEnvelope(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("core start failed: %v", err)
	}

	buf := &syncBuffer{}
	ts := newBatchBufferTestServer(t, coreInstance, buf)
	defer ts.Close()
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		coreInstance.Stop(stopCtx)
	}()

	// No destination is registered: the batch fails at the routing pre-check
	// with a typed 404 before any envelope is handed off.
	batch := "[" + btEnvelopeTo("m-f-1", "t-f-1", "svc-b") + "," + btEnvelopeTo("m-f-2", "t-f-2", "svc-c") + "]"
	status, _ := jtPostJSON(t, ts.URL, "/v1/messages/request", batch, "")
	if status != http.StatusNotFound {
		t.Fatalf("batch with unregistered destinations: status %d, want 404", status)
	}

	recs := waitRequestRecords(t, buf, 2)
	if len(recs) != 2 {
		t.Fatalf("expected exactly 2 http.request records (one per envelope), got %d", len(recs))
	}
	seen := map[string]*logging.LogRecord{}
	for _, rec := range recs {
		if rec.BatchSize != 2 {
			t.Errorf("record trace_id=%q: batch_size = %d, want 2", rec.TraceID, rec.BatchSize)
		}
		if rec.Status != http.StatusNotFound {
			t.Errorf("record trace_id=%q: status = %d, want 404", rec.TraceID, rec.Status)
		}
		seen[rec.TraceID] = rec
	}
	for traceID, wantDest := range map[string]string{"t-f-1": "svc-b", "t-f-2": "svc-c"} {
		rec, ok := seen[traceID]
		if !ok {
			t.Errorf("no access-log record for trace %q on a failed batch", traceID)
			continue
		}
		if rec.Destination != wantDest {
			t.Errorf("record trace_id=%q: destination = %q, want %q", traceID, rec.Destination, wantDest)
		}
	}
}

// TestBatchLog_SingleAndRejectedFormsUnchanged pins the compatibility side:
// the single-envelope object form still emits exactly one record with the
// envelope's attributes and no batch marker, and a pre-admission rejection
// (invalid JSON) still emits the bare HTTP-level record.
func TestBatchLog_SingleAndRejectedFormsUnchanged(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("core start failed: %v", err)
	}

	buf := &syncBuffer{}
	ts := newBatchBufferTestServer(t, coreInstance, buf)
	defer ts.Close()
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		coreInstance.Stop(stopCtx)
	}()

	// Single object form (unregistered destination → typed 404, as the
	// single-path integration test pins): one record, attributes present,
	// no batch marker.
	single := btEnvelopeTo("m-single-1", "t-single-1", "svc-b")
	if status, _ := jtPostJSON(t, ts.URL, "/v1/messages/request", single, ""); status != http.StatusNotFound {
		t.Fatalf("single request: status %d, want 404", status)
	}
	// Invalid JSON: bare HTTP-level record, no envelope attributes.
	if status, _ := jtPostJSON(t, ts.URL, "/v1/messages/request", "not json", ""); status != http.StatusBadRequest {
		t.Fatalf("invalid JSON: status %d, want 400", status)
	}

	recs := waitRequestRecords(t, buf, 2)
	if len(recs) != 2 {
		t.Fatalf("expected exactly 2 http.request records, got %d", len(recs))
	}
	if r := recs[0]; r.TraceID != "t-single-1" || r.Source != "svc-a" || r.Destination != "svc-b" || r.BatchSize != 0 || r.Status != http.StatusNotFound {
		t.Errorf("single-path record = %+v, want trace t-single-1, source svc-a, destination svc-b, batch_size 0, status 404", *r)
	}
	if r := recs[1]; r.TraceID != "" || r.Source != "" || r.Destination != "" || r.BatchSize != 0 || r.Status != http.StatusBadRequest {
		t.Errorf("rejected-form record = %+v, want empty attributes, batch_size 0, status 400", *r)
	}
}
