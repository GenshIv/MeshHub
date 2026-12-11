package http

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"unsafe"

	sj "github.com/GenshIv/silentjson/v2"
	"meshhub/internal/core"
	"meshhub/internal/logging"
)

// testLogRecordRegistry builds an independent SilentJSON registry for the
// LogRecord type, mirroring the one the logging package uses in production.
func testLogRecordRegistry() *sj.Registry {
	reg := sj.BuildRegistry(reflect.TypeOf(logging.LogRecord{}))
	if reg.Err() != nil {
		panic("failed to build test log record registry: " + reg.Err().Error())
	}
	return reg
}

func parseBufferedRecords(t *testing.T, raw string) []*logging.LogRecord {
	t.Helper()
	reg := testLogRecordRegistry()
	lines := strings.Split(strings.TrimSuffix(raw, "\n"), "\n")
	recs := make([]*logging.LogRecord, 0, len(lines))
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		rec := &logging.LogRecord{}
		if err := sj.ParseObject([]byte(line), reg, unsafe.Pointer(rec)); err != nil {
			t.Fatalf("emitted line is not a valid structured record: %v\nline: %s", err, line)
		}
		recs = append(recs, rec)
	}
	return recs
}

func newBufferTestServer(t *testing.T, coreInstance core.Core, buf *bytes.Buffer) *httptest.Server {
	t.Helper()
	config := DefaultServerConfig()
	server := NewServer(coreInstance, config, logging.New(buf, logging.LevelInfo))

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/messages/request", server.handleMessageRequest)
	mux.HandleFunc("/v1/messages/poll", server.handlePollQueue)
	mux.HandleFunc("/health", server.handleHealth)

	return httptest.NewServer(mux)
}

func TestIntegration_RequestCompletionRecord(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	buf := &bytes.Buffer{}
	server := newBufferTestServer(t, coreInstance, buf)
	defer server.Close()

	body := `{
		"message_id": "msg-log-001",
		"trace_id": "trace-log-001",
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
	defer resp.Body.Close()
	// Unregistered destination surfaces as a typed 404 not_found (E-1 fixed).
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 (no service registered), got %d", resp.StatusCode)
	}

	recs := parseBufferedRecords(t, buf.String())

	var httpReq *logging.LogRecord
	for _, rec := range recs {
		if rec.Event == "http.request" {
			httpReq = rec
			break
		}
	}
	if httpReq == nil {
		t.Fatalf("no http.request record emitted; records: %v", recs)
	}

	if httpReq.Method != "POST" {
		t.Errorf("expected method POST, got %q", httpReq.Method)
	}
	if httpReq.Path != "/v1/messages/request" {
		t.Errorf("expected path /v1/messages/request, got %q", httpReq.Path)
	}
	if httpReq.TraceID != "trace-log-001" {
		t.Errorf("expected trace_id trace-log-001 (caller-supplied), got %q", httpReq.TraceID)
	}
	if httpReq.Status != http.StatusNotFound {
		t.Errorf("expected status 404 on error path, got %d", httpReq.Status)
	}
	if httpReq.Level != "info" {
		t.Errorf("expected level info, got %q", httpReq.Level)
	}
	if httpReq.Timestamp == 0 {
		t.Errorf("expected non-zero timestamp, got 0")
	}
}

func TestIntegration_PollCompletionRecord(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	buf := &bytes.Buffer{}
	server := newBufferTestServer(t, coreInstance, buf)
	defer server.Close()

	resp, err := http.Get(server.URL + "/v1/messages/poll?service_id=svc-a&instance_id=inst-a")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 (instance not registered), got %d", resp.StatusCode)
	}

	recs := parseBufferedRecords(t, buf.String())

	var poll *logging.LogRecord
	for _, rec := range recs {
		if rec.Event == "http.poll" {
			poll = rec
			break
		}
	}
	if poll == nil {
		t.Fatalf("no http.poll record emitted; records: %v", recs)
	}

	if poll.Method != "GET" {
		t.Errorf("expected method GET, got %q", poll.Method)
	}
	if poll.Path != "/v1/messages/poll" {
		t.Errorf("expected path /v1/messages/poll, got %q", poll.Path)
	}
	if poll.ServiceID != "svc-a" {
		t.Errorf("expected service_id svc-a, got %q", poll.ServiceID)
	}
	if poll.InstanceID != "inst-a" {
		t.Errorf("expected instance_id inst-a, got %q", poll.InstanceID)
	}
	if poll.TraceID != "" {
		t.Errorf("poll record must not carry a trace_id, got %q", poll.TraceID)
	}
}

// TestIntegration_SensitiveValuesAbsentFromLogs asserts that credentials,
// Authorization headers, and message payloads never appear in the emitted log
// records — through the real HTTP path, not just a marshal/unmarshal round trip.
func TestIntegration_SensitiveValuesAbsentFromLogs(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	buf := &bytes.Buffer{}
	server := newBufferTestServer(t, coreInstance, buf)
	defer server.Close()

	const (
		apiKeyValue    = "mh-test-api-key-Do-NOT-leak-12345"
		authTokenValue = "Bearer mh-test-token-Do-NOT-leak-67890"
		payloadSecret  = "super-secret-payload-value-abcdef"
	)

	body := `{
		"message_id": "msg-secret-001",
		"trace_id": "trace-secret-001",
		"source": "svc-secret",
		"destination": "svc-hidden",
		"type": "request",
		"method": "calculate",
		"timestamp": 1700000000,
		"payload": {"api_key": "` + apiKeyValue + `", "note": "` + payloadSecret + `"}
	}`

	req, err := http.NewRequest("POST", server.URL+"/v1/messages/request", strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", authTokenValue)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do failed: %v", err)
	}
	defer resp.Body.Close()
	_, _ = io.ReadAll(resp.Body)

	output := buf.String()
	for _, secret := range []string{apiKeyValue, authTokenValue, payloadSecret, "Authorization", "Bearer"} {
		if strings.Contains(output, secret) {
			t.Errorf("secret/sensitive value %q leaked into emitted log records:\n%s", secret, output)
		}
	}

	// The request's legitimate fields must nonetheless be present in the records.
	recs := parseBufferedRecords(t, output)
	if len(recs) == 0 {
		t.Fatalf("expected at least one structured record, got none")
	}
	var requestRecord *logging.LogRecord
	for _, rec := range recs {
		if rec.Event == "http.request" {
			requestRecord = rec
			break
		}
	}
	if requestRecord == nil {
		t.Fatalf("expected an http.request record; records: %v", recs)
	}
	if requestRecord.TraceID != "trace-secret-001" {
		t.Errorf("trace_id must be taken from the envelope, got %q", requestRecord.TraceID)
	}
}

// TestIntegration_HostileTraceIDEscapedThroughRealPath verifies that a hostile
// caller-supplied trace_id (newline, quotes, backslash, unicode) is emitted as
// properly escaped JSON and parses back to the exact original value.
func TestIntegration_HostileTraceIDEscapedThroughRealPath(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	buf := &bytes.Buffer{}
	server := newBufferTestServer(t, coreInstance, buf)
	defer server.Close()

	hostileTraceID := "trace-evil-\nwith\tcontrol-\"quotes\\backslashes-😀"

	// Marshal the envelope body with the hostile trace_id so the JSON is valid.
	body := `{
		"message_id": "msg-hostile-001",
		"trace_id": "` + strings.NewReplacer(
		`\`, `\\`,
		`"`, `\"`,
		"\n", `\n`,
		"\t", `\t`,
	).Replace(hostileTraceID) + `",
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
	defer resp.Body.Close()
	_, _ = io.ReadAll(resp.Body)

	output := strings.TrimSuffix(buf.String(), "\n")
	// No raw control bytes may appear inside a record line.
	if strings.ContainsAny(output, "\t\x00\x1b\n") {
		t.Errorf("raw control character leaked into emitted log: %q", output)
	}

	// At least one record parses back; the request record must carry the exact trace_id.
	var requestRecord *logging.LogRecord
	for _, rec := range parseBufferedRecords(t, output) {
		if rec.Event == "http.request" {
			requestRecord = rec
		}
	}
	if requestRecord == nil {
		t.Fatalf("expected an http.request record; records: %s", output)
	}
	if requestRecord.TraceID != hostileTraceID {
		t.Errorf("hostile trace_id did not round-trip:\n got %q\n want %q", requestRecord.TraceID, hostileTraceID)
	}
}
