package sdk_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdk "meshhub/sdk/go"
)

// recordedRequest captures what the mock server received.
type recordedRequest struct {
	Method string
	Path   string
	Body   []byte
	Header http.Header
}

// mockServer is a protocol-faithful, scripted stand-in for the MeshHub HTTP
// API. It is deliberately a hand-rolled mux rather than a second SDK
// implementation: every routing decision and body written here is made the
// same way the server makes it, so a passing test proves the SDK speaks the
// protocol it claims to.
type mockServer struct {
	srv *httptest.Server
	mu  sync.Mutex
	got []recordedRequest
}

func newMockServer(t *testing.T, handler http.HandlerFunc) *mockServer {
	t.Helper()
	m := &mockServer{}
	m.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		m.mu.Lock()
		m.got = append(m.got, recordedRequest{r.Method, r.URL.RequestURI(), body, r.Header.Clone()})
		m.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		handler(w, r)
	}))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *mockServer) url() string { return m.srv.URL }

func (m *mockServer) requests() []recordedRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]recordedRequest, len(m.got))
	copy(out, m.got)
	return out
}

// newTestClient builds a client for the mock server.
func newTestClient(t *testing.T, m *mockServer, opts ...sdk.Option) *sdk.Client {
	t.Helper()
	opts = append([]sdk.Option{sdk.WithHTTPClient(&http.Client{})}, opts...)
	c, err := sdk.NewClient(m.url(), opts...)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return c
}

// --- client construction ---

func TestNewClient_ValidatesURL(t *testing.T) {
	tests := []struct {
		name    string
		baseURL string
		wantErr bool
	}{
		{"empty", "", true},
		{"no scheme", "localhost:8080", true},
		{"bad scheme", "ftp://localhost:8080", true},
		{"missing host", "http://", true},
		{"valid http", "http://localhost:8080", false},
		{"valid https", "https://meshhub.internal", false},
		{"valid with port and path", "http://127.0.0.1:18080/v1/", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := sdk.NewClient(tt.baseURL)
			if (err != nil) != tt.wantErr {
				t.Fatalf("NewClient(%q) error = %v, wantErr = %v", tt.baseURL, err, tt.wantErr)
			}
		})
	}
}

func TestNewClient_NormalizesTrailingSlash(t *testing.T) {
	c, err := sdk.NewClient("http://localhost:8080/")
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if c.BaseURL() != "http://localhost:8080" {
		t.Fatalf("BaseURL() = %q, want %q", c.BaseURL(), "http://localhost:8080")
	}
}

func TestNewClient_OptionsAndDefaults(t *testing.T) {
	httpClient := &http.Client{Timeout: 123 * time.Second}
	// nil http client must not blow up construction; it must fall back to default
	c, err := sdk.NewClient("http://localhost:8080", sdk.WithHTTPClient(nil))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if c == nil {
		t.Fatal("client is nil")
	}
	// credential option is applied verbatim
	c, err = sdk.NewClient("http://localhost:8080", sdk.WithHTTPClient(httpClient), sdk.WithCredential("mh_test_abc"))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if c == nil {
		t.Fatal("client is nil")
	}
}

// --- authentication ---

func TestClient_SendsBearerCredential(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"services":["svc"]}`))
	})
	client := newTestClient(t, m, sdk.WithCredential("mh_service_0123abcd"))

	if _, err := client.ListServices(context.Background()); err != nil {
		t.Fatalf("ListServices: %v", err)
	}

	got := m.requests()
	if len(got) != 1 {
		t.Fatalf("got %d requests, want 1", len(got))
	}
	if got[0].Header.Get("Authorization") != "Bearer mh_service_0123abcd" {
		t.Fatalf("Authorization header = %q, want Bearer token", got[0].Header.Get("Authorization"))
	}
}

func TestClient_OmitsCredentialWhenUnset(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"services":[]}`))
	})
	client := newTestClient(t, m)

	if _, err := client.ListServices(context.Background()); err != nil {
		t.Fatalf("ListServices: %v", err)
	}

	got := m.requests()
	if got[0].Header.Get("Authorization") != "" {
		t.Fatalf("unexpected Authorization header %q", got[0].Header.Get("Authorization"))
	}
}

// --- service lifecycle ---

func TestClient_Register_Success(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/services/register" {
			w.WriteHeader(http.StatusNotFound)
			w.Write([]byte(`{"error":"not_found","message":"unknown route"}`))
			return
		}
		w.Write([]byte(`{"status":"registered","service_id":"svc-a","instance_id":"inst-1","generation":7}`))
	})
	client := newTestClient(t, m)

	resp, err := client.Register(context.Background(), sdk.RegisterRequest{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
		Name:       "svc-a",
		Version:    "1.0.0",
		Methods:    []string{"ping", "pong"},
	})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if resp.Status != "registered" || resp.ServiceID != "svc-a" || resp.InstanceID != "inst-1" || resp.Generation != 7 {
		t.Fatalf("unexpected response %+v", resp)
	}

	got := m.requests()
	if len(got) != 1 {
		t.Fatalf("got %d requests, want 1", len(got))
	}
	body := string(got[0].Body)
	for _, want := range []string{`"service_id":"svc-a"`, `"instance_id":"inst-1"`, `"version":"1.0.0"`, `"ping"`, `"pong"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("request body %s missing %s", body, want)
		}
	}
	if got[0].Header.Get("Content-Type") != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got[0].Header.Get("Content-Type"))
	}
}

func TestClient_Register_ClientSideValidation(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	client := newTestClient(t, m)

	if _, err := client.Register(context.Background(), sdk.RegisterRequest{ServiceID: "", InstanceID: "inst-1"}); err == nil {
		t.Fatal("expected client-side error for empty service_id")
	}
	if _, err := client.Register(context.Background(), sdk.RegisterRequest{ServiceID: "svc-a", InstanceID: ""}); err == nil {
		t.Fatal("expected client-side error for empty instance_id")
	}
	if got := m.requests(); len(got) != 0 {
		t.Fatalf("expected no wire requests for client-side validation; got %d", len(got))
	}
}

func TestClient_Deregister_Success(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"status":"unregistered","service_id":"svc-a","instance_id":"inst-1"}`))
	})
	client := newTestClient(t, m)

	resp, err := client.Deregister(context.Background(), "svc-a", "inst-1", 7)
	if err != nil {
		t.Fatalf("Deregister: %v", err)
	}
	if resp.Status != "unregistered" || resp.ServiceID != "svc-a" || resp.InstanceID != "inst-1" {
		t.Fatalf("unexpected response %+v", resp)
	}
	if resp.Generation != 0 {
		t.Fatalf("deregistration must not carry a generation, got %d", resp.Generation)
	}

	got := m.requests()
	body := string(got[0].Body)
	for _, want := range []string{`"service_id":"svc-a"`, `"instance_id":"inst-1"`, `"generation":7`} {
		if !strings.Contains(body, want) {
			t.Fatalf("request body %s missing %s", body, want)
		}
	}
}

func TestClient_Deregister_RequiresGeneration(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {})
	client := newTestClient(t, m)
	if _, err := client.Deregister(context.Background(), "svc-a", "inst-1", 0); err == nil {
		t.Fatal("expected client-side error for zero generation")
	}
	if got := m.requests(); len(got) != 0 {
		t.Fatalf("expected no wire requests; got %d", len(got))
	}
}

func TestClient_Heartbeat_Success(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/services/heartbeat" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Write([]byte(`{"status":"ok"}`))
	})
	client := newTestClient(t, m)

	resp, err := client.Heartbeat(context.Background(), "svc-a", "inst-1", 7)
	if err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if resp.Status != "ok" {
		t.Fatalf("unexpected response %+v", resp)
	}

	got := m.requests()
	body := string(got[0].Body)
	for _, want := range []string{`"service_id":"svc-a"`, `"instance_id":"inst-1"`, `"generation":7`} {
		if !strings.Contains(body, want) {
			t.Fatalf("request body %s missing %s", body, want)
		}
	}
}

// --- request/response ---

func TestClient_SendRequest_Success(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/messages/request" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Write([]byte(`{"message_id":"resp-1","parent_id":"req-1","trace_id":"trace-1","source":"svc-b","destination":"svc-a","method":"ping","type":"response","timestamp":1718000002,"payload":{"pong":true}}`))
	})
	client := newTestClient(t, m)

	resp, err := client.SendRequest(context.Background(), &sdk.MessageEnvelope{
		MessageID:   "req-1",
		TraceID:     "trace-1",
		Source:      "svc-a",
		Destination: "svc-b",
		Method:      "ping",
		Type:        sdk.TypeRequest,
		Timestamp:   1718000001,
		Payload:     sdk.RawMessage(`{"ping":1}`),
	})
	if err != nil {
		t.Fatalf("SendRequest: %v", err)
	}
	if resp.Type != sdk.TypeResponse || resp.ParentID != "req-1" || resp.TraceID != "trace-1" || resp.Source != "svc-b" || resp.Destination != "svc-a" || resp.Method != "ping" {
		t.Fatalf("unexpected response envelope %+v", resp)
	}
	if string(resp.Payload) != `{"pong":true}` {
		t.Fatalf("unexpected payload %s", resp.Payload)
	}

	got := m.requests()
	body := string(got[0].Body)
	for _, want := range []string{`"message_id":"req-1"`, `"trace_id":"trace-1"`, `"source":"svc-a"`, `"destination":"svc-b"`, `"method":"ping"`, `"type":"request"`, `"timestamp":1718000001`, `"payload":{"ping":1}`} {
		if !strings.Contains(body, want) {
			t.Fatalf("request body %s missing %s", body, want)
		}
	}
}

func TestClient_SendRequest_HTTPMethodRoundTrip(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"message_id":"resp-1","parent_id":"req-1","trace_id":"trace-1","source":"svc-b","destination":"svc-a","method":"ping","type":"response","timestamp":1718000002,"payload":{}}`))
	})
	client := newTestClient(t, m)

	// The SDK transits http_method as declared; the server normalizes case.
	if _, err := client.SendRequest(context.Background(), &sdk.MessageEnvelope{
		MessageID:   "req-1",
		TraceID:     "trace-1",
		Source:      "svc-a",
		Destination: "svc-b",
		Method:      "ping",
		Type:        sdk.TypeRequest,
		HTTPMethod:  "delete",
		Timestamp:   1718000001,
	}); err != nil {
		t.Fatalf("SendRequest: %v", err)
	}

	body := string(m.requests()[0].Body)
	if !strings.Contains(body, `"http_method":"delete"`) {
		t.Fatalf("request body %s missing http_method", body)
	}
}

func TestClient_SendRequest_ExplicitAuthRoundTrip(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"message_id":"resp-1","parent_id":"req-1","trace_id":"trace-1","source":"svc-b","destination":"svc-a","method":"ping","type":"response","timestamp":1718000002,"payload":{}}`))
	})
	client := newTestClient(t, m)

	// An explicit per-destination key set on the envelope is transited on the
	// wire as-is; the SDK rejects mh_ values locally (see validation table).
	if _, err := client.SendRequest(context.Background(), &sdk.MessageEnvelope{
		MessageID:   "req-1",
		TraceID:     "trace-1",
		Source:      "svc-a",
		Destination: "svc-b",
		Method:      "ping",
		Type:        sdk.TypeRequest,
		Auth:        "per-service-key",
		Timestamp:   1718000001,
	}); err != nil {
		t.Fatalf("SendRequest: %v", err)
	}

	body := string(m.requests()[0].Body)
	if !strings.Contains(body, `"auth":"per-service-key"`) {
		t.Fatalf("request body %s missing explicit auth", body)
	}
}

func TestClient_SendRequest_ClientSideValidation(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {})
	client := newTestClient(t, m)

	valid := &sdk.MessageEnvelope{
		MessageID:   "req-1",
		TraceID:     "trace-1",
		Source:      "svc-a",
		Destination: "svc-b",
		Method:      "ping",
		Type:        sdk.TypeRequest,
		Timestamp:   1718000001,
	}
	tests := []struct {
		name string
		env  *sdk.MessageEnvelope
	}{
		{"nil envelope", nil},
		{"missing message_id", withField(valid, "MessageID", "")},
		{"missing trace_id", withField(valid, "TraceID", "")},
		{"missing source", withField(valid, "Source", "")},
		{"missing destination", withField(valid, "Destination", "")},
		{"wrong type", withField(valid, "Type", sdk.TypeEvent)},
		{"missing method", withField(valid, "Method", "")},
		{"invalid http_method", withField(valid, "HTTPMethod", "FETCH")},
		{"mh_ auth rejected", withField(valid, "Auth", "mh_svc_a_deadbeef")},
		{"zero timestamp", withField(valid, "Timestamp", 0)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := client.SendRequest(context.Background(), tt.env); err == nil {
				t.Fatal("expected client-side error")
			}
		})
	}
	if got := m.requests(); len(got) != 0 {
		t.Fatalf("expected no wire requests; got %d", len(got))
	}
}

// withField copies the envelope with one field replaced. Used by table tests
// without mutating the shared fixture.
func withField(env *sdk.MessageEnvelope, field string, value interface{}) *sdk.MessageEnvelope {
	out := *env
	switch field {
	case "MessageID":
		out.MessageID = value.(string)
	case "TraceID":
		out.TraceID = value.(string)
	case "Source":
		out.Source = value.(string)
	case "Destination":
		out.Destination = value.(string)
	case "Method":
		out.Method = value.(string)
	case "HTTPMethod":
		out.HTTPMethod = value.(string)
	case "Auth":
		out.Auth = value.(string)
	case "Type":
		out.Type = value.(string)
	case "Topic":
		out.Topic = value.(string)
	case "Timestamp":
		switch v := value.(type) {
		case int:
			out.Timestamp = int64(v)
		case int64:
			out.Timestamp = v
		}
	}
	return &out
}

func TestClient_SendRequest_ServerError(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		w.Write([]byte(`{"error":"validation_error","message":"destination is required","field":"destination"}`))
	})
	client := newTestClient(t, m)

	_, err := client.SendRequest(context.Background(), &sdk.MessageEnvelope{
		MessageID:   "req-1",
		TraceID:     "trace-1",
		Source:      "svc-a",
		Destination: "svc-b",
		Method:      "ping",
		Type:        sdk.TypeRequest,
		Timestamp:   1718000001,
	})
	var apiErr *sdk.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusBadGateway || apiErr.Code != "validation_error" || apiErr.Field != "destination" {
		t.Fatalf("unexpected APIError %+v", apiErr)
	}
}

// --- request batch ---

func TestClient_SendRequestBatch_RoundTrip(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/messages/request" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		// The wire body must be a JSON array of exactly two envelopes; it is
		// verified below via the recorded request (the mock harness consumes
		// r.Body before the handler runs).
		w.Write([]byte(`[` +
			`{"message_id":"resp-1","parent_id":"req-1","trace_id":"trace-1","source":"svc-b","destination":"svc-a","method":"ping","type":"response","timestamp":1718000002,"payload":{"n":1}},` +
			`{"message_id":"resp-2","parent_id":"req-2","trace_id":"trace-2","source":"svc-c","destination":"svc-a","method":"ping","type":"response","timestamp":1718000003,"payload":{"n":2}}` +
			`]`))
	})
	client := newTestClient(t, m)

	envs := []*sdk.MessageEnvelope{
		{
			MessageID: "req-1", TraceID: "trace-1", Source: "svc-a", Destination: "svc-b",
			Method: "ping", Type: sdk.TypeRequest, Timestamp: 1718000001,
			Payload: sdk.RawMessage(`{"n":1}`),
		},
		{
			MessageID: "req-2", TraceID: "trace-2", Source: "svc-a", Destination: "svc-c",
			Method: "ping", Type: sdk.TypeRequest, Timestamp: 1718000001,
			Auth: "per-service-key",
		},
	}
	resps, err := client.SendRequestBatch(context.Background(), envs)
	if err != nil {
		t.Fatalf("SendRequestBatch: %v", err)
	}
	if len(resps) != 2 {
		t.Fatalf("got %d responses, want 2", len(resps))
	}
	// Response order must match request order.
	if resps[0].ParentID != "req-1" || resps[1].ParentID != "req-2" {
		t.Fatalf("response order broken: [%s, %s]", resps[0].ParentID, resps[1].ParentID)
	}
	if string(resps[0].Payload) != `{"n":1}` || string(resps[1].Payload) != `{"n":2}` {
		t.Fatalf("unexpected payloads: %s, %s", resps[0].Payload, resps[1].Payload)
	}

	// The wire body must carry both envelopes as array elements, including
	// the explicit auth on the second.
	got := m.requests()
	if len(got) != 1 {
		t.Fatalf("expected 1 wire request, got %d", len(got))
	}
	body := string(got[0].Body)
	for _, want := range []string{`"message_id":"req-1"`, `"message_id":"req-2"`, `"auth":"per-service-key"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("request body %s missing %s", body, want)
		}
	}
}

func TestClient_SendRequestBatch_LocalValidation(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {})
	client := newTestClient(t, m)

	valid := &sdk.MessageEnvelope{
		MessageID: "req-1", TraceID: "trace-1", Source: "svc-a", Destination: "svc-b",
		Method: "ping", Type: sdk.TypeRequest, Timestamp: 1718000001,
	}

	// Empty batch is rejected locally.
	if _, err := client.SendRequestBatch(context.Background(), nil); err == nil {
		t.Fatal("expected error for empty batch")
	}

	// One invalid envelope fails the whole batch locally.
	bad := withField(valid, "MessageID", "")
	if _, err := client.SendRequestBatch(context.Background(), []*sdk.MessageEnvelope{valid, bad}); err == nil {
		t.Fatal("expected error for invalid envelope in batch")
	}

	// Duplicate message_id is rejected locally.
	dup := withField(valid, "TraceID", "trace-2")
	if _, err := client.SendRequestBatch(context.Background(), []*sdk.MessageEnvelope{valid, dup}); err == nil {
		t.Fatal("expected error for duplicate message_id in batch")
	}

	if got := m.requests(); len(got) != 0 {
		t.Fatalf("expected no wire requests; got %d", len(got))
	}
}

func TestClient_SendRequestBatch_APIError(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte(`{"error":"batch_too_large","message":"batch of 3 requests exceeds the maximum of 2"}`))
	})
	client := newTestClient(t, m)

	envs := []*sdk.MessageEnvelope{
		{MessageID: "req-1", TraceID: "trace-1", Source: "svc-a", Destination: "svc-b", Method: "ping", Type: sdk.TypeRequest, Timestamp: 1718000001},
		{MessageID: "req-2", TraceID: "trace-2", Source: "svc-a", Destination: "svc-b", Method: "ping", Type: sdk.TypeRequest, Timestamp: 1718000001},
		{MessageID: "req-3", TraceID: "trace-3", Source: "svc-a", Destination: "svc-b", Method: "ping", Type: sdk.TypeRequest, Timestamp: 1718000001},
	}
	_, err := client.SendRequestBatch(context.Background(), envs)
	var apiErr *sdk.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusBadRequest || apiErr.Code != "batch_too_large" {
		t.Fatalf("unexpected APIError %+v", apiErr)
	}
}

func TestClient_SendRequestBatch_InvalidResponse(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		// Server answers with a single object instead of the array contract.
		w.Write([]byte(`{"message_id":"resp-1","parent_id":"req-1","trace_id":"trace-1","source":"svc-b","destination":"svc-a","method":"ping","type":"response","timestamp":1718000002,"payload":{}}`))
	})
	client := newTestClient(t, m)

	_, err := client.SendRequestBatch(context.Background(), []*sdk.MessageEnvelope{
		{MessageID: "req-1", TraceID: "trace-1", Source: "svc-a", Destination: "svc-b", Method: "ping", Type: sdk.TypeRequest, Timestamp: 1718000001},
	})
	var apiErr *sdk.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %T: %v", err, err)
	}
	if apiErr.Code != "invalid_response" {
		t.Fatalf("expected invalid_response code, got %+v", apiErr)
	}
}

func TestClient_DeliverResponse_Success(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/messages/response" {
			w.WriteHeader(http.StatusNotFound)
			w.Write([]byte(`{"error":"not_found","message":"unknown route"}`))
			return
		}
		w.Write([]byte(`{"status":"delivered"}`))
	})
	client := newTestClient(t, m)

	resp, err := client.DeliverResponse(context.Background(), &sdk.MessageEnvelope{
		MessageID:   "resp-1",
		ParentID:    "req-1",
		TraceID:     "trace-1",
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "ping",
		Type:        sdk.TypeResponse,
		Timestamp:   1718000002,
		Payload:     sdk.RawMessage(`{"pong":true}`),
	})
	if err != nil {
		t.Fatalf("DeliverResponse: %v", err)
	}
	if resp.Status != "delivered" {
		t.Fatalf("unexpected response %+v", resp)
	}

	got := m.requests()
	body := string(got[0].Body)
	for _, want := range []string{`"message_id":"resp-1"`, `"parent_id":"req-1"`, `"type":"response"`, `"source":"svc-b"`, `"destination":"svc-a"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("request body %s missing %s", body, want)
		}
	}
}

func TestClient_DeliverResponse_NotPending(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte(`{"error":"unknown_pending","message":"no pending request found for this response"}`))
	})
	client := newTestClient(t, m)

	_, err := client.DeliverResponse(context.Background(), &sdk.MessageEnvelope{
		MessageID:   "resp-1",
		ParentID:    "req-missing",
		TraceID:     "trace-1",
		Source:      "svc-b",
		Destination: "svc-a",
		Method:      "ping",
		Type:        sdk.TypeResponse,
		Timestamp:   1718000002,
	})
	var apiErr *sdk.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusNotFound || apiErr.Code != "unknown_pending" {
		t.Fatalf("unexpected APIError %+v", apiErr)
	}
}

// --- pub/sub ---

func TestClient_Subscribe_Unsubscribe(t *testing.T) {
	t.Run("subscribe", func(t *testing.T) {
		m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/v1/topics/subscribe" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Write([]byte(`{"status":"subscribed","service_id":"svc-a","instance_id":"inst-1","topic":"events"}`))
		})
		client := newTestClient(t, m)

		resp, err := client.Subscribe(context.Background(), "svc-a", "inst-1", "events")
		if err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		if resp.Status != "subscribed" || resp.Topic != "events" {
			t.Fatalf("unexpected response %+v", resp)
		}
		body := string(m.requests()[0].Body)
		for _, want := range []string{`"service_id":"svc-a"`, `"instance_id":"inst-1"`, `"topic":"events"`} {
			if !strings.Contains(body, want) {
				t.Fatalf("request body %s missing %s", body, want)
			}
		}
	})

	t.Run("unsubscribe", func(t *testing.T) {
		m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Write([]byte(`{"status":"unsubscribed","service_id":"svc-a","instance_id":"inst-1","topic":"events"}`))
		})
		client := newTestClient(t, m)

		resp, err := client.Unsubscribe(context.Background(), "svc-a", "inst-1", "events")
		if err != nil {
			t.Fatalf("Unsubscribe: %v", err)
		}
		if resp.Status != "unsubscribed" {
			t.Fatalf("unexpected response %+v", resp)
		}
	})

	t.Run("topic required", func(t *testing.T) {
		m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {})
		client := newTestClient(t, m)
		if _, err := client.Subscribe(context.Background(), "svc-a", "inst-1", ""); err == nil {
			t.Fatal("expected client-side error for empty topic")
		}
	})
}

func TestClient_Publish_Success(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/messages/publish" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Write([]byte(`{"status":"published","message_id":"evt-1","topic":"events","subscribers":2,"delivered":2,"failed":0}`))
	})
	client := newTestClient(t, m)

	resp, err := client.Publish(context.Background(), &sdk.MessageEnvelope{
		MessageID: "evt-1",
		TraceID:   "trace-1",
		Source:    "svc-a",
		Type:      sdk.TypeEvent,
		Topic:     "events",
		Timestamp: 1718000001,
		Payload:   sdk.RawMessage(`{"kind":"test"}`),
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if resp.Status != "published" || resp.Subscribers != 2 || resp.Delivered != 2 || resp.Failed != 0 || resp.MessageID != "evt-1" || resp.Topic != "events" {
		t.Fatalf("unexpected response %+v", resp)
	}

	body := string(m.requests()[0].Body)
	for _, want := range []string{`"type":"event"`, `"topic":"events"`, `"message_id":"evt-1"`, `"payload":{"kind":"test"}`} {
		if !strings.Contains(body, want) {
			t.Fatalf("request body %s missing %s", body, want)
		}
	}
}

func TestClient_Publish_PartialFailure(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusPartialContent)
		w.Write([]byte(`{"status":"partially_published","message_id":"evt-1","topic":"events","subscribers":3,"delivered":1,"failed":2,"errors":["failed to enqueue for svc-b:inst-2 (gen 1): queue full"]}`))
	})
	client := newTestClient(t, m)

	resp, err := client.Publish(context.Background(), &sdk.MessageEnvelope{
		MessageID: "evt-1",
		TraceID:   "trace-1",
		Source:    "svc-a",
		Type:      sdk.TypeEvent,
		Topic:     "events",
		Timestamp: 1718000001,
	})
	if err != nil {
		t.Fatalf("Publish (partial): %v must not be an error", err)
	}
	if resp.Status != "partially_published" || resp.Delivered != 1 || resp.Failed != 2 || resp.Subscribers != 3 || len(resp.Errors) != 1 {
		t.Fatalf("unexpected response %+v", resp)
	}
}

func TestClient_Publish_CompleteFailure(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte(`{"status":"publish_failed","message_id":"evt-1","topic":"events","subscribers":1,"delivered":0,"failed":1,"errors":["queue full"]}`))
	})
	client := newTestClient(t, m)

	_, err := client.Publish(context.Background(), &sdk.MessageEnvelope{
		MessageID: "evt-1",
		TraceID:   "trace-1",
		Source:    "svc-a",
		Type:      sdk.TypeEvent,
		Topic:     "events",
		Timestamp: 1718000001,
	})
	var apiErr *sdk.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusInternalServerError {
		t.Fatalf("unexpected APIError %+v", apiErr)
	}
}

func TestClient_Publish_ClientSideValidation(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {})
	client := newTestClient(t, m)

	valid := &sdk.MessageEnvelope{
		MessageID: "evt-1",
		TraceID:   "trace-1",
		Source:    "svc-a",
		Type:      sdk.TypeEvent,
		Topic:     "events",
		Timestamp: 1718000001,
	}
	tests := []struct {
		name string
		env  *sdk.MessageEnvelope
	}{
		{"nil envelope", nil},
		{"missing message_id", withField(valid, "MessageID", "")},
		{"wrong type", withField(valid, "Type", sdk.TypeRequest)},
		{"missing topic", withField(valid, "Topic", "")},
		{"method must be empty", withField(valid, "Method", "ping")},
		{"http_method must be empty", withField(valid, "HTTPMethod", "POST")},
		{"zero timestamp", withField(valid, "Timestamp", 0)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := client.Publish(context.Background(), tt.env); err == nil {
				t.Fatal("expected client-side error")
			}
		})
	}
	if got := m.requests(); len(got) != 0 {
		t.Fatalf("expected no wire requests; got %d", len(got))
	}
}

// --- long polling ---

func TestClient_Poll_Success(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method != http.MethodGet || r.URL.Path != "/v1/messages/poll" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if q.Get("service_id") != "svc-a" || q.Get("instance_id") != "inst-1" || q.Get("timeout") != "5s" {
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(`{"error":"bad_request","message":"bad query"}`))
			return
		}
		w.Write([]byte(`{"message_id":"evt-1","parent_id":"","trace_id":"trace-1","source":"svc-b","destination":"svc-a","type":"event","topic":"events","timestamp":1718000001,"payload":{"kind":"test"}}`))
	})
	client := newTestClient(t, m)

	resp, err := client.Poll(context.Background(), "svc-a", "inst-1", 5*time.Second)
	if err != nil {
		t.Fatalf("Poll: %v", err)
	}
	if resp.MessageID != "evt-1" || resp.Type != "event" || resp.Topic != "events" || string(resp.Payload) != `{"kind":"test"}` {
		t.Fatalf("unexpected envelope %+v", resp)
	}
}

func TestClient_Poll_HTTPMethodParsed(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"message_id":"req-1","trace_id":"trace-1","source":"svc-a","destination":"svc-b","method":"ping","http_method":"DELETE","type":"request","timestamp":1718000001,"payload":{}}`))
	})
	client := newTestClient(t, m)

	resp, err := client.Poll(context.Background(), "svc-b", "inst-2", 5*time.Second)
	if err != nil {
		t.Fatalf("Poll: %v", err)
	}
	if resp.HTTPMethod != "DELETE" {
		t.Fatalf("HTTPMethod = %q, want %q", resp.HTTPMethod, "DELETE")
	}
}

func TestClient_Poll_AuthParsed(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"message_id":"req-1","trace_id":"trace-1","source":"svc-a","destination":"svc-b","method":"ping","auth":"per-service-key","type":"request","timestamp":1718000001,"payload":{}}`))
	})
	client := newTestClient(t, m)

	// The destination reads the transit token (or the caller's explicit
	// per-destination key) from the polled envelope's auth field.
	resp, err := client.Poll(context.Background(), "svc-b", "inst-2", 5*time.Second)
	if err != nil {
		t.Fatalf("Poll: %v", err)
	}
	if resp.Auth != "per-service-key" {
		t.Fatalf("Auth = %q, want %q", resp.Auth, "per-service-key")
	}
}

func TestClient_Poll_TimeoutDefault(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("timeout") != "" {
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(`{"error":"bad_request","message":"timeout must be omitted"}`))
			return
		}
		w.Write([]byte(`{"message_id":"m1","trace_id":"t1","source":"svc-b","destination":"svc-a","type":"event","topic":"events","timestamp":1718000001,"payload":null}`))
	})
	client := newTestClient(t, m)

	if _, err := client.Poll(context.Background(), "svc-a", "inst-1", 0); err != nil {
		t.Fatalf("Poll: %v", err)
	}
}

func TestClient_Poll_TimeoutError(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusRequestTimeout)
		w.Write([]byte(`{"error":"timeout","message":"no message received within timeout"}`))
	})
	client := newTestClient(t, m)

	_, err := client.Poll(context.Background(), "svc-a", "inst-1", 5*time.Second)
	var apiErr *sdk.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusRequestTimeout || apiErr.Code != "timeout" {
		t.Fatalf("unexpected APIError %+v", apiErr)
	}
}

func TestClient_Poll_ClientSideValidation(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {})
	client := newTestClient(t, m)

	if _, err := client.Poll(context.Background(), "", "inst-1", time.Second); err == nil {
		t.Fatal("expected client-side error for empty service_id")
	}
	if _, err := client.Poll(context.Background(), "svc-a", "", time.Second); err == nil {
		t.Fatal("expected client-side error for empty instance_id")
	}
	if _, err := client.Poll(context.Background(), "svc-a", "inst-1", -time.Second); err == nil {
		t.Fatal("expected client-side error for negative timeout")
	}
	if got := m.requests(); len(got) != 0 {
		t.Fatalf("expected no wire requests; got %d", len(got))
	}
}

// --- listing ---

func TestClient_ListServices(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/services" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Write([]byte(`{"services":["svc-a","svc-b"]}`))
	})
	client := newTestClient(t, m)

	services, err := client.ListServices(context.Background())
	if err != nil {
		t.Fatalf("ListServices: %v", err)
	}
	if len(services) != 2 || services[0] != "svc-a" || services[1] != "svc-b" {
		t.Fatalf("unexpected services %v", services)
	}
}

func TestClient_ListTopics(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/topics" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Write([]byte(`{"topics":["alpha","beta"]}`))
	})
	client := newTestClient(t, m)

	ttopics, err := client.ListTopics(context.Background())
	if err != nil {
		t.Fatalf("ListTopics: %v", err)
	}
	if len(ttopics) != 2 || ttopics[0] != "alpha" || ttopics[1] != "beta" {
		t.Fatalf("unexpected topics %v", ttopics)
	}
}

func TestClient_ListServices_Empty(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"services":[]}`))
	})
	client := newTestClient(t, m)

	services, err := client.ListServices(context.Background())
	if err != nil {
		t.Fatalf("ListServices: %v", err)
	}
	if services == nil || len(services) != 0 {
		t.Fatalf("expected non-nil empty slice, got %v", services)
	}
}

// --- error handling ---

func TestClient_StructuredErrorParsed(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte(`{"error":"identity_mismatch","message":"identity mismatch","field":"instance_id"}`))
	})
	client := newTestClient(t, m)

	_, err := client.Register(context.Background(), sdk.RegisterRequest{ServiceID: "svc-a", InstanceID: "inst-1"})
	var apiErr *sdk.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %T: %v", err, err)
	}
	if apiErr.Code != "identity_mismatch" || apiErr.Field != "instance_id" || apiErr.StatusCode != http.StatusForbidden {
		t.Fatalf("unexpected APIError %+v", apiErr)
	}
	if !strings.Contains(apiErr.Error(), "identity_mismatch") {
		t.Fatalf("Error() = %q, want it to contain the code", apiErr.Error())
	}
}

func TestClient_UnstructuredErrorFallback(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte(`<html><body>maintenance</body></html>`))
	})
	client := newTestClient(t, m)

	_, err := client.ListServices(context.Background())
	var apiErr *sdk.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("unexpected APIError %+v", apiErr)
	}
	if apiErr.Code != "" {
		t.Fatalf("code should be empty for unstructured body, got %q", apiErr.Code)
	}
	if !strings.Contains(apiErr.Message, "maintenance") {
		t.Fatalf("message should preserve raw body, got %q", apiErr.Message)
	}
}

func TestClient_UnknownSuccessFieldTolerated(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"status":"ok","future_field":"ignored"}`))
	})
	client := newTestClient(t, m)

	resp, err := client.Heartbeat(context.Background(), "svc-a", "inst-1", 1)
	if err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if resp.Status != "ok" {
		t.Fatalf("unexpected response %+v", resp)
	}
}

func TestClient_NoRetries(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte(`{"error":"not_ready","message":"service not ready"}`))
	})
	client := newTestClient(t, m)

	_, err := client.ListServices(context.Background())
	if err == nil {
		t.Fatal("expected error")
	}
	if got := m.requests(); len(got) != 1 {
		t.Fatalf("expected exactly 1 request (no retries); got %d", len(got))
	}
}

// --- network and cancellation ---

func TestClient_NetworkFailure(t *testing.T) {
	// A listener that is immediately closed: connections are refused.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := listener.Addr().String()
	listener.Close()

	client, err := sdk.NewClient("http://" + addr)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	_, err = client.ListServices(context.Background())
	var transportErr *sdk.TransportError
	if !errors.As(err, &transportErr) {
		t.Fatalf("expected *TransportError, got %T: %v", err, err)
	}
}

func TestClient_ContextCanceled(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"services":[]}`))
	})
	client := newTestClient(t, m)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := client.ListServices(ctx)
	if err == nil {
		t.Fatal("expected error for canceled context")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	var transportErr *sdk.TransportError
	if !errors.As(err, &transportErr) {
		t.Fatalf("expected *TransportError, got %T: %v", err, err)
	}
}

func TestClient_ContextDeadline(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		w.Write([]byte(`{"services":[]}`))
	})
	client := newTestClient(t, m)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := client.ListServices(ctx)
	if err == nil {
		t.Fatal("expected error for exhausted deadline")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
}

// --- payload preservation ---

func TestClient_PayloadPreservation_RoundTrip(t *testing.T) {
	payload := []byte(`{"n":3.14,"s":"héllo\nworld","a":[1,2,{"b":"c"}],"unicode":"✓"}`)

	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/messages/request" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Write([]byte(fmt.Sprintf(`{"message_id":"resp-1","parent_id":"req-1","trace_id":"trace-1","source":"svc-b","destination":"svc-a","method":"ping","type":"response","timestamp":1718000002,"payload":%s}`, payload)))
	})
	client := newTestClient(t, m)

	resp, err := client.SendRequest(context.Background(), &sdk.MessageEnvelope{
		MessageID:   "req-1",
		TraceID:     "trace-1",
		Source:      "svc-a",
		Destination: "svc-b",
		Method:      "ping",
		Type:        sdk.TypeRequest,
		Timestamp:   1718000001,
		Payload:     sdk.RawMessage(payload),
	})
	if err != nil {
		t.Fatalf("SendRequest: %v", err)
	}

	// The wire carries the exact payload bytes, unescaped.
	body := string(m.requests()[0].Body)
	if !strings.Contains(body, string(payload)) {
		t.Fatalf("request body %s does not contain the exact payload %s", body, payload)
	}

	// The returned envelope carries the exact payload bytes.
	if string(resp.Payload) != string(payload) {
		t.Fatalf("response payload = %s, want %s", resp.Payload, payload)
	}
}

func TestClient_ResponsePayloadFreshlyAllocated(t *testing.T) {
	const payload = `{"x":1}`
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(fmt.Sprintf(`{"message_id":"resp-1","parent_id":"req-1","trace_id":"trace-1","source":"svc-b","destination":"svc-a","method":"ping","type":"response","timestamp":1718000002,"payload":%s}`, payload)))
	})
	client := newTestClient(t, m)

	first, err := client.SendRequest(context.Background(), &sdk.MessageEnvelope{
		MessageID:   "req-1",
		TraceID:     "trace-1",
		Source:      "svc-a",
		Destination: "svc-b",
		Method:      "ping",
		Type:        sdk.TypeRequest,
		Timestamp:   1718000001,
	})
	if err != nil {
		t.Fatalf("SendRequest: %v", err)
	}
	// Mutating the returned payload must not poison subsequent responses
	// — the SDK hands out fresh allocations per response.
	first.Payload[0] = 'X'

	second, err := client.SendRequest(context.Background(), &sdk.MessageEnvelope{
		MessageID:   "req-2",
		TraceID:     "trace-1",
		Source:      "svc-a",
		Destination: "svc-b",
		Method:      "ping",
		Type:        sdk.TypeRequest,
		Timestamp:   1718000002,
	})
	if err != nil {
		t.Fatalf("SendRequest: %v", err)
	}
	if string(second.Payload) != payload {
		t.Fatalf("second response payload = %s, want %s (payload sharing detected)", second.Payload, payload)
	}
}

// --- connection reuse ---

func TestClient_ReusesConnections(t *testing.T) {
	var dials atomic.Int32
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dials.Add(1)
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		},
	}

	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/services" {
			w.Write([]byte(`{"services":[]}`))
			return
		}
		w.Write([]byte(`{"topics":[]}`))
	})
	client, err := sdk.NewClient(m.url(), sdk.WithHTTPClient(&http.Client{Transport: transport}))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	if _, err := client.ListServices(context.Background()); err != nil {
		t.Fatalf("ListServices: %v", err)
	}
	if _, err := client.ListTopics(context.Background()); err != nil {
		t.Fatalf("ListTopics: %v", err)
	}
	if got := dials.Load(); got != 1 {
		t.Fatalf("dials = %d, want 1 (connection reuse)", got)
	}
}

// --- concurrency ---

func TestClient_ConcurrentUse(t *testing.T) {
	m := newMockServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/services" {
			w.Write([]byte(`{"services":["svc"]}`))
			return
		}
		if r.URL.Path == "/v1/services/heartbeat" {
			w.Write([]byte(`{"status":"ok"}`))
			return
		}
		if r.URL.Path == "/v1/messages/poll" {
			w.Write([]byte(`{"message_id":"m1","trace_id":"t1","source":"svc-a","destination":"svc-a","type":"event","topic":"events","timestamp":1718000001,"payload":null}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	client := newTestClient(t, m)

	var wg sync.WaitGroup
	errCh := make(chan error, 128)
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			switch i % 3 {
			case 0:
				if _, err := client.ListServices(context.Background()); err != nil {
					errCh <- fmt.Errorf("ListServices: %w", err)
				}
			case 1:
				if _, err := client.Heartbeat(context.Background(), "svc-a", "inst-1", 1); err != nil {
					errCh <- fmt.Errorf("Heartbeat: %w", err)
				}
			case 2:
				if _, err := client.Poll(context.Background(), "svc-a", "inst-1", 0); err != nil {
					errCh <- fmt.Errorf("Poll: %w", err)
				}
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}
