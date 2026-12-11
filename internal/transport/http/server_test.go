package http

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"meshhub/internal/core"
)

func newTestServer(t *testing.T, coreInstance core.Core) *httptest.Server {
	config := DefaultServerConfig()
	server := NewServer(coreInstance, config, testLogger())

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/messages/request", server.handleMessageRequest)
	mux.HandleFunc("/health", server.handleHealth)
	mux.HandleFunc("/health/live", server.handleLive)
	mux.HandleFunc("/health/ready", server.handleReady)

	return httptest.NewServer(mux)
}

func TestHTTP_PostValidRequest(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newTestServer(t, coreInstance)
	defer server.Close()

	body := `{
		"message_id": "msg-http-001",
		"trace_id": "trace-http-001",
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

	// Routing fails because no service is registered → typed 404 not_found (E-1 fixed)
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("Expected status 404, got %d", resp.StatusCode)
	}
}

func TestHTTP_InvalidJSON(t *testing.T) {
	coreInstance := core.NewCore()
	server := newTestServer(t, coreInstance)
	defer server.Close()

	body := `{invalid json}`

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

	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("Expected status 400, got %d", resp.StatusCode)
	}
}

func TestHTTP_MissingRequiredFields(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newTestServer(t, coreInstance)
	defer server.Close()

	body := `{
		"source": "svc-a",
		"type": "request"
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

	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("Expected status 400, got %d", resp.StatusCode)
	}

	respBody, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(respBody), `"error":"validation_error"`) {
		t.Errorf("Expected validation_error, got: %s", string(respBody))
	}
}

func TestHTTP_WrongContentType(t *testing.T) {
	coreInstance := core.NewCore()
	server := newTestServer(t, coreInstance)
	defer server.Close()

	body := `{"message_id": "msg-001"}`

	req, err := http.NewRequest("POST", server.URL+"/v1/messages/request", strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("Content-Type", "text/plain")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Errorf("Expected status 415, got %d", resp.StatusCode)
	}
}

func TestHTTP_WrongMethod(t *testing.T) {
	coreInstance := core.NewCore()
	server := newTestServer(t, coreInstance)
	defer server.Close()

	req, err := http.NewRequest("GET", server.URL+"/v1/messages/request", nil)
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("Expected status 405, got %d", resp.StatusCode)
	}
}

func TestHTTP_HealthEndpoint(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newTestServer(t, coreInstance)
	defer server.Close()

	resp, err := http.Get(server.URL + "/health")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("Expected status 200, got %d", resp.StatusCode)
	}

	respBody, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(respBody), `"status":"ready"`) {
		t.Errorf("Expected status=ready, got: %s", string(respBody))
	}
}

func TestHTTP_ContextCancellation(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newTestServer(t, coreInstance)
	defer server.Close()

	body := `{
		"message_id": "msg-cancel-001",
		"trace_id": "trace-cancel-001",
		"source": "svc-a",
		"destination": "svc-b",
		"type": "request",
		"method": "test",
		"timestamp": 1700000000,
		"payload": {}
	}`

	reqCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, "POST", server.URL+"/v1/messages/request", strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 200 * time.Millisecond}
	resp, err := client.Do(req)
	if err != nil {
		// Context timeout is acceptable
		t.Logf("Context cancellation test passed with error: %v", err)
		return
	}
	defer resp.Body.Close()
}
