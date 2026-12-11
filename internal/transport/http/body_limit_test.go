package http

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"meshhub/internal/core"
)

func TestHTTP_BodyLimit_WithinLimit(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	server := NewServer(coreInstance, config, testLogger())

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/messages/request", server.handleMessageRequest)
	ts := httptest.NewServer(mux)
	defer ts.Close()

	// Small body — well within limit
	body := `{
		"message_id": "msg-small",
		"trace_id": "trace-small",
		"source": "svc-a",
		"destination": "svc-b",
		"type": "request",
		"method": "test",
		"timestamp": 1700000000,
		"payload": {"x": 1}
	}`

	req, err := http.NewRequest("POST", ts.URL+"/v1/messages/request", strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do failed: %v", err)
	}
	defer resp.Body.Close()
	io.ReadAll(resp.Body)

	// Should not be 413
	if resp.StatusCode == http.StatusRequestEntityTooLarge {
		t.Errorf("Small body should not trigger 413, got status %d", resp.StatusCode)
	}
}

func TestHTTP_BodyLimit_ExceedsLimit(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	// Set small limit for testing (1 KB)
	config := DefaultServerConfig()
	config.MaxBodySizeBytes = 1024
	server := NewServer(coreInstance, config, testLogger())

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/messages/request", server.handleMessageRequest)
	ts := httptest.NewServer(mux)
	defer ts.Close()

	// Create body larger than 1 KB
	largePayload := strings.Repeat("x", 2048)
	body := `{
		"message_id": "msg-large",
		"trace_id": "trace-large",
		"source": "svc-a",
		"destination": "svc-b",
		"type": "request",
		"method": "test",
		"timestamp": 1700000000,
		"payload": {"data": "` + largePayload + `"}
	}`

	req, err := http.NewRequest("POST", ts.URL+"/v1/messages/request", strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do failed: %v", err)
	}
	defer resp.Body.Close()
	io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Errorf("Expected 413 for large body, got status %d", resp.StatusCode)
	}
}

func TestHTTP_BodyLimit_ErrorNotMisclassifiedAsJSON(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.MaxBodySizeBytes = 100 // Very small limit
	server := NewServer(coreInstance, config, testLogger())

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/messages/request", server.handleMessageRequest)
	ts := httptest.NewServer(mux)
	defer ts.Close()

	// Body that exceeds limit — should be 413, not 400 (invalid JSON)
	body := `{
		"message_id": "msg-limit-test",
		"trace_id": "trace-limit-test",
		"source": "svc-a",
		"destination": "svc-b",
		"type": "request",
		"method": "test",
		"timestamp": 1700000000,
		"payload": {"data": "` + strings.Repeat("y", 500) + `"}
	}`

	req, err := http.NewRequest("POST", ts.URL+"/v1/messages/request", strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do failed: %v", err)
	}
	defer resp.Body.Close()
	io.ReadAll(resp.Body)

	// Must be 413, not 400
	if resp.StatusCode == http.StatusBadRequest {
		t.Errorf("Body limit error misclassified as 400 (invalid JSON)")
	}
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Errorf("Expected 413, got status %d", resp.StatusCode)
	}
}
