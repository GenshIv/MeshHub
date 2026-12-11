package http

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"testing"

	"meshhub/internal/core"
)

func readJSON(t *testing.T, resp *http.Response) string {
	t.Helper()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("failed to read response body: %v", err)
	}
	return string(body)
}

// TestErrorContract_CanonicalStructure verifies that all error responses use
// the canonical {"error": "<code>", "message": "<msg>"} structure.
func TestErrorContract_CanonicalStructure(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	tests := []struct {
		name       string
		method     string
		path       string
		body       string
		wantStatus int
	}{
		{"method not allowed", "GET", "/v1/services/register", "", 405},
		{"invalid JSON register", "POST", "/v1/services/register", `{"invalid": true}`, 400},
		{"missing service_id poll", "GET", "/v1/messages/poll?instance_id=inst-1", "", 400},
		{"unknown service lookup", "GET", "/v1/services/unknown-service", "", 404},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var req *http.Request
			if tc.body != "" {
				req, _ = http.NewRequest(tc.method, server.URL+tc.path, strings.NewReader(tc.body))
			} else {
				req, _ = http.NewRequest(tc.method, server.URL+tc.path, nil)
			}
			req.Header.Set("Content-Type", "application/json")

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				t.Errorf("expected status %d, got %d", tc.wantStatus, resp.StatusCode)
			}

			body := readJSON(t, resp)

			// Verify canonical structure: must have "error" field
			if !strings.Contains(body, `"error":`) {
				t.Errorf("response missing required 'error' field: %s", body)
			}
		})
	}
}

// TestErrorContract_TypedErrorMapping verifies that typed errors map to
// correct public error codes and HTTP status codes.
func TestErrorContract_TypedErrorMapping(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	tests := []struct {
		name       string
		method     string
		path       string
		body       string
		wantStatus int
		wantError  string
	}{
		{"not ready (stopped)", "POST", "/v1/services/register", `{"service_id":"s","instance_id":"i"}`, 503, "not_ready"},
	}

	// Test not ready after stop
	coreInstance.Stop(ctx)

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest(tc.method, server.URL+tc.path, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				t.Errorf("expected status %d, got %d", tc.wantStatus, resp.StatusCode)
			}

			body := readJSON(t, resp)
			if !strings.Contains(body, `"error":"`+tc.wantError+`"`) {
				t.Errorf("expected error code '%s', got: %s", tc.wantError, body)
			}
		})
	}
}

// TestErrorContract_ValidationErrors verifies validation error responses.
func TestErrorContract_ValidationErrors(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register a service for timeout validation test
	regBody := `{"service_id": "val-test", "instance_id": "val-inst-1"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("register failed: %v status=%d", err, resp.StatusCode)
	}
	regRespBytes, _ := io.ReadAll(resp.Body)

	// Extract generation from response using string parsing
	regStr := string(regRespBytes)
	var generation int64
	// Extract generation using regex
	genPattern := regexp.MustCompile(`"generation":(\d+)`)
	matches := genPattern.FindStringSubmatch(regStr)
	if len(matches) > 1 {
		fmt.Sscanf(matches[1], "%d", &generation)
	}

	// Heartbeat to make instance healthy
	hbBody := fmt.Sprintf(`{"service_id": "val-test", "instance_id": "val-inst-1", "generation": %d}`, generation)
	req, _ = http.NewRequest("POST", server.URL+"/v1/services/heartbeat", strings.NewReader(hbBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("heartbeat failed: %v status=%d", err, resp.StatusCode)
	}
	io.ReadAll(resp.Body)

	tests := []struct {
		name       string
		method     string
		path       string
		body       string
		wantStatus int
	}{
		{"malformed JSON", "POST", "/v1/services/register", `{invalid}`, 400},
		{"missing required field (service_id)", "POST", "/v1/services/register", `{"instance_id":"i"}`, 400},
		{"invalid timeout format", "GET", fmt.Sprintf("/v1/messages/poll?service_id=val-test&instance_id=val-inst-1&generation=%d&timeout=abc", generation), "", 400},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var req *http.Request
			if tc.body != "" {
				req, _ = http.NewRequest(tc.method, server.URL+tc.path, strings.NewReader(tc.body))
			} else {
				req, _ = http.NewRequest(tc.method, server.URL+tc.path, nil)
			}
			req.Header.Set("Content-Type", "application/json")

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				t.Errorf("expected status %d, got %d", tc.wantStatus, resp.StatusCode)
			}

			body := readJSON(t, resp)
			if !strings.Contains(body, `"error":`) {
				t.Errorf("response missing 'error' field: %v", body)
			}
		})
	}
}

// TestErrorContract_RegistryErrors verifies registry error responses.
func TestErrorContract_RegistryErrors(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	tests := []struct {
		name       string
		method     string
		path       string
		body       string
		wantStatus int
	}{
		{"unknown service lookup", "GET", "/v1/services/unknown-svc", "", 404},
		{"unknown instance lookup", "GET", "/v1/services/svc/unknown-inst", "", 404},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var req *http.Request
			if tc.body != "" {
				req, _ = http.NewRequest(tc.method, server.URL+tc.path, strings.NewReader(tc.body))
			} else {
				req, _ = http.NewRequest(tc.method, server.URL+tc.path, nil)
			}
			req.Header.Set("Content-Type", "application/json")

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				t.Errorf("expected status %d, got %d", tc.wantStatus, resp.StatusCode)
			}

			body := readJSON(t, resp)
			if !strings.Contains(body, `"error":"not_found"`) {
				t.Errorf("expected error code 'not_found', got: %s", body)
			}
		})
	}
}

// TestErrorContract_SuccessCompatibility verifies that successful responses
// remain unchanged.
func TestErrorContract_SuccessCompatibility(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Health check should return {"status": "ready"}
	resp, err := http.Get(server.URL + "/health")
	if err != nil {
		t.Fatalf("health request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	body := readJSON(t, resp)
	if !strings.Contains(body, `"status":"ready"`) {
		t.Errorf("expected status 'ready', got: %s", body)
	}

	// List services should return {"services": [...]}
	resp, err = http.Get(server.URL + "/v1/services")
	if err != nil {
		t.Fatalf("list services request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	body = readJSON(t, resp)
	if !strings.Contains(body, `"services":`) {
		t.Errorf("expected 'services' field in response")
	}
}

// TestErrorContract_InternalErrorSanitization verifies that internal errors
// do not expose implementation details.
func TestErrorContract_InternalErrorSanitization(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Send a request to an unregistered destination. Before the E-1 fix
	// (2026-12-07) this flattened to a generic 500 internal_error; it now
	// surfaces as a typed 404 not_found. The leak checks below still apply
	// to every error path.
	body := `{
		"message_id": "msg-internal-test",
		"trace_id": "trace-internal-test",
		"source": "svc-a",
		"destination": "svc-b",
		"type": "request",
		"method": "test",
		"timestamp": 1700000000,
		"payload": {}
	}`

	req, _ := http.NewRequest("POST", server.URL+"/v1/messages/request", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	// Unregistered destination is a typed 404 not_found (E-1 fixed).
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("expected 404 not_found, got %d", resp.StatusCode)
	}

	respBody := readJSON(t, resp)
	msg := respBody

	// Verify no stack traces or file paths in error message
	if strings.Contains(msg, "/") && strings.Contains(msg, ".go") {
		t.Errorf("error message contains file path: %s", msg)
	}
	if strings.Contains(msg, "goroutine") {
		t.Errorf("error message contains goroutine info: %s", msg)
	}
}

// TestErrorContract_LongPolling verifies Long Polling error responses.
func TestErrorContract_LongPolling(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register service
	regBody := `{"service_id": "lp-test", "instance_id": "lp-inst-1"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("register failed: %v status=%d", err, resp.StatusCode)
	}
	regRespBytes, _ := io.ReadAll(resp.Body)

	// Extract generation from response using string parsing
	regStr := string(regRespBytes)
	var generation int64
	// Extract generation using regex
	genPattern := regexp.MustCompile(`"generation":(\d+)`)
	matches := genPattern.FindStringSubmatch(regStr)
	if len(matches) > 1 {
		fmt.Sscanf(matches[1], "%d", &generation)
	}

	// Heartbeat to make instance healthy
	hbBody := fmt.Sprintf(`{"service_id": "lp-test", "instance_id": "lp-inst-1", "generation": %d}`, generation)
	req, _ = http.NewRequest("POST", server.URL+"/v1/services/heartbeat", strings.NewReader(hbBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("heartbeat failed: %v status=%d", err, resp.StatusCode)
	}
	io.ReadAll(resp.Body)

	// Poll with short timeout — should return not_found after timeout
	pollURL := fmt.Sprintf("%s/v1/messages/poll?service_id=lp-test&instance_id=lp-inst-1&generation=%d&timeout=500ms", server.URL, generation)
	req, _ = http.NewRequest("GET", pollURL, nil)

	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("poll request failed: %v", err)
	}
	defer resp.Body.Close()

	// Should be 408 (Request Timeout) or 404 (no messages) depending on error mapping
	if resp.StatusCode == 200 {
		body := readJSON(t, resp)
		if strings.Contains(body, `"error":"`) {
			t.Errorf("unexpected error in successful poll response: %s", body)
		}
	} else if resp.StatusCode == 404 || resp.StatusCode == 408 {
		body := readJSON(t, resp)
		if !strings.Contains(body, `"error":"not_found"`) && !strings.Contains(body, `"error":"timeout"`) {
			t.Errorf("expected error code 'not_found' or 'timeout', got: %s", body)
		}
	} else {
		t.Errorf("unexpected status %d for poll timeout", resp.StatusCode)
	}
}
