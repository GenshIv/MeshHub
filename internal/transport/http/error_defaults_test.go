package http

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"meshhub/internal/core"
)

// These tests cover two HTTP-layer error defaults: 405 responses carry the
// Allow header (RFC 9110 §15.5.6), and unknown paths answer with the
// canonical JSON error contract instead of the Go mux plain-text default.

// TestErrorDefaults_MethodNotAllowedHasAllowHeader verifies that a wrong-method
// request gets a 405 with the Allow header naming the permitted method.
func TestErrorDefaults_MethodNotAllowedHasAllowHeader(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("core start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	ts := newPubSubTestServer(t, coreInstance)
	defer ts.Close()

	// /v1/messages/request accepts POST only.
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/messages/request", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", resp.StatusCode)
	}
	if got := resp.Header.Get("Allow"); got != "POST" {
		t.Errorf("Allow header = %q, want %q", got, "POST")
	}
	body := readJSON(t, resp)
	if !strings.Contains(body, `"error":"method_not_allowed"`) {
		t.Errorf("unexpected error contract: %s", body)
	}
}

// TestErrorDefaults_UnknownPathReturnsJSONNotFound verifies that paths no
// registered pattern matches are answered with the canonical JSON error
// contract, while registered routes still win over the "/" catch-all.
func TestErrorDefaults_UnknownPathReturnsJSONNotFound(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("core start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := NewServer(coreInstance, DefaultServerConfig(), testLogger())

	// Mirror the real server's catch-all wiring: ServeMux matches by pattern
	// specificity, so "/" only receives unmatched paths.
	mux := http.NewServeMux()
	mux.HandleFunc("/health", server.handleHealth)
	mux.HandleFunc("/", handleNotFound)
	ts := httptest.NewServer(mux)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/v1/nope")
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", resp.StatusCode)
	}
	body := readJSON(t, resp)
	if !strings.Contains(body, `"error":"not_found"`) {
		t.Errorf("unknown path must answer with canonical JSON error, got: %s", body)
	}
	if strings.Contains(body, "404 page not found") {
		t.Error("unknown path must not fall through to the Go mux plain-text default")
	}

	// Registered routes still win over the catch-all.
	resp2, err := http.Get(ts.URL + "/health")
	if err != nil {
		t.Fatalf("health request failed: %v", err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Errorf("registered route hijacked by catch-all: status %d", resp2.StatusCode)
	}
}
