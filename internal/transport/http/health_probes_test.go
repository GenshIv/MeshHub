package http

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"meshhub/internal/auth"
	"meshhub/internal/core"
)

// getHealthProbe is a small helper that issues a GET request against the test
// server and returns the response. It must not follow redirects or mutate
// state — it only observes what the handler returned.
func getHealthProbe(t *testing.T, url string) (int, string, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("failed to read response body: %v", err)
	}
	return resp.StatusCode, resp.Header.Get("Content-Type"), string(body)
}

// TestHealthProbe_LivenessBeforeStartup verifies the liveness probe is
// successful even before the Core has started: it reports process liveness,
// which must not depend on application readiness.
func TestHealthProbe_LivenessBeforeStartup(t *testing.T) {
	coreInstance := core.NewCore() // intentionally never started

	server := newTestServer(t, coreInstance)
	defer server.Close()

	status, contentType, body := getHealthProbe(t, server.URL+"/health/live")
	if status != http.StatusOK {
		t.Errorf("expected status 200, got %d (body: %s)", status, body)
	}
	if contentType != "application/json" {
		t.Errorf("expected content type application/json, got %s", contentType)
	}
	if !strings.Contains(body, `"status":"alive"`) {
		t.Errorf("expected body to report status=alive, got: %s", body)
	}
}

// TestHealthProbe_ReadinessBeforeStartup verifies the readiness probe reports
// 503 before the Core has started (admission not open yet).
func TestHealthProbe_ReadinessBeforeStartup(t *testing.T) {
	coreInstance := core.NewCore() // intentionally never started

	server := newTestServer(t, coreInstance)
	defer server.Close()

	status, _, body := getHealthProbe(t, server.URL+"/health/ready")
	if status != http.StatusServiceUnavailable {
		t.Errorf("expected status 503, got %d (body: %s)", status, body)
	}
	if !strings.Contains(body, `"error":"not_ready"`) {
		t.Errorf("expected canonical not_ready error body, got: %s", body)
	}
	if !strings.Contains(body, `"message":"service not ready"`) {
		t.Errorf("expected canonical not_ready message, got: %s", body)
	}
}

// TestHealthProbe_BothAfterStartup verifies both probes report 200 once the
// Core is running, with the expected bodies.
func TestHealthProbe_BothAfterStartup(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newTestServer(t, coreInstance)
	defer server.Close()

	// Liveness
	status, _, body := getHealthProbe(t, server.URL+"/health/live")
	if status != http.StatusOK {
		t.Errorf("liveness: expected status 200, got %d (body: %s)", status, body)
	}
	if !strings.Contains(body, `"status":"alive"`) {
		t.Errorf("liveness: expected body status=alive, got: %s", body)
	}

	// Readiness
	status, _, body = getHealthProbe(t, server.URL+"/health/ready")
	if status != http.StatusOK {
		t.Errorf("readiness: expected status 200, got %d (body: %s)", status, body)
	}
	if !strings.Contains(body, `"status":"ready"`) {
		t.Errorf("readiness: expected body status=ready, got: %s", body)
	}
}

// TestHealthProbe_LivenessDuringShutdown verifies that liveness stays 200
// while the Core is shutting down and the HTTP server is still able to
// respond — liveness must not depend on readiness or on shutdown progress.
func TestHealthProbe_LivenessDuringShutdown(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx) // idempotent; Stop is called explicitly below

	server := newTestServer(t, coreInstance)
	defer server.Close()

	// Sanity: server is serving before shutdown begins.
	if status, _, _ := getHealthProbe(t, server.URL+"/health/live"); status != http.StatusOK {
		t.Fatalf("pre-shutdown sanity check: expected 200, got %d", status)
	}

	// Begin graceful shutdown of the Core: admission closes immediately
	// (ready flips to false) while the HTTP server stays up.
	if err := coreInstance.Stop(ctx); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	// The HTTP server is still able to respond.
	status, _, body := getHealthProbe(t, server.URL+"/health/live")
	if status != http.StatusOK {
		t.Errorf("liveness during shutdown: expected status 200, got %d (body: %s)", status, body)
	}
	if !strings.Contains(body, `"status":"alive"`) {
		t.Errorf("liveness during shutdown: expected body status=alive, got: %s", body)
	}
}

// TestHealthProbe_ReadinessAfterAdmissionClosed verifies that readiness reports
// 503 once shutdown has begun (admission closed).
func TestHealthProbe_ReadinessAfterAdmissionClosed(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx) // idempotent; Stop is called explicitly below

	server := newTestServer(t, coreInstance)
	defer server.Close()

	if err := coreInstance.Stop(ctx); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	status, _, body := getHealthProbe(t, server.URL+"/health/ready")
	if status != http.StatusServiceUnavailable {
		t.Errorf("expected status 503 after admission closed, got %d (body: %s)", status, body)
	}
	if !strings.Contains(body, `"error":"not_ready"`) {
		t.Errorf("expected canonical not_ready error body, got: %s", body)
	}
}

// TestHealthProbe_HealthEndpointBackwardCompatibility verifies the legacy
// /health endpoint keeps its exact behavior: 200 + {"status":"ready"} when
// ready, and the canonical 503 body when not ready.
func TestHealthProbe_HealthEndpointBackwardCompatibility(t *testing.T) {
	ctx := context.Background()

	// Ready: 200 + status=ready
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newTestServer(t, coreInstance)
	defer server.Close()

	status, _, body := getHealthProbe(t, server.URL+"/health")
	if status != http.StatusOK {
		t.Errorf("expected status 200, got %d (body: %s)", status, body)
	}
	if !strings.Contains(body, `"status":"ready"`) {
		t.Errorf("expected body status=ready, got: %s", body)
	}

	// Not ready: 503 + canonical error body
	t.Run("not_ready", func(t *testing.T) {
		notReadyCore := core.NewCore() // never started
		server2 := newTestServer(t, notReadyCore)
		defer server2.Close()

		status, _, body := getHealthProbe(t, server2.URL+"/health")
		if status != http.StatusServiceUnavailable {
			t.Errorf("expected status 503, got %d (body: %s)", status, body)
		}
		if !strings.Contains(body, `"error":"not_ready"`) {
			t.Errorf("expected canonical not_ready error body, got: %s", body)
		}
		if !strings.Contains(body, `"message":"service not ready"`) {
			t.Errorf("expected canonical not_ready message, got: %s", body)
		}
	})
}

// TestHealthProbe_NoAuthRequired exercises both new endpoints through the full
// production middleware stack (auth middleware) in every auth phase, with no
// credentials — they must be anonymous.
func TestHealthProbe_NoAuthRequired(t *testing.T) {
	for _, phase := range []auth.AuthPhase{auth.PhaseObserve, auth.PhaseProtected, auth.PhaseFull} {
		t.Run(fmt.Sprintf("phase_%d", phase), func(t *testing.T) {
			ts := setupAuthIntegrationTest(t, phase)
			defer ts.close()

			status, _, liveBody := getHealthProbe(t, ts.url+"/health/live")
			if status != http.StatusOK {
				t.Errorf("liveness: expected status 200, got %d (body: %s)", status, liveBody)
			}
			if !strings.Contains(liveBody, `"status":"alive"`) {
				t.Errorf("liveness: expected body status=alive, got: %s", liveBody)
			}

			status, _, readyBody := getHealthProbe(t, ts.url+"/health/ready")
			if status != http.StatusOK {
				t.Errorf("readiness: expected status 200, got %d (body: %s)", status, readyBody)
			}
			if !strings.Contains(readyBody, `"status":"ready"`) {
				t.Errorf("readiness: expected body status=ready, got: %s", readyBody)
			}
		})
	}
}

// TestHealthProbe_ShutdownAfterStartupReads checks that the probe endpoints do
// not mutate lifecycle state: calling them must leave the Core ready.
func TestHealthProbe_DoesNotMutateState(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newTestServer(t, coreInstance)
	defer server.Close()

	for i := 0; i < 3; i++ {
		getHealthProbe(t, server.URL+"/health/live")
		getHealthProbe(t, server.URL+"/health/ready")
		getHealthProbe(t, server.URL+"/health")
	}

	if !coreInstance.IsReady() {
		t.Errorf("expected core to remain ready after probe traffic")
	}
}
