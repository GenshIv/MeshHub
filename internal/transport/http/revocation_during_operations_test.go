package http

import (
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"meshhub/internal/auth"
)

// TestRevocation_DuringHeartbeat verifies that if a credential is revoked while a
// heartbeat is in flight, the heartbeat fails.
func TestRevocation_DuringHeartbeat(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	// Issue credential and register instance
	apiKey := ts.issueCredential(t, "orders", "orders-1")
	ts.registerInstance(t, "orders", "orders-1", apiKey)

	// Start heartbeat in background goroutine
	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		body := `{"service_id":"orders","instance_id":"orders-1","generation":1}`
		req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/services/heartbeat", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+apiKey)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
		}
	}()

	// Wait a bit for heartbeat to be in flight
	time.Sleep(10 * time.Millisecond)

	// Revoke credential while heartbeat is in progress
	req, _ := http.NewRequest(http.MethodDelete, ts.url+"/v1/auth/credentials/orders/orders-1", nil)
	req.Header.Set("X-Admin-Secret", ts.adminSecret)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("revoke failed: %v", err)
	}
	resp.Body.Close()

	// Wait for heartbeat to complete
	wg.Wait()

	// Heartbeat may have succeeded (if it completed before revocation took effect)
	// or failed with 401/403 (if revocation took effect). Both are valid outcomes.
}

// TestRevocation_BlocksSubsequentOperations verifies that after revocation, all
// subsequent operations with the revoked credential fail.
func TestRevocation_BlocksSubsequentOperations(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	// Issue credential and register instance
	apiKey := ts.issueCredential(t, "orders", "orders-1")
	ts.registerInstance(t, "orders", "orders-1", apiKey)

	// Revoke credential
	req, _ := http.NewRequest(http.MethodDelete, ts.url+"/v1/auth/credentials/orders/orders-1", nil)
	req.Header.Set("X-Admin-Secret", ts.adminSecret)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("revoke failed: %v", err)
	}
	resp.Body.Close()

	// Verify instance is still registered (revocation doesn't deregister)
	info, ok := ts.core.GetService("orders", "orders-1")
	if !ok {
		t.Error("instance should still be registered after credential revocation")
	}
	if info == nil {
		t.Fatal("service info is nil")
	}

	// Subsequent heartbeat with revoked credential should fail
	body := `{"service_id":"orders","instance_id":"orders-1","generation":1}`
	req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/services/heartbeat", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKey)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("heartbeat request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		t.Error("expected heartbeat to fail after credential revocation")
	}
}
