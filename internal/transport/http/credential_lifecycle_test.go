package http

import (
	"net/http"
	"strings"
	"testing"

	"meshhub/internal/auth"
)

// TestCredentialLifecycle_UseAfterReregistration verifies that a credential issued
// for an identity can be used across deregistration/re-registration cycles.
func TestCredentialLifecycle_UseAfterReregistration(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	// Issue credential and register instance
	apiKey := ts.issueCredential(t, "orders", "orders-1")
	ts.registerInstance(t, "orders", "orders-1", apiKey)

	// Heartbeat to make healthy
	body := `{"service_id":"orders","instance_id":"orders-1","generation":1}`
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/services/heartbeat", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("heartbeat failed: %v", err)
	}
	resp.Body.Close()

	// Deregister
	body = `{"service_id":"orders","instance_id":"orders-1","generation":1}`
	req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/services/unregister", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKey)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("unregister failed: %v", err)
	}
	resp.Body.Close()

	// Re-register with same credential
	status := ts.registerInstance(t, "orders", "orders-1", apiKey)
	if status != http.StatusOK {
		t.Errorf("re-registration failed: status %d", status)
	}

	// Verify instance is registered
	info, ok := ts.core.GetService("orders", "orders-1")
	if !ok {
		t.Error("instance should be registered after re-registration")
	}
	if info != nil && info.Generation != 2 {
		t.Errorf("expected generation 2, got %d", info.Generation)
	}
}

// TestCredentialLifecycle_RevocationBlocksAccess verifies that a revoked credential
// can no longer be used for any operation.
func TestCredentialLifecycle_RevocationBlocksAccess(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	// Issue credential and register instance
	apiKey := ts.issueCredential(t, "orders", "orders-1")
	ts.registerInstance(t, "orders", "orders-1", apiKey)

	// Revoke the credential (DELETE method with service_id/instance_id path)
	req, _ := http.NewRequest(http.MethodDelete, ts.url+"/v1/auth/credentials/orders/orders-1", nil)
	req.Header.Set("X-Admin-Secret", ts.adminSecret)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("revoke failed: %v", err)
	}
	resp.Body.Close()

	// Try to use revoked credential for heartbeat — should fail with 403
	body := `{"service_id":"orders","instance_id":"orders-1","generation":1}`
	req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/services/heartbeat", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKey)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("heartbeat request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
		t.Errorf("expected 401 or 403 for revoked credential, got %d", resp.StatusCode)
	}
}

// TestCredentialLifecycle_CredentialRotation verifies that after revoking an old
// credential and issuing a new one, the new credential works.
func TestCredentialLifecycle_CredentialRotation(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	// Issue initial credential
	oldAPIKey := ts.issueCredential(t, "orders", "orders-1")

	// Register instance with old credential
	ts.registerInstance(t, "orders", "orders-1", oldAPIKey)

	// Revoke old credential (DELETE method with service_id/instance_id path)
	req, _ := http.NewRequest(http.MethodDelete, ts.url+"/v1/auth/credentials/orders/orders-1", nil)
	req.Header.Set("X-Admin-Secret", ts.adminSecret)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("revoke old credential failed: %v", err)
	}
	resp.Body.Close()

	// Old credential should now fail
	body := `{"service_id":"orders","instance_id":"orders-1","generation":1}`
	req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/services/heartbeat", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+oldAPIKey)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("heartbeat request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
		t.Errorf("expected 401 or 403 for revoked old credential, got %d", resp.StatusCode)
	}

	// Issue new credential and verify it works
	newAPIKey := ts.issueCredential(t, "orders", "orders-1")
	body = `{"service_id":"orders","instance_id":"orders-1","generation":1}`
	req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/services/heartbeat", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+newAPIKey)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("heartbeat request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200 for new credential, got %d", resp.StatusCode)
	}
}

// TestCredentialLifecycle_DifferentIdentitiesHaveSeparateCredentials verifies that
// credentials issued for different identities are independent.
func TestCredentialLifecycle_DifferentIdentitiesHaveSeparateCredentials(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	// Issue credentials for two different identities
	apiKeyA := ts.issueCredential(t, "orders", "orders-1")
	apiKeyB := ts.issueCredential(t, "payments", "payments-1")

	if apiKeyA == apiKeyB {
		t.Error("credentials for different identities should be different")
	}

	// Register both instances
	ts.registerInstance(t, "orders", "orders-1", apiKeyA)
	ts.registerInstance(t, "payments", "payments-1", apiKeyB)

	// Revoke credential A — should not affect credential B
	req, _ := http.NewRequest(http.MethodDelete, ts.url+"/v1/auth/credentials/orders/orders-1", nil)
	req.Header.Set("X-Admin-Secret", ts.adminSecret)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("revoke failed: %v", err)
	}
	resp.Body.Close()

	// Credential B should still work
	body := `{"service_id":"payments","instance_id":"payments-1","generation":1}`
	req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/services/heartbeat", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyB)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("heartbeat request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200 for unaffected credential B, got %d", resp.StatusCode)
	}
}
