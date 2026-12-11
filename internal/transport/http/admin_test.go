package http

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"meshhub/internal/core"
	"meshhub/internal/registry"
)

// Test admin authentication
func TestAdmin_AuthenticationRequired(t *testing.T) {
	coreInstance := core.NewCore()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret-123"}
	server := NewServer(coreInstance, config, testLogger())

	// Register a service first
	regInfo := registry.ServiceInfo{
		ServiceID:  "orders",
		Name:       "orders-service",
		InstanceID: "orders-1",
	}
	if err := coreInstance.RegisterService(regInfo); err != nil {
		t.Fatalf("failed to register service: %v", err)
	}

	// Test without admin secret header
	req := httptest.NewRequest(http.MethodPost, "/v1/auth/register-client",
		strings.NewReader(`{"service_id":"orders","instance_id":"orders-1"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	server.handleRegisterClient(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 without admin secret, got %d", w.Code)
	}

	// Test with invalid admin secret
	req = httptest.NewRequest(http.MethodPost, "/v1/auth/register-client",
		strings.NewReader(`{"service_id":"orders","instance_id":"orders-1"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Secret", "wrong-secret")
	w = httptest.NewRecorder()
	server.handleRegisterClient(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 with wrong admin secret, got %d", w.Code)
	}

	// Test with valid admin secret
	req = httptest.NewRequest(http.MethodPost, "/v1/auth/register-client",
		strings.NewReader(`{"service_id":"orders","instance_id":"orders-1"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w = httptest.NewRecorder()
	server.handleRegisterClient(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200 with valid admin secret, got %d: %s", w.Code, w.Body.String())
	}
}

// Test credential provisioning
func TestAdmin_ProvisionCredential(t *testing.T) {
	coreInstance := core.NewCore()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret-123"}
	server := NewServer(coreInstance, config, testLogger())

	// Register a service first
	regInfo := registry.ServiceInfo{
		ServiceID:  "orders",
		Name:       "orders-service",
		InstanceID: "orders-1",
	}
	if err := coreInstance.RegisterService(regInfo); err != nil {
		t.Fatalf("failed to register service: %v", err)
	}

	// Provision credential
	req := httptest.NewRequest(http.MethodPost, "/v1/auth/register-client",
		strings.NewReader(`{"service_id":"orders","instance_id":"orders-1"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w := httptest.NewRecorder()
	server.handleRegisterClient(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}

	bodyStr := w.Body.String()
	if !strings.Contains(bodyStr, `"status":"issued"`) {
		t.Errorf("expected status 'issued', got: %s", bodyStr)
	}
	if !strings.Contains(bodyStr, `"api_key":"`) {
		t.Error("expected non-empty api_key in response")
	}

	// Verify the credential works by issuing directly through core and checking
	issued, err := coreInstance.IssueCredential("orders", "orders-1")
	if err != nil {
		// Duplicate issuance is expected - credential was already issued via HTTP
		if !strings.Contains(err.Error(), "already issued") {
			t.Errorf("unexpected error issuing credential: %v", err)
		}
	} else {
		err = coreInstance.VerifyCredential("orders", "orders-1", issued.Credential, 1)
		if err != nil {
			t.Errorf("issued credential failed verification: %v", err)
		}
	}

	// Verify admin secret is not in response
	if strings.Contains(w.Body.String(), "test-secret-123") {
		t.Error("admin secret found in response body")
	}
}

// Test provisioning for unregistered service succeeds (bootstrap lifecycle).
// Credentials can be issued before first registration (Stage 8.1.4 approved architecture).
func TestAdmin_ProvisionUnregisteredService(t *testing.T) {
	coreInstance := core.NewCore()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret-123"}
	server := NewServer(coreInstance, config, testLogger())

	req := httptest.NewRequest(http.MethodPost, "/v1/auth/register-client",
		strings.NewReader(`{"service_id":"unknown","instance_id":"unknown-1"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w := httptest.NewRecorder()
	server.handleRegisterClient(w, req)

	// Should succeed — credential issued for unregistered instance (bootstrap)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200 for unregistered service credential issuance, got %d", w.Code)
	}
}

// Test credential revocation
func TestAdmin_RevokeCredential(t *testing.T) {
	coreInstance := core.NewCore()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret-123"}
	server := NewServer(coreInstance, config, testLogger())

	// Register and provision
	regInfo := registry.ServiceInfo{
		ServiceID:  "orders",
		Name:       "orders-service",
		InstanceID: "orders-1",
	}
	if err := coreInstance.RegisterService(regInfo); err != nil {
		t.Fatalf("failed to register service: %v", err)
	}

	issued, err := coreInstance.IssueCredential("orders", "orders-1")
	if err != nil {
		t.Fatalf("failed to issue credential: %v", err)
	}

	// Verify credential works before revocation
	err = coreInstance.VerifyCredential("orders", "orders-1", issued.Credential, 1)
	if err != nil {
		t.Errorf("credential failed verification before revocation: %v", err)
	}

	// Revoke via HTTP endpoint
	req := httptest.NewRequest(http.MethodDelete, "/v1/auth/credentials/orders/orders-1", nil)
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w := httptest.NewRecorder()
	server.handleRevokeCredential(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 for revocation, got %d: %s", w.Code, w.Body.String())
	}

	bodyStr := w.Body.String()
	if !strings.Contains(bodyStr, `"status":"revoked"`) {
		t.Errorf("expected status 'revoked', got: %s", bodyStr)
	}

	// Verify credential fails after revocation
	err = coreInstance.VerifyCredential("orders", "orders-1", issued.Credential, 1)
	if err == nil {
		t.Error("credential still valid after revocation")
	}
}

// Test revocation without admin auth
func TestAdmin_RevokeWithoutAuth(t *testing.T) {
	coreInstance := core.NewCore()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret-123"}
	server := NewServer(coreInstance, config, testLogger())

	req := httptest.NewRequest(http.MethodDelete, "/v1/auth/credentials/orders/orders-1", nil)
	w := httptest.NewRecorder()
	server.handleRevokeCredential(w, req)

	if w.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 without admin secret, got %d", w.Code)
	}
}

// Test request validation
func TestAdmin_RequestValidation(t *testing.T) {
	coreInstance := core.NewCore()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret-123"}
	server := NewServer(coreInstance, config, testLogger())

	// Test missing fields
	req := httptest.NewRequest(http.MethodPost, "/v1/auth/register-client",
		strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w := httptest.NewRecorder()
	server.handleRegisterClient(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for missing fields, got %d", w.Code)
	}

	// Test malformed JSON
	req = httptest.NewRequest(http.MethodPost, "/v1/auth/register-client",
		strings.NewReader(`{"invalid"`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w = httptest.NewRecorder()
	server.handleRegisterClient(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for malformed JSON, got %d", w.Code)
	}

	// Test wrong HTTP method
	req = httptest.NewRequest(http.MethodGet, "/v1/auth/register-client", nil)
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w = httptest.NewRecorder()
	server.handleRegisterClient(w, req)
	if w.Code != http.StatusMethodNotAllowed {
		t.Errorf("expected 405 for GET, got %d", w.Code)
	}
}

// Test oversized request body
func TestAdmin_OversizedBody(t *testing.T) {
	coreInstance := core.NewCore()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret-123"}
	server := NewServer(coreInstance, config, testLogger())

	// Send body larger than 1KB limit
	largeBody := strings.Repeat("x", 2048)
	req := httptest.NewRequest(http.MethodPost, "/v1/auth/register-client",
		strings.NewReader(largeBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w := httptest.NewRecorder()
	server.handleRegisterClient(w, req)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("expected 413 for oversized body, got %d", w.Code)
	}
}

// Test duplicate issuance is rejected
func TestAdmin_DuplicateIssuance(t *testing.T) {
	coreInstance := core.NewCore()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret-123"}
	server := NewServer(coreInstance, config, testLogger())

	// Register service
	regInfo := registry.ServiceInfo{
		ServiceID:  "orders",
		Name:       "orders-service",
		InstanceID: "orders-1",
	}
	if err := coreInstance.RegisterService(regInfo); err != nil {
		t.Fatalf("failed to register service: %v", err)
	}

	// First issuance succeeds
	req := httptest.NewRequest(http.MethodPost, "/v1/auth/register-client",
		strings.NewReader(`{"service_id":"orders","instance_id":"orders-1"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w := httptest.NewRecorder()
	server.handleRegisterClient(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("first issuance failed: %d", w.Code)
	}

	// Second issuance should fail (duplicate)
	req = httptest.NewRequest(http.MethodPost, "/v1/auth/register-client",
		strings.NewReader(`{"service_id":"orders","instance_id":"orders-1"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w = httptest.NewRecorder()
	server.handleRegisterClient(w, req)
	if w.Code != http.StatusConflict {
		t.Errorf("expected 409 for duplicate issuance, got %d", w.Code)
	}
}

// Test instance isolation
func TestAdmin_InstanceIsolation(t *testing.T) {
	coreInstance := core.NewCore()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret-123"}
	server := NewServer(coreInstance, config, testLogger())

	// Register two instances of the same service
	for _, id := range []string{"orders-1", "orders-2"} {
		regInfo := registry.ServiceInfo{
			ServiceID:  "orders",
			Name:       "orders-service",
			InstanceID: id,
		}
		if err := coreInstance.RegisterService(regInfo); err != nil {
			t.Fatalf("failed to register service %s: %v", id, err)
		}
	}

	// Issue credentials for both
	issued1, err := coreInstance.IssueCredential("orders", "orders-1")
	if err != nil {
		t.Fatalf("failed to issue credential for orders-1: %v", err)
	}

	issued2, err := coreInstance.IssueCredential("orders", "orders-2")
	if err != nil {
		t.Fatalf("failed to issue credential for orders-2: %v", err)
	}

	// Verify each works for its own instance
	err = coreInstance.VerifyCredential("orders", "orders-1", issued1.Credential, 1)
	if err != nil {
		t.Errorf("orders-1 credential failed: %v", err)
	}

	err = coreInstance.VerifyCredential("orders", "orders-2", issued2.Credential, 1)
	if err != nil {
		t.Errorf("orders-2 credential failed: %v", err)
	}

	// Verify cross-instance fails
	err = coreInstance.VerifyCredential("orders", "orders-1", issued2.Credential, 1)
	if err == nil {
		t.Error("orders-2 credential verified for orders-1 (isolation breach)")
	}

	err = coreInstance.VerifyCredential("orders", "orders-2", issued1.Credential, 1)
	if err == nil {
		t.Error("orders-1 credential verified for orders-2 (isolation breach)")
	}

	// Revoke only orders-1
	req := httptest.NewRequest(http.MethodDelete, "/v1/auth/credentials/orders/orders-1", nil)
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w := httptest.NewRecorder()
	server.handleRevokeCredential(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("revocation failed: %d", w.Code)
	}

	// orders-1 should fail, orders-2 should still work
	err = coreInstance.VerifyCredential("orders", "orders-1", issued1.Credential, 1)
	if err == nil {
		t.Error("orders-1 credential still valid after revocation")
	}

	err = coreInstance.VerifyCredential("orders", "orders-2", issued2.Credential, 1)
	if err != nil {
		t.Errorf("orders-2 credential failed after orders-1 revocation: %v", err)
	}
}

// Test admin secret not exposed in logs or errors
func TestAdmin_SecretNotExposed(t *testing.T) {
	coreInstance := core.NewCore()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "super-secret-admin-key"}
	server := NewServer(coreInstance, config, testLogger())

	// Invalid secret should not reveal the correct one
	req := httptest.NewRequest(http.MethodPost, "/v1/auth/register-client",
		strings.NewReader(`{"service_id":"orders","instance_id":"orders-1"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Secret", "wrong")
	w := httptest.NewRecorder()
	server.handleRegisterClient(w, req)

	if strings.Contains(w.Body.String(), "super-secret-admin-key") {
		t.Error("admin secret exposed in error response")
	}
}

// Test concurrent provisioning
func TestAdmin_ConcurrentProvisioning(t *testing.T) {
	coreInstance := core.NewCore()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret-123"}
	server := NewServer(coreInstance, config, testLogger())

	// Register multiple instances
	for i := 0; i < 5; i++ {
		id := string(rune('1' + i))
		regInfo := registry.ServiceInfo{
			ServiceID:  "orders",
			Name:       "orders-service",
			InstanceID: "orders-" + id,
		}
		if err := coreInstance.RegisterService(regInfo); err != nil {
			t.Fatalf("failed to register service: %v", err)
		}
	}

	// Concurrent provisioning for different instances (all should succeed)
	done := make(chan bool, 5)
	for i := 0; i < 5; i++ {
		id := string(rune('1' + i))
		go func(instanceID string) {
			req := httptest.NewRequest(http.MethodPost, "/v1/auth/register-client",
				strings.NewReader(`{"service_id":"orders","instance_id":"`+instanceID+`"}`))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Admin-Secret", "test-secret-123")
			w := httptest.NewRecorder()
			server.handleRegisterClient(w, req)
			if w.Code != http.StatusOK {
				t.Errorf("concurrent provisioning failed for %s: %d", instanceID, w.Code)
			}
			done <- true
		}("orders-" + id)
	}

	for i := 0; i < 5; i++ {
		<-done
	}
}

// Test path parsing for revocation
func TestAdmin_RevokePathParsing(t *testing.T) {
	coreInstance := core.NewCore()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret-123"}
	server := NewServer(coreInstance, config, testLogger())

	// Invalid path (missing instance_id)
	req := httptest.NewRequest(http.MethodDelete, "/v1/auth/credentials/orders", nil)
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w := httptest.NewRecorder()
	server.handleRevokeCredential(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for invalid path, got %d", w.Code)
	}

	// Invalid path (extra segments)
	req = httptest.NewRequest(http.MethodDelete, "/v1/auth/credentials/orders/orders-1/extra", nil)
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w = httptest.NewRecorder()
	server.handleRevokeCredential(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for extra path segments, got %d", w.Code)
	}
}

// Test repeated revocation is idempotent
func TestAdmin_RepeatedRevocation(t *testing.T) {
	coreInstance := core.NewCore()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret-123"}
	server := NewServer(coreInstance, config, testLogger())

	// Register and provision
	regInfo := registry.ServiceInfo{
		ServiceID:  "orders",
		Name:       "orders-service",
		InstanceID: "orders-1",
	}
	if err := coreInstance.RegisterService(regInfo); err != nil {
		t.Fatalf("failed to register service: %v", err)
	}

	issued, err := coreInstance.IssueCredential("orders", "orders-1")
	if err != nil {
		t.Fatalf("failed to issue credential: %v", err)
	}

	// First revocation
	req := httptest.NewRequest(http.MethodDelete, "/v1/auth/credentials/orders/orders-1", nil)
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w := httptest.NewRecorder()
	server.handleRevokeCredential(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("first revocation failed: %d", w.Code)
	}

	// Second revocation (idempotent)
	req = httptest.NewRequest(http.MethodDelete, "/v1/auth/credentials/orders/orders-1", nil)
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w = httptest.NewRecorder()
	server.handleRevokeCredential(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("second revocation failed (not idempotent): %d", w.Code)
	}

	// Credential should still be invalid
	err = coreInstance.VerifyCredential("orders", "orders-1", issued.Credential, 1)
	if err == nil {
		t.Error("credential valid after repeated revocation")
	}
}

// Test body size limit enforcement
func TestAdmin_BodySizeLimit(t *testing.T) {
	coreInstance := core.NewCore()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret-123"}
	server := NewServer(coreInstance, config, testLogger())

	// Small body (well under limit) should work
	body := `{"service_id":"orders","instance_id":"orders-1"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/auth/register-client",
		strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w := httptest.NewRecorder()
	server.handleRegisterClient(w, req)
	// May fail due to instance not registered, but should not be 413
	if w.Code == http.StatusRequestEntityTooLarge {
		t.Errorf("small body rejected with 413: %d", w.Code)
	}

	// Over limit should be 413
	largeBody := `{"service_id":"orders","instance_id":"` + strings.Repeat("x", 2000) + `"}`
	req = httptest.NewRequest(http.MethodPost, "/v1/auth/register-client",
		strings.NewReader(largeBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Secret", "test-secret-123")
	w = httptest.NewRecorder()
	server.handleRegisterClient(w, req)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("expected 413 for over-limit body, got %d", w.Code)
	}
}
