package http

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	sj "github.com/GenshIv/silentjson/v2"
	"meshhub/internal/auth"
	"meshhub/internal/core"
	"meshhub/internal/messaging"
)

// authTestServer wraps a Server and httptest.Server for integration testing.
type authTestServer struct {
	server      *Server
	testServer  *httptest.Server
	core        core.Core
	adminSecret string
	url         string
}

// setupAuthIntegrationTest creates a full HTTP server with authentication middleware.
func setupAuthIntegrationTest(t *testing.T, phase auth.AuthPhase) *authTestServer {
	t.Helper()
	coreInstance := core.NewCore()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret-123"}
	config.AuthPhase = phase
	server := NewServer(coreInstance, config, testLogger())

	// Build the mux with middleware manually for httptest
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/messages/request", server.handleMessageRequest)
	mux.HandleFunc("/v1/messages/response", server.handleMessageResponse)
	mux.HandleFunc("/v1/messages/poll", server.handlePollQueue)
	mux.HandleFunc("/v1/messages/publish", server.handlePublishEvent)
	mux.HandleFunc("/v1/services/register", server.handleRegister)
	mux.HandleFunc("/v1/services/heartbeat", server.handleHeartbeat)
	mux.HandleFunc("/v1/services/unregister", server.handleUnregister)
	mux.HandleFunc("/v1/services/", server.handleServiceGet)
	mux.HandleFunc("/v1/services", server.handleServiceGet)
	mux.HandleFunc("/v1/topics/subscribe", server.handleSubscribe)
	mux.HandleFunc("/v1/topics/unsubscribe", server.handleUnsubscribe)
	mux.HandleFunc("/v1/topics/subscriptions", server.handleListSubscriptions)
	mux.HandleFunc("/v1/topics/", server.handleTopicGet)
	mux.HandleFunc("/v1/topics", server.handleTopicGet)
	mux.HandleFunc("/health", server.handleHealth)
	mux.HandleFunc("/health/live", server.handleLive)
	mux.HandleFunc("/health/ready", server.handleReady)
	if config.Admin != nil {
		mux.HandleFunc("/v1/auth/register-client", server.handleRegisterClient)
		mux.HandleFunc("/v1/auth/credentials/", server.handleRevokeCredential)
	}

	var handler http.Handler = mux
	if server.authMiddleware != nil {
		handler = server.authMiddleware(mux)
	}

	testServer := httptest.NewServer(handler)

	return &authTestServer{
		server:      server,
		testServer:  testServer,
		core:        coreInstance,
		adminSecret: "test-secret-123",
		url:         testServer.URL,
	}
}

func (ts *authTestServer) close() {
	ts.testServer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ts.core.Stop(ctx)
}

// issueCredential issues a credential via admin endpoint.
func (ts *authTestServer) issueCredential(t *testing.T, serviceID, instanceID string) string {
	t.Helper()
	body := fmt.Sprintf(`{"service_id":"%s","instance_id":"%s"}`, serviceID, instanceID)
	req, err := http.NewRequest(http.MethodPost, ts.url+"/v1/auth/register-client", strings.NewReader(body))
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Secret", ts.adminSecret)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("failed to issue credential: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		buf := new(bytes.Buffer)
		buf.ReadFrom(resp.Body)
		t.Fatalf("credential issuance failed: status %d, body %s", resp.StatusCode, buf.String())
	}

	bodyBytes, _ := io.ReadAll(resp.Body)
	var credResp CredentialResponse
	if err := sj.ParseObject(bodyBytes, credentialResponseRegistry, reqPtr(&credResp)); err != nil {
		t.Fatalf("failed to parse credential response: %v", err)
	}
	return credResp.APIKey
}

// registerInstance registers an instance via HTTP.
func (ts *authTestServer) registerInstance(t *testing.T, serviceID, instanceID string, apiKey string) int {
	t.Helper()
	body := fmt.Sprintf(`{"service_id":"%s","instance_id":"%s","name":"test-svc"}`, serviceID, instanceID)
	req, err := http.NewRequest(http.MethodPost, ts.url+"/v1/services/register", strings.NewReader(body))
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("failed to register: %v", err)
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

// registerInstanceWithMethods registers an instance with specific methods via HTTP.
func (ts *authTestServer) registerInstanceWithMethods(t *testing.T, serviceID, instanceID string, apiKey string, methods []string) int {
	t.Helper()
	methodsJSON := `["` + strings.Join(methods, `","`) + `"]`
	body := fmt.Sprintf(`{"service_id":"%s","instance_id":"%s","name":"test-svc","methods":%s}`, serviceID, instanceID, methodsJSON)
	req, err := http.NewRequest(http.MethodPost, ts.url+"/v1/services/register", strings.NewReader(body))
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("failed to register: %v", err)
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

// TestBootstrap_CredentialBeforeRegistration verifies that credentials can be issued
// for instances that have not yet registered (bootstrap lifecycle).
func TestBootstrap_CredentialBeforeRegistration(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	// Issue credential before registration
	apiKey := ts.issueCredential(t, "orders", "orders-1")
	if apiKey == "" {
		t.Fatal("expected non-empty API key")
	}

	// Verify instance is not yet registered
	_, ok := ts.core.GetService("orders", "orders-1")
	if ok {
		t.Error("instance should not be registered yet")
	}

	// Now register with the credential
	status := ts.registerInstance(t, "orders", "orders-1", apiKey)
	if status != http.StatusOK {
		t.Errorf("registration failed: status %d", status)
	}

	// Verify instance is now registered
	info, ok := ts.core.GetService("orders", "orders-1")
	if !ok {
		t.Error("instance should be registered after registration")
	}
	if info == nil {
		t.Fatal("service info is nil")
	}
	if info.Generation != 1 {
		t.Errorf("expected generation 1, got %d", info.Generation)
	}
}

// TestBootstrap_CredentialCannotRegisterDifferentIdentity verifies that a credential
// issued for identity A cannot register as identity B.
func TestBootstrap_CredentialCannotRegisterDifferentIdentity(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	// Issue credential for orders:orders-1
	apiKey := ts.issueCredential(t, "orders", "orders-1")

	// Try to register as a different identity
	status := ts.registerInstance(t, "payments", "payments-1", apiKey)
	if status != http.StatusForbidden {
		t.Errorf("expected 403 for cross-identity registration, got %d", status)
	}

	// Verify payments:payments-1 was not registered
	_, ok := ts.core.GetService("payments", "payments-1")
	if ok {
		t.Error("payments:payments-1 should not be registered")
	}
}

// TestPrincipal_HeartbeatIdentityEnforcement verifies that heartbeat requires matching identity.
func TestPrincipal_HeartbeatIdentityEnforcement(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	apiKeyA := ts.issueCredential(t, "svc-a", "inst-1")
	apiKeyB := ts.issueCredential(t, "svc-b", "inst-1")

	ts.registerInstance(t, "svc-a", "inst-1", apiKeyA)
	ts.registerInstance(t, "svc-b", "inst-1", apiKeyB)

	// svc-b tries to send heartbeat for svc-a — should fail
	body := `{"service_id":"svc-a","instance_id":"inst-1","generation":1}`
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/services/heartbeat", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyB)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("heartbeat request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("expected 403 for cross-identity heartbeat, got %d", resp.StatusCode)
	}
}

// TestPrincipal_UnregisterIdentityEnforcement verifies that unregister requires matching identity.
func TestPrincipal_UnregisterIdentityEnforcement(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	apiKeyA := ts.issueCredential(t, "svc-a", "inst-1")
	apiKeyB := ts.issueCredential(t, "svc-b", "inst-1")

	ts.registerInstance(t, "svc-a", "inst-1", apiKeyA)
	ts.registerInstance(t, "svc-b", "inst-1", apiKeyB)

	// svc-b tries to unregister svc-a — should fail
	body := `{"service_id":"svc-a","instance_id":"inst-1","generation":1}`
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/services/unregister", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyB)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("unregister request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("expected 403 for cross-identity unregister, got %d", resp.StatusCode)
	}

	// Verify svc-a is still registered
	_, ok := ts.core.GetService("svc-a", "inst-1")
	if !ok {
		t.Error("svc-a should still be registered")
	}
}

// TestPrincipal_PollQueueIdentityEnforcement verifies that poll uses principal identity.
func TestPrincipal_PollQueueIdentityEnforcement(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	apiKeyA := ts.issueCredential(t, "svc-a", "inst-1")
	apiKeyB := ts.issueCredential(t, "svc-b", "inst-1")

	statusA := ts.registerInstance(t, "svc-a", "inst-1", apiKeyA)
	if statusA != http.StatusOK {
		t.Fatalf("svc-a registration failed: status %d", statusA)
	}
	statusB := ts.registerInstance(t, "svc-b", "inst-1", apiKeyB)
	if statusB != http.StatusOK {
		t.Fatalf("svc-b registration failed: status %d", statusB)
	}

	// Send heartbeats to make instances healthy
	for _, svcID := range []string{"svc-a", "svc-b"} {
		body := fmt.Sprintf(`{"service_id":"%s","instance_id":"inst-1","generation":1}`, svcID)
		req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/services/heartbeat", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if svcID == "svc-a" {
			req.Header.Set("Authorization", "Bearer "+apiKeyA)
		} else {
			req.Header.Set("Authorization", "Bearer "+apiKeyB)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("heartbeat failed for %s: %v", svcID, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("heartbeat failed for %s: status %d", svcID, resp.StatusCode)
		}
	}

	// Enqueue a message for svc-a
	msg := &messaging.MessageEnvelope{
		MessageID:   "msg-001",
		TraceID:     "trace-001",
		Source:      "producer",
		Destination: "svc-a",
		Type:        "request",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
		Payload:     []byte(`{"data":"test"}`),
	}
	generation, err := ts.core.EnsureQueueAndGetGeneration("svc-a", "inst-1")
	if err != nil {
		t.Fatalf("failed to ensure queue: %v", err)
	}
	err = ts.core.EnqueueMessage("svc-a", "inst-1", generation, msg)
	if err != nil {
		t.Fatalf("failed to enqueue message: %v", err)
	}

	// svc-b tries to poll — should get svc-b's queue (empty), not svc-a's
	req, _ := http.NewRequest(http.MethodGet, ts.url+"/v1/messages/poll?timeout=0s", nil)
	req.Header.Set("Authorization", "Bearer "+apiKeyB)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("svc-b poll request failed: %v", err)
	}
	defer resp.Body.Close()

	// Should timeout (empty queue) rather than getting svc-a's message
	if resp.StatusCode == http.StatusOK {
		buf := new(bytes.Buffer)
		buf.ReadFrom(resp.Body)
		if strings.Contains(buf.String(), "msg-001") {
			t.Error("svc-b received svc-a's message — queue isolation violated")
		}
	}

	// svc-a polls and gets its own message
	req, _ = http.NewRequest(http.MethodGet, ts.url+"/v1/messages/poll?timeout=0s", nil)
	req.Header.Set("Authorization", "Bearer "+apiKeyA)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("svc-a poll request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		buf := new(bytes.Buffer)
		buf.ReadFrom(resp.Body)
		t.Errorf("svc-a poll failed: status %d, body %s", resp.StatusCode, buf.String())
	} else {
		buf := new(bytes.Buffer)
		buf.ReadFrom(resp.Body)
		if !strings.Contains(buf.String(), "msg-001") {
			t.Error("svc-a did not receive its own message")
		}
	}
}

// TestPrincipal_RequestSourceEnforcement verifies that request envelope source must match principal.
func TestPrincipal_RequestSourceEnforcement(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	apiKeyA := ts.issueCredential(t, "svc-a", "inst-1")
	ts.registerInstance(t, "svc-b", "inst-1", "")

	// svc-a sends request with correct source
	body := `{"message_id":"msg-001","trace_id":"trace-001","source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{}}`
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/messages/request", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyA)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	// May fail with 500 (not implemented delivery) but should not be 403
	if resp.StatusCode == http.StatusForbidden {
		t.Errorf("request with matching source rejected: status %d", resp.StatusCode)
	}

	// svc-a sends request with wrong source (spoofed)
	body = `{"message_id":"msg-002","trace_id":"trace-002","source":"svc-c","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{}}`
	req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/messages/request", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyA)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("spoofed request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("expected 403 for spoofed source, got %d", resp.StatusCode)
	}
}

// TestPrincipal_PublishSourceEnforcement verifies that publish envelope source must match principal.
func TestPrincipal_PublishSourceEnforcement(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	apiKeyA := ts.issueCredential(t, "svc-a", "inst-1")

	// svc-a publishes with correct source
	body := `{"message_id":"msg-001","trace_id":"trace-001","source":"svc-a","topic":"events","type":"event","timestamp":1700000000,"payload":{}}`
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/messages/publish", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyA)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("publish failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusForbidden {
		t.Errorf("publish with matching source rejected: status %d", resp.StatusCode)
	}

	// svc-a publishes with wrong source (spoofed)
	body = `{"message_id":"msg-002","trace_id":"trace-002","source":"svc-c","topic":"events","type":"event","timestamp":1700000000,"payload":{}}`
	req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/messages/publish", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyA)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("spoofed publish failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("expected 403 for spoofed publish source, got %d", resp.StatusCode)
	}
}

// TestPrincipal_SubscribeIdentityEnforcement verifies that subscribe requires matching identity.
func TestPrincipal_SubscribeIdentityEnforcement(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	apiKeyA := ts.issueCredential(t, "svc-a", "inst-1")
	apiKeyB := ts.issueCredential(t, "svc-b", "inst-1")

	ts.registerInstance(t, "svc-a", "inst-1", apiKeyA)
	ts.registerInstance(t, "svc-b", "inst-1", apiKeyB)

	// svc-b tries to subscribe for svc-a — should fail
	body := `{"service_id":"svc-a","instance_id":"inst-1","topic":"events"}`
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/topics/subscribe", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyB)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("subscribe request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("expected 403 for cross-identity subscribe, got %d", resp.StatusCode)
	}
}

// TestPrincipal_UnsubscribeIdentityEnforcement verifies that unsubscribe requires matching identity.
func TestPrincipal_UnsubscribeIdentityEnforcement(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	apiKeyA := ts.issueCredential(t, "svc-a", "inst-1")
	apiKeyB := ts.issueCredential(t, "svc-b", "inst-1")

	ts.registerInstance(t, "svc-a", "inst-1", apiKeyA)
	ts.registerInstance(t, "svc-b", "inst-1", apiKeyB)

	// svc-a subscribes first
	body := `{"service_id":"svc-a","instance_id":"inst-1","topic":"events"}`
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/topics/subscribe", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyA)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("svc-a subscribe failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("svc-a subscribe failed: status %d", resp.StatusCode)
	}

	// svc-b tries to unsubscribe svc-a — should fail
	body = `{"service_id":"svc-a","instance_id":"inst-1","topic":"events"}`
	req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/topics/unsubscribe", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyB)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("cross-identity unsubscribe failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("expected 403 for cross-identity unsubscribe, got %d", resp.StatusCode)
	}

	// Verify svc-a is still subscribed
	subs := ts.core.GetSubscribers("events")
	found := false
	for _, sub := range subs {
		if sub.ServiceID == "svc-a" && sub.InstanceID == "inst-1" {
			found = true
			break
		}
	}
	if !found {
		t.Error("svc-a should still be subscribed after failed cross-identity unsubscribe")
	}
}

// TestPhase_ObserveModeAllowsUnauthenticated verifies that observe mode allows requests without credentials.
func TestPhase_ObserveModeAllowsUnauthenticated(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseObserve)
	defer ts.close()

	// Register without authentication — should succeed in observe mode
	status := ts.registerInstance(t, "svc-a", "inst-1", "")
	if status != http.StatusOK {
		t.Errorf("observe mode should allow unauthenticated registration: status %d", status)
	}
}

// TestPhase_ProtectedModeRequiresAuth verifies that protected mode requires authentication.
func TestPhase_ProtectedModeRequiresAuth(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	// Register without authentication — should fail in protected mode
	status := ts.registerInstance(t, "svc-a", "inst-1", "")
	if status != http.StatusUnauthorized {
		t.Errorf("protected mode should require authentication: status %d", status)
	}
}

// TestConcurrent_PrincipalEnforcement verifies principal enforcement under concurrent load.
func TestConcurrent_PrincipalEnforcement(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	var wg sync.WaitGroup

	// Issue credentials for 10 instances
	apiKeys := make([]string, 10)
	for i := 0; i < 10; i++ {
		svcID := fmt.Sprintf("svc-%d", i)
		apiKeys[i] = ts.issueCredential(t, svcID, "inst-1")
	}

	// Register all instances concurrently
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			svcID := fmt.Sprintf("svc-%d", idx)
			ts.registerInstance(t, svcID, "inst-1", apiKeys[idx])
		}(i)
	}
	wg.Wait()

	// Verify all instances are registered
	for i := 0; i < 10; i++ {
		svcID := fmt.Sprintf("svc-%d", i)
		_, ok := ts.core.GetService(svcID, "inst-1")
		if !ok {
			t.Errorf("instance %s:inst-1 should be registered", svcID)
		}
	}
}

// TestStaleCredential_AfterReregistration verifies that old credentials work after re-registration.
func TestStaleCredential_AfterReregistration(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	apiKey := ts.issueCredential(t, "svc-a", "inst-1")

	// First registration
	ts.registerInstance(t, "svc-a", "inst-1", apiKey)

	// Deregister
	body := `{"service_id":"svc-a","instance_id":"inst-1","generation":1}`
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/services/unregister", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("unregister failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unregister failed: status %d", resp.StatusCode)
	}

	// Re-register with same credential — should succeed (credential is not generation-bound)
	ts.registerInstance(t, "svc-a", "inst-1", apiKey)

	// Verify registered with new generation
	info, ok := ts.core.GetService("svc-a", "inst-1")
	if !ok {
		t.Fatal("instance should be re-registered")
	}
	if info.Generation != 2 {
		t.Errorf("expected generation 2 after re-registration, got %d", info.Generation)
	}
}
