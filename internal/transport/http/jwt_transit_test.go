package http

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"meshhub/internal/auth"
	"meshhub/internal/core"
)

// jwtTransitSecret is the shared HS256 secret used by the JWT transit
// integration tests.
const jwtTransitSecret = "transit-test-jwt-secret"

// setupJWTTransitTest creates a full HTTP server with authentication
// middleware, optionally with an external token (JWT) validator. It mirrors
// setupAuthIntegrationTest but additionally configures the JWT validator when
// jwtSecret is non-empty.
func setupJWTTransitTest(t *testing.T, phase auth.AuthPhase, jwtSecret string) *authTestServer {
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
	if jwtSecret != "" {
		config.JWT = auth.NewTokenValidator(jwtSecret)
	}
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

// signJWTTransit builds a compact-serialization HS256 token from the given
// claims JSON. It is the test-side counterpart of the validator.
func signJWTTransit(t *testing.T, secret, claimsJSON string) string {
	t.Helper()
	enc := base64.RawURLEncoding.EncodeToString
	header := enc([]byte(`{"alg":"HS256"}`))
	claims := enc([]byte(claimsJSON))
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(header))
	mac.Write([]byte{'.'})
	mac.Write([]byte(claims))
	return header + "." + claims + "." + enc(mac.Sum(nil))
}

// TestJWTTransit_PublishTransitsTokenToSubscriber verifies that a JWT used by a
// publisher is transited to the subscriber via the message envelope.
func TestJWTTransit_PublishTransitsTokenToSubscriber(t *testing.T) {
	ts := setupJWTTransitTest(t, auth.PhaseProtected, jwtTransitSecret)
	defer ts.close()

	// Issue a credential for service B (A authenticates with a JWT).
	apiKeyB := ts.issueCredential(t, "svc-b", "inst-b")

	// Service A registers with a JWT (identity claims matching envelope source).
	claimsA := `{"service_id":"svc-a","instance_id":"inst-a","sub":"caller-a","role":"admin"}`
	jwtA := signJWTTransit(t, jwtTransitSecret, claimsA)
	status := ts.registerInstance(t, "svc-a", "inst-a", jwtA)
	if status != http.StatusOK {
		t.Fatalf("svc-a registration with JWT failed: status %d", status)
	}

	// Service B registers with an mh_ credential.
	status = ts.registerInstance(t, "svc-b", "inst-b", apiKeyB)
	if status != http.StatusOK {
		t.Fatalf("svc-b registration failed: status %d", status)
	}

	// Service B becomes healthy and subscribes to topic "events".
	jtHeartbeat(t, ts, "svc-b", "inst-b", apiKeyB)
	subBody := `{"service_id":"svc-b","instance_id":"inst-b","topic":"events"}`
	status, body := jtPostJSON(t, ts.url, "/v1/topics/subscribe", subBody, apiKeyB)
	if status != http.StatusOK {
		t.Fatalf("svc-b subscribe failed: status %d, body %s", status, body)
	}

	// Service A publishes an event with its JWT. The envelope carries a spoofed
	// "auth" field that must be overwritten by the hub with the transit token.
	pubBody := fmt.Sprintf(`{"message_id":"msg-001","trace_id":"trace-001","source":"svc-a","topic":"events","type":"event","timestamp":%d,"payload":{},"auth":"spoofed-client-value"}`, time.Now().Unix())
	status, body = jtPostJSON(t, ts.url, "/v1/messages/publish", pubBody, jwtA)
	if status != http.StatusOK {
		t.Fatalf("svc-a publish failed: status %d, body %s", status, body)
	}

	// Service B polls and sees the transited token (spoofed value overwritten).
	pollURL := ts.url + "/v1/messages/poll?service_id=svc-b&instance_id=inst-b&timeout=2s"
	req, _ := http.NewRequest(http.MethodGet, pollURL, nil)
	req.Header.Set("Authorization", "Bearer "+apiKeyB)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("svc-b poll failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		buf := new(bytes.Buffer)
		buf.ReadFrom(resp.Body)
		t.Fatalf("svc-b poll failed: status %d, body %s", resp.StatusCode, buf.String())
	}
	buf := new(bytes.Buffer)
	buf.ReadFrom(resp.Body)
	bodyStr := buf.String()

	// The envelope must carry the JWT token, not the spoofed value.
	if !strings.Contains(bodyStr, `"auth":"`+jwtA+`"`) {
		t.Errorf("poll body does not contain transited JWT token; got: %s", bodyStr)
	}
	if strings.Contains(bodyStr, "spoofed-client-value") {
		t.Error("poll body contains spoofed auth value — anti-spoof protection failed")
	}
}

// TestJWTTransit_MHCredentialNotTransited verifies that an mh_ credential is
// never transited downstream — the destination sees an empty auth field.
func TestJWTTransit_MHCredentialNotTransited(t *testing.T) {
	ts := setupJWTTransitTest(t, auth.PhaseProtected, jwtTransitSecret)
	defer ts.close()

	apiKeyA := ts.issueCredential(t, "svc-a", "inst-a")
	apiKeyB := ts.issueCredential(t, "svc-b", "inst-b")

	ts.registerInstance(t, "svc-a", "inst-a", apiKeyA)
	ts.registerInstance(t, "svc-b", "inst-b", apiKeyB)

	// Service B becomes healthy and subscribes.
	jtHeartbeat(t, ts, "svc-b", "inst-b", apiKeyB)
	subBody := `{"service_id":"svc-b","instance_id":"inst-b","topic":"events"}`
	jtPostJSON(t, ts.url, "/v1/topics/subscribe", subBody, apiKeyB)

	// Service A publishes with an mh_ credential.
	pubBody := `{"message_id":"msg-002","trace_id":"trace-002","source":"svc-a","topic":"events","type":"event","timestamp":1700000000,"payload":{}}`
	jtPostJSON(t, ts.url, "/v1/messages/publish", pubBody, apiKeyA)

	// Service B polls — the envelope must not carry the mh_ credential.
	pollURL := ts.url + "/v1/messages/poll?service_id=svc-b&instance_id=inst-b&timeout=2s"
	req, _ := http.NewRequest(http.MethodGet, pollURL, nil)
	req.Header.Set("Authorization", "Bearer "+apiKeyB)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("svc-b poll failed: %v", err)
	}
	defer resp.Body.Close()
	buf := new(bytes.Buffer)
	buf.ReadFrom(resp.Body)
	bodyStr := buf.String()

	if !strings.Contains(bodyStr, "msg-002") {
		t.Fatalf("svc-b did not receive the published event; body: %s", bodyStr)
	}
	// The auth field must be absent (omitempty) or empty — never the mh_ key.
	if strings.Contains(bodyStr, `"auth":"`) {
		t.Errorf("mh_ credential was transited downstream; body: %s", bodyStr)
	}
	if strings.Contains(bodyStr, apiKeyA) {
		t.Errorf("mh_ credential leaked in poll body; body: %s", bodyStr)
	}
}

// TestJWTTransit_ObservePhaseWithoutSecretPureTransit verifies that in observe
// phase with no JWT secret configured, any non-mh_ token is transited without
// validation (pure transit).
func TestJWTTransit_ObservePhaseWithoutSecretPureTransit(t *testing.T) {
	ts := setupJWTTransitTest(t, auth.PhaseObserve, "")
	defer ts.close()

	// Both services register without authentication (observe phase allows it).
	ts.registerInstance(t, "svc-a", "inst-a", "")
	ts.registerInstance(t, "svc-b", "inst-b", "")

	// Service B becomes healthy and subscribes.
	jtHeartbeat(t, ts, "svc-b", "inst-b", "")
	subBody := `{"service_id":"svc-b","instance_id":"inst-b","topic":"events"}`
	jtPostJSON(t, ts.url, "/v1/topics/subscribe", subBody, "")

	// Service A publishes with an opaque external token (not an mh_ key).
	// In observe phase with no validator, the token is transited without validation.
	externalToken := "opaque.external.token.without.validation"
	pubBody := `{"message_id":"msg-003","trace_id":"trace-003","source":"svc-a","topic":"events","type":"event","timestamp":1700000000,"payload":{}}`
	status, body := jtPostJSON(t, ts.url, "/v1/messages/publish", pubBody, externalToken)
	if status != http.StatusOK {
		t.Fatalf("svc-a publish failed: status %d, body %s", status, body)
	}

	// Service B polls — the envelope carries the transited token.
	pollURL := ts.url + "/v1/messages/poll?service_id=svc-b&instance_id=inst-b&timeout=2s"
	resp, err := http.DefaultClient.Get(pollURL)
	if err != nil {
		t.Fatalf("svc-b poll failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		buf := new(bytes.Buffer)
		buf.ReadFrom(resp.Body)
		t.Fatalf("svc-b poll failed: status %d, body %s", resp.StatusCode, buf.String())
	}
	buf := new(bytes.Buffer)
	buf.ReadFrom(resp.Body)
	bodyStr := buf.String()

	// The envelope must carry the opaque token as-is.
	if !strings.Contains(bodyStr, `"auth":"`+externalToken+`"`) {
		t.Errorf("poll body does not contain transited external token; got: %s", bodyStr)
	}
}

// TestJWTTransit_ProtectedWithoutSecretRejectsExternalToken verifies that in
// protected phase with no JWT secret configured, external (non-mh_) tokens
// are rejected with 401.
func TestJWTTransit_ProtectedWithoutSecretRejectsExternalToken(t *testing.T) {
	ts := setupJWTTransitTest(t, auth.PhaseProtected, "")
	defer ts.close()

	// Service A tries to register with an opaque external token — rejected.
	externalToken := "opaque.external.token"
	status := ts.registerInstance(t, "svc-a", "inst-a", externalToken)
	if status != http.StatusUnauthorized {
		t.Errorf("expected 401 for external token without validator, got %d", status)
	}
}

// TestJWTTransit_JWTWithoutIdentityRejectedInProtected verifies that a JWT
// without both identity claims (service_id AND instance_id) is rejected in
// protected phase.
func TestJWTTransit_JWTWithoutIdentityRejectedInProtected(t *testing.T) {
	ts := setupJWTTransitTest(t, auth.PhaseProtected, jwtTransitSecret)
	defer ts.close()

	// JWT with only "sub" — no identity claims.
	claimsNoIdentity := `{"sub":"anonymous-caller"}`
	jwtNoIdentity := signJWTTransit(t, jwtTransitSecret, claimsNoIdentity)

	// Registration fails with 401 (JWT without identity cannot establish principal).
	status := ts.registerInstance(t, "svc-a", "inst-a", jwtNoIdentity)
	if status != http.StatusUnauthorized {
		t.Errorf("expected 401 for JWT without identity claims in protected phase, got %d", status)
	}
}

// TestJWTTransit_InvalidJWTRejectedInProtected verifies that a JWT signed
// with the wrong secret is rejected in protected phase.
func TestJWTTransit_InvalidJWTRejectedInProtected(t *testing.T) {
	ts := setupJWTTransitTest(t, auth.PhaseProtected, jwtTransitSecret)
	defer ts.close()

	// JWT signed with a different secret.
	claims := `{"service_id":"svc-a","instance_id":"inst-a"}`
	badJWT := signJWTTransit(t, "wrong-secret", claims)

	status := ts.registerInstance(t, "svc-a", "inst-a", badJWT)
	if status != http.StatusUnauthorized {
		t.Errorf("expected 401 for JWT with wrong signature, got %d", status)
	}
}

// jtHeartbeat sends a heartbeat so the instance transitions to the healthy
// state required by the poll endpoint.
func jtHeartbeat(t *testing.T, ts *authTestServer, serviceID, instanceID, bearer string) {
	t.Helper()
	body := fmt.Sprintf(`{"service_id":"%s","instance_id":"%s","generation":1}`, serviceID, instanceID)
	status, respBody := jtPostJSON(t, ts.url, "/v1/services/heartbeat", body, bearer)
	if status != http.StatusOK {
		t.Fatalf("heartbeat for %s:%s failed: status %d, body %s", serviceID, instanceID, status, respBody)
	}
}

// jtPostJSON issues a POST request with JSON body and optional Bearer token.
func jtPostJSON(t *testing.T, url, path, body, bearer string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url+path, strings.NewReader(body))
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	buf := new(bytes.Buffer)
	buf.ReadFrom(resp.Body)
	return resp.StatusCode, buf.String()
}

// TestJWTTransit_RequestCarriesTokenToDestination verifies request scheme 1
// (pass-through): a request whose envelope leaves "auth" empty is enqueued for
// the destination with the caller's JWT stamped from the Authorization header.
// B responds after polling, which releases the still-blocked request handler
// before the test server shuts down.
func TestJWTTransit_RequestCarriesTokenToDestination(t *testing.T) {
	ts := setupJWTTransitTest(t, auth.PhaseProtected, jwtTransitSecret)
	defer ts.close()

	apiKeyB := ts.issueCredential(t, "svc-b", "inst-b")

	// Service A registers with a JWT; service B with an mh_ credential.
	claimsA := `{"service_id":"svc-a","instance_id":"inst-a"}`
	jwtA := signJWTTransit(t, jwtTransitSecret, claimsA)
	if status := ts.registerInstance(t, "svc-a", "inst-a", jwtA); status != http.StatusOK {
		t.Fatalf("svc-a registration with JWT failed: status %d", status)
	}
	if status := ts.registerInstanceWithMethods(t, "svc-b", "inst-b", apiKeyB, []string{"test"}); status != http.StatusOK {
		t.Fatalf("svc-b registration failed: status %d", status)
	}
	jtHeartbeat(t, ts, "svc-b", "inst-b", apiKeyB)

	// A sends a request to B with its JWT; the envelope carries no explicit
	// "auth", so the hub stamps the transit token from the header. The call
	// blocks until B responds or the server shuts down; run it in a goroutine
	// and ignore the outcome — the assertion is on what B polls.
	reqBody := `{"message_id":"msg-req-001","trace_id":"trace-req-001","source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{}}`
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/messages/request", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+jwtA)
	// Surface an early failure (4xx/5xx) instead of silently swallowing it —
	// the 200 response only arrives after the blocking call completes.
	postErrCh := make(chan string, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			postErrCh <- "transport error: " + err.Error()
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			buf := new(bytes.Buffer)
			buf.ReadFrom(resp.Body)
			postErrCh <- fmt.Sprintf("status %d: %s", resp.StatusCode, buf.String())
			return
		}
		// Status 200: drain when the server finally responds or shuts down.
		io.Copy(io.Discard, resp.Body)
	}()
	select {
	case msg := <-postErrCh:
		t.Fatalf("request POST failed before enqueue: %s", msg)
	case <-time.After(300 * time.Millisecond):
	}

	// B polls — the long poll waits until the request is enqueued, then returns
	// the envelope carrying the transited token.
	pollURL := ts.url + "/v1/messages/poll?service_id=svc-b&instance_id=inst-b&timeout=3s"
	pollReq, _ := http.NewRequest(http.MethodGet, pollURL, nil)
	pollReq.Header.Set("Authorization", "Bearer "+apiKeyB)
	resp, err := http.DefaultClient.Do(pollReq)
	if err != nil {
		t.Fatalf("svc-b poll failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		buf := new(bytes.Buffer)
		buf.ReadFrom(resp.Body)
		t.Fatalf("svc-b poll failed: status %d, body %s", resp.StatusCode, buf.String())
	}
	buf := new(bytes.Buffer)
	buf.ReadFrom(resp.Body)
	bodyStr := buf.String()

	if !strings.Contains(bodyStr, "msg-req-001") {
		t.Fatalf("svc-b did not receive the request envelope; body: %s", bodyStr)
	}
	if !strings.Contains(bodyStr, `"auth":"`+jwtA+`"`) {
		t.Errorf("polled envelope does not carry the transited JWT; body: %s", bodyStr)
	}

	// B responds to the request. This releases the blocked request handler so
	// the test server can shut down cleanly (httptest.Server.Close waits for
	// in-flight requests). The response path intentionally carries no auth.
	respBody := `{"message_id":"msg-resp-001","parent_id":"msg-req-001","trace_id":"trace-req-001","source":"svc-b","destination":"svc-a","type":"response","method":"test","timestamp":1700000001,"payload":{}}`
	status, respBodyStr := jtPostJSON(t, ts.url, "/v1/messages/response", respBody, apiKeyB)
	if status != http.StatusOK {
		t.Fatalf("svc-b response failed: status %d, body %s", status, respBodyStr)
	}
}

// TestJWTTransit_RequestExplicitAuthTransited verifies request scheme 2
// (per-destination key): an explicit "auth" in the request envelope body is
// the caller's key for the destination and is transited as-is — the hub does
// not overwrite it on the request path.
func TestJWTTransit_RequestExplicitAuthTransited(t *testing.T) {
	ts := setupJWTTransitTest(t, auth.PhaseProtected, jwtTransitSecret)
	defer ts.close()

	apiKeyB := ts.issueCredential(t, "svc-b", "inst-b")

	claimsA := `{"service_id":"svc-a","instance_id":"inst-a"}`
	jwtA := signJWTTransit(t, jwtTransitSecret, claimsA)
	if status := ts.registerInstance(t, "svc-a", "inst-a", jwtA); status != http.StatusOK {
		t.Fatalf("svc-a registration with JWT failed: status %d", status)
	}
	if status := ts.registerInstanceWithMethods(t, "svc-b", "inst-b", apiKeyB, []string{"test"}); status != http.StatusOK {
		t.Fatalf("svc-b registration failed: status %d", status)
	}
	jtHeartbeat(t, ts, "svc-b", "inst-b", apiKeyB)

	// A sends a request to B with an explicit per-destination key in the body.
	// The hub authenticates A via its JWT (transport-level auth) and transits
	// the body key untouched (destination-level auth).
	destKey := "per-service-key-for-svc-b"
	reqBody := fmt.Sprintf(`{"message_id":"msg-req-002","trace_id":"trace-req-002","source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{},"auth":%q}`, destKey)
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/messages/request", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+jwtA)
	postErrCh := make(chan string, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			postErrCh <- "transport error: " + err.Error()
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			buf := new(bytes.Buffer)
			buf.ReadFrom(resp.Body)
			postErrCh <- fmt.Sprintf("status %d: %s", resp.StatusCode, buf.String())
			return
		}
		io.Copy(io.Discard, resp.Body)
	}()
	select {
	case msg := <-postErrCh:
		t.Fatalf("request POST failed before enqueue: %s", msg)
	case <-time.After(300 * time.Millisecond):
	}

	// B polls — the envelope must carry the caller's explicit key, not the JWT.
	pollURL := ts.url + "/v1/messages/poll?service_id=svc-b&instance_id=inst-b&timeout=3s"
	pollReq, _ := http.NewRequest(http.MethodGet, pollURL, nil)
	pollReq.Header.Set("Authorization", "Bearer "+apiKeyB)
	resp, err := http.DefaultClient.Do(pollReq)
	if err != nil {
		t.Fatalf("svc-b poll failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		buf := new(bytes.Buffer)
		buf.ReadFrom(resp.Body)
		t.Fatalf("svc-b poll failed: status %d, body %s", resp.StatusCode, buf.String())
	}
	buf := new(bytes.Buffer)
	buf.ReadFrom(resp.Body)
	bodyStr := buf.String()

	if !strings.Contains(bodyStr, "msg-req-002") {
		t.Fatalf("svc-b did not receive the request envelope; body: %s", bodyStr)
	}
	if !strings.Contains(bodyStr, `"auth":"`+destKey+`"`) {
		t.Errorf("polled envelope does not carry the explicit per-destination key; body: %s", bodyStr)
	}
	if strings.Contains(bodyStr, jwtA) {
		t.Error("polled envelope carries the caller JWT instead of the explicit body key")
	}

	// B responds to release the blocked request handler.
	respBody := `{"message_id":"msg-resp-002","parent_id":"msg-req-002","trace_id":"trace-req-002","source":"svc-b","destination":"svc-a","type":"response","method":"test","timestamp":1700000001,"payload":{}}`
	status, respBodyStr := jtPostJSON(t, ts.url, "/v1/messages/response", respBody, apiKeyB)
	if status != http.StatusOK {
		t.Fatalf("svc-b response failed: status %d, body %s", status, respBodyStr)
	}
}

// TestJWTTransit_RequestMHAuthRejected verifies that an mh_ hub credential
// supplied explicitly in a request envelope body is rejected with
// 400 validation_error (field "auth") — hub credentials are never transited.
func TestJWTTransit_RequestMHAuthRejected(t *testing.T) {
	ts := setupJWTTransitTest(t, auth.PhaseProtected, jwtTransitSecret)
	defer ts.close()

	apiKeyB := ts.issueCredential(t, "svc-b", "inst-b")
	apiKeyA := ts.issueCredential(t, "svc-a", "inst-a")

	ts.registerInstance(t, "svc-a", "inst-a", apiKeyA)
	if status := ts.registerInstanceWithMethods(t, "svc-b", "inst-b", apiKeyB, []string{"test"}); status != http.StatusOK {
		t.Fatalf("svc-b registration failed: status %d", status)
	}
	jtHeartbeat(t, ts, "svc-b", "inst-b", apiKeyB)

	reqBody := `{"message_id":"msg-req-003","trace_id":"trace-req-003","source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{},"auth":"mh_svc_a_deadbeef"}`
	status, body := jtPostJSON(t, ts.url, "/v1/messages/request", reqBody, apiKeyA)
	if status != http.StatusBadRequest {
		t.Fatalf("expected 400 for mh_ auth in request body, got %d: %s", status, body)
	}
	if !strings.Contains(body, `"error":"validation_error"`) || !strings.Contains(body, `"field":"auth"`) {
		t.Errorf("unexpected error contract: %s", body)
	}
	// The credential value must never be echoed in the error.
	if strings.Contains(body, "mh_svc_a_deadbeef") {
		t.Error("error message echoes the rejected credential value")
	}
}

// TestJWTTransit_ResponseAuthNotCarried verifies the response path carries no
// auth: an "auth" value supplied in a responder's body is cleared by the hub
// and never reaches the requester's blocked request call.
func TestJWTTransit_ResponseAuthNotCarried(t *testing.T) {
	ts := setupJWTTransitTest(t, auth.PhaseProtected, jwtTransitSecret)
	defer ts.close()

	apiKeyB := ts.issueCredential(t, "svc-b", "inst-b")

	claimsA := `{"service_id":"svc-a","instance_id":"inst-a"}`
	jwtA := signJWTTransit(t, jwtTransitSecret, claimsA)
	if status := ts.registerInstance(t, "svc-a", "inst-a", jwtA); status != http.StatusOK {
		t.Fatalf("svc-a registration with JWT failed: status %d", status)
	}
	if status := ts.registerInstanceWithMethods(t, "svc-b", "inst-b", apiKeyB, []string{"test"}); status != http.StatusOK {
		t.Fatalf("svc-b registration failed: status %d", status)
	}
	jtHeartbeat(t, ts, "svc-b", "inst-b", apiKeyB)

	// A sends a request; the blocking POST returns the response envelope.
	reqBody := `{"message_id":"msg-req-004","trace_id":"trace-req-004","source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{}}`
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/messages/request", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+jwtA)
	respCh := make(chan string, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			respCh <- "transport error: " + err.Error()
			return
		}
		defer resp.Body.Close()
		buf := new(bytes.Buffer)
		buf.ReadFrom(resp.Body)
		if resp.StatusCode != http.StatusOK {
			respCh <- fmt.Sprintf("status %d: %s", resp.StatusCode, buf.String())
			return
		}
		respCh <- buf.String()
	}()

	// Give the request time to enqueue, then B polls and responds — this time
	// with an "auth" value in the response body that must not transit.
	time.Sleep(300 * time.Millisecond)
	pollURL := ts.url + "/v1/messages/poll?service_id=svc-b&instance_id=inst-b&timeout=3s"
	pollReq, _ := http.NewRequest(http.MethodGet, pollURL, nil)
	pollReq.Header.Set("Authorization", "Bearer "+apiKeyB)
	pollResp, err := http.DefaultClient.Do(pollReq)
	if err != nil {
		t.Fatalf("svc-b poll failed: %v", err)
	}
	pollResp.Body.Close()

	injected := "injected-response-auth"
	respBody := fmt.Sprintf(`{"message_id":"msg-resp-004","parent_id":"msg-req-004","trace_id":"trace-req-004","source":"svc-b","destination":"svc-a","type":"response","method":"test","timestamp":1700000001,"payload":{},"auth":%q}`, injected)
	status, bodyStr := jtPostJSON(t, ts.url, "/v1/messages/response", respBody, apiKeyB)
	if status != http.StatusOK {
		t.Fatalf("svc-b response failed: status %d, body %s", status, bodyStr)
	}

	select {
	case out := <-respCh:
		if strings.Contains(out, injected) {
			t.Errorf("response envelope delivered to the requester carries the injected auth value: %s", out)
		}
		if strings.Contains(out, `"auth":"`) {
			t.Errorf("response envelope must not carry any auth field: %s", out)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the response to return to the requester")
	}
}
