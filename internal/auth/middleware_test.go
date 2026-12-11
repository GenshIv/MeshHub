package auth

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"meshhub/internal/logging"
)

// mwMockClock provides deterministic time for middleware testing.
type mwMockClock struct {
	now time.Time
}

func (m *mwMockClock) Now() time.Time { return m.now }

// TestAuthenticationMiddleware_ValidCredential tests that a valid credential passes authentication.
func TestAuthenticationMiddleware_ValidCredential(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})
	clock := &mwMockClock{now: time.Now()}
	store.SetClock(clock)

	// Issue a credential
	issued, err := store.Issue("test-svc", "test-inst")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseProtected,
		Logger: testLogger(),
	}

	middleware := AuthenticationMiddleware(config)

	handlerCalled := false
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled = true
		principal, ok := GetPrincipal(r.Context())
		if !ok {
			t.Error("principal not set in context")
		} else if principal.ServiceID != "test-svc" || principal.InstanceID != "test-inst" {
			t.Errorf("wrong principal: %s:%s", principal.ServiceID, principal.InstanceID)
		}
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("POST", "/v1/services/register", nil)
	req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", issued.Credential))

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if !handlerCalled {
		t.Error("handler was not called")
	}
	if recorder.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", recorder.Code)
	}
}

// TestAuthenticationMiddleware_InvalidCredential tests that an invalid credential is rejected.
func TestAuthenticationMiddleware_InvalidCredential(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseProtected,
		Logger: testLogger(),
	}

	middleware := AuthenticationMiddleware(config)

	handlerCalled := false
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled = true
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("POST", "/v1/services/register", nil)
	req.Header.Set("Authorization", "Bearer mh_test_svc_invalid_credential_here")

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if handlerCalled {
		t.Error("handler should not have been called for invalid credential")
	}
	if recorder.Code != http.StatusUnauthorized {
		t.Errorf("expected status 401, got %d", recorder.Code)
	}
}

// TestAuthenticationMiddleware_MissingCredential tests that missing credentials are rejected in Phase 2+.
func TestAuthenticationMiddleware_MissingCredential(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseProtected,
		Logger: testLogger(),
	}

	middleware := AuthenticationMiddleware(config)

	handlerCalled := false
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled = true
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("POST", "/v1/services/register", nil)
	// No Authorization header

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if handlerCalled {
		t.Error("handler should not have been called for missing credential")
	}
	if recorder.Code != http.StatusUnauthorized {
		t.Errorf("expected status 401, got %d", recorder.Code)
	}
}

// TestAuthenticationMiddleware_ObserveMode tests that observe mode allows unauthenticated requests.
func TestAuthenticationMiddleware_ObserveMode(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseObserve,
		Logger: testLogger(),
	}

	middleware := AuthenticationMiddleware(config)

	handlerCalled := false
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled = true
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("POST", "/v1/services/register", nil)
	// No Authorization header

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if !handlerCalled {
		t.Error("handler should have been called in observe mode")
	}
	if recorder.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", recorder.Code)
	}
}

// TestAuthenticationMiddleware_HealthEndpoint tests that health endpoint is always anonymous.
func TestAuthenticationMiddleware_HealthEndpoint(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseFull,
		Logger: testLogger(),
	}

	middleware := AuthenticationMiddleware(config)

	handlerCalled := false
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled = true
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("GET", "/health", nil)
	// No Authorization header

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if !handlerCalled {
		t.Error("health endpoint should be accessible without auth")
	}
	if recorder.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", recorder.Code)
	}
}

// TestAuthenticationMiddleware_AdminEndpoint tests that admin endpoints bypass service auth.
func TestAuthenticationMiddleware_AdminEndpoint(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseFull,
		Logger: testLogger(),
	}

	middleware := AuthenticationMiddleware(config)

	handlerCalled := false
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled = true
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("POST", "/v1/auth/register-client", nil)
	// No service Authorization header (admin uses X-Admin-Secret separately)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if !handlerCalled {
		t.Error("admin endpoint should bypass service auth middleware")
	}
	if recorder.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", recorder.Code)
	}
}

// TestAuthenticationMiddleware_PhaseTransitions tests phase transition behavior.
func TestAuthenticationMiddleware_PhaseTransitions(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})

	issued, err := store.Issue("test-svc", "test-inst")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	req := httptest.NewRequest("POST", "/v1/services/register", nil)
	req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", issued.Credential))

	// Phase 1: Observe — no auth required, request passes
	config1 := MiddlewareConfig{Store: store, Phase: PhaseObserve, Logger: testLogger()}
	middleware1 := AuthenticationMiddleware(config1)
	handler1 := middleware1(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	recorder1 := httptest.NewRecorder()
	handler1.ServeHTTP(recorder1, req)
	if recorder1.Code != http.StatusOK {
		t.Errorf("Phase 1: expected status 200, got %d", recorder1.Code)
	}

	// Phase 2: Protected — auth required for protected operations
	config2 := MiddlewareConfig{Store: store, Phase: PhaseProtected, Logger: testLogger()}
	middleware2 := AuthenticationMiddleware(config2)
	handler2 := middleware2(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	recorder2 := httptest.NewRecorder()
	handler2.ServeHTTP(recorder2, req)
	if recorder2.Code != http.StatusOK {
		t.Errorf("Phase 2 with valid auth: expected status 200, got %d", recorder2.Code)
	}

	// Phase 3: Full — all endpoints require auth
	config3 := MiddlewareConfig{Store: store, Phase: PhaseFull, Logger: testLogger()}
	middleware3 := AuthenticationMiddleware(config3)
	handler3 := middleware3(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	recorder3 := httptest.NewRecorder()
	handler3.ServeHTTP(recorder3, req)
	if recorder3.Code != http.StatusOK {
		t.Errorf("Phase 3 with valid auth: expected status 200, got %d", recorder3.Code)
	}
}

// TestAuthenticationMiddleware_RevokedCredential tests that revoked credentials are rejected.
func TestAuthenticationMiddleware_RevokedCredential(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})

	issued, err := store.Issue("test-svc", "test-inst")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	// Revoke the credential
	if err := store.Revoke("test-svc", "test-inst"); err != nil {
		t.Fatalf("Revoke failed: %v", err)
	}

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseProtected,
		Logger: testLogger(),
	}

	middleware := AuthenticationMiddleware(config)

	handlerCalled := false
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled = true
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("POST", "/v1/services/register", nil)
	req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", issued.Credential))

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if handlerCalled {
		t.Error("handler should not have been called for revoked credential")
	}
	if recorder.Code != http.StatusUnauthorized {
		t.Errorf("expected status 401, got %d", recorder.Code)
	}
}

// TestAuthenticationMiddleware_GraceCredential tests that GRACE credentials are accepted.
func TestAuthenticationMiddleware_GraceCredential(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})
	clock := &mwMockClock{now: time.Now()}
	store.SetClock(clock)

	// Issue initial credential
	issued1, err := store.Issue("test-svc", "test-inst")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	// Rotate to move old credential to GRACE
	issued2, err := store.Rotate("test-svc", "test-inst")
	if err != nil {
		t.Fatalf("Rotate failed: %v", err)
	}

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseProtected,
		Logger: testLogger(),
	}

	middleware := AuthenticationMiddleware(config)

	// Test GRACE credential (old one)
	handlerCalled := false
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled = true
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("POST", "/v1/services/register", nil)
	req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", issued1.Credential))

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if !handlerCalled {
		t.Error("GRACE credential should be accepted")
	}
	if recorder.Code != http.StatusOK {
		t.Errorf("expected status 200 for GRACE credential, got %d", recorder.Code)
	}

	// Test ACTIVE credential (new one)
	handlerCalled = false
	req2 := httptest.NewRequest("POST", "/v1/services/register", nil)
	req2.Header.Set("Authorization", fmt.Sprintf("Bearer %s", issued2.Credential))

	recorder2 := httptest.NewRecorder()
	handler.ServeHTTP(recorder2, req2)

	if !handlerCalled {
		t.Error("ACTIVE credential should be accepted")
	}
	if recorder2.Code != http.StatusOK {
		t.Errorf("expected status 200 for ACTIVE credential, got %d", recorder2.Code)
	}
}

// TestAuthenticationMiddleware_ConcurrentAuth tests concurrent authentication.
func TestAuthenticationMiddleware_ConcurrentAuth(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			issued, err := store.Issue(fmt.Sprintf("svc-%d", id), fmt.Sprintf("inst-%d", id))
			if err != nil {
				t.Errorf("Issue failed for %d: %v", id, err)
				return
			}

			config := MiddlewareConfig{
				Store:  store,
				Phase:  PhaseProtected,
				Logger: testLogger(),
			}

			middleware := AuthenticationMiddleware(config)
			handlerCalled := false
			handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				handlerCalled = true
				w.WriteHeader(http.StatusOK)
			}))

			req := httptest.NewRequest("POST", "/v1/services/register", nil)
			req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", issued.Credential))

			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, req)

			if !handlerCalled {
				t.Errorf("handler not called for instance %d", id)
			}
		}(i)
	}

	wg.Wait()
}

// TestAuthenticationMiddleware_SpoofedIdentity tests that client cannot spoof identity.
func TestAuthenticationMiddleware_SpoofedIdentity(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})

	issued, err := store.Issue("real-svc", "real-inst")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseProtected,
		Logger: testLogger(),
	}

	middleware := AuthenticationMiddleware(config)

	handlerCalled := false
	var capturedPrincipal *Principal
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled = true
		p, ok := GetPrincipal(r.Context())
		if ok {
			capturedPrincipal = p
		}
		w.WriteHeader(http.StatusOK)
	}))

	// Client tries to spoof identity via headers
	req := httptest.NewRequest("POST", "/v1/services/register", nil)
	req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", issued.Credential))
	req.Header.Set("X-Service-ID", "spoofed-svc")
	req.Header.Set("X-Instance-ID", "spoofed-inst")

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if !handlerCalled {
		t.Error("handler should have been called with valid credential")
	}
	if capturedPrincipal == nil {
		t.Error("principal not set in context")
	} else if capturedPrincipal.ServiceID != "real-svc" || capturedPrincipal.InstanceID != "real-inst" {
		t.Errorf("principal should be derived from credential, not headers: %s:%s",
			capturedPrincipal.ServiceID, capturedPrincipal.InstanceID)
	}
}

// TestAuthenticationMiddleware_BearerFormat tests Bearer token format validation.
func TestAuthenticationMiddleware_BearerFormat(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseProtected,
		Logger: testLogger(),
	}

	middleware := AuthenticationMiddleware(config)

	handlerCalled := false
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled = true
		w.WriteHeader(http.StatusOK)
	}))

	// Test without Bearer prefix
	req := httptest.NewRequest("POST", "/v1/services/register", nil)
	req.Header.Set("Authorization", "mh_test_svc_invalid_credential_here")

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if handlerCalled {
		t.Error("handler should not have been called without Bearer prefix")
	}
	if recorder.Code != http.StatusUnauthorized {
		t.Errorf("expected status 401, got %d", recorder.Code)
	}
}

// TestAuthenticationMiddleware_Deregistration tests behavior after instance deregistration.
func TestAuthenticationMiddleware_Deregistration(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 2})

	issued, err := store.Issue("test-svc", "test-inst")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseProtected,
		Logger: testLogger(),
	}

	middleware := AuthenticationMiddleware(config)

	handlerCalled := false
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled = true
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("POST", "/v1/services/register", nil)
	req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", issued.Credential))

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if !handlerCalled {
		t.Error("credential should still be valid after deregistration (not bound to registration)")
	}
}

// TestAuthenticationMiddleware_JWTPrincipal tests that a valid external JWT
// with both identity claims produces a principal and a transit token in the
// protected phase.
func TestAuthenticationMiddleware_JWTPrincipal(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseProtected,
		Logger: testLogger(),
		JWT:    NewTokenValidator(testJWTSecret),
	}

	middleware := AuthenticationMiddleware(config)

	var capturedPrincipal *Principal
	var capturedTransit string
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedPrincipal, _ = GetPrincipal(r.Context())
		capturedTransit = GetTransitToken(r.Context())
		w.WriteHeader(http.StatusOK)
	}))

	token := signJWT(t, testJWTSecret, hs256Header, fullClaims)
	req := httptest.NewRequest("POST", "/v1/messages/request", nil)
	req.Header.Set("Authorization", "Bearer "+token)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", recorder.Code)
	}
	if capturedPrincipal == nil {
		t.Fatal("principal not set for JWT with identity claims")
	}
	if capturedPrincipal.ServiceID != "svc-1" || capturedPrincipal.InstanceID != "inst-1" {
		t.Errorf("wrong principal from JWT claims: %+v", capturedPrincipal)
	}
	if capturedTransit != token {
		t.Error("transit token should be the original JWT")
	}
}

// TestAuthenticationMiddleware_JWTMissingClaimsProtected tests that a valid
// JWT without identity claims is rejected in the protected phase (otherwise a
// token holder could declare any envelope source, bypassing source_mismatch).
func TestAuthenticationMiddleware_JWTMissingClaimsProtected(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseProtected,
		Logger: testLogger(),
		JWT:    NewTokenValidator(testJWTSecret),
	}

	middleware := AuthenticationMiddleware(config)

	handlerCalled := false
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled = true
		w.WriteHeader(http.StatusOK)
	}))

	token := signJWT(t, testJWTSecret, hs256Header, `{"sub":"no-identity"}`)
	req := httptest.NewRequest("POST", "/v1/messages/request", nil)
	req.Header.Set("Authorization", "Bearer "+token)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if handlerCalled {
		t.Error("handler should not have been called for JWT without identity claims in protected phase")
	}
	if recorder.Code != http.StatusUnauthorized {
		t.Errorf("expected status 401, got %d", recorder.Code)
	}
}

// TestAuthenticationMiddleware_JWTMissingClaimsObserve tests that the observe
// phase tolerates a JWT without identity claims as pure transit.
func TestAuthenticationMiddleware_JWTMissingClaimsObserve(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseObserve,
		Logger: testLogger(),
	}

	middleware := AuthenticationMiddleware(config)

	var capturedPrincipal *Principal
	var capturedTransit string
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedPrincipal, _ = GetPrincipal(r.Context())
		capturedTransit = GetTransitToken(r.Context())
		w.WriteHeader(http.StatusOK)
	}))

	// Observe carries no validator: the token rides along unvalidated.
	token := signJWT(t, testJWTSecret, hs256Header, `{"sub":"no-identity"}`)
	req := httptest.NewRequest("POST", "/v1/messages/request", nil)
	req.Header.Set("Authorization", "Bearer "+token)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200 in observe phase, got %d", recorder.Code)
	}
	if capturedPrincipal != nil {
		t.Error("observe should not set a principal from an identity-less JWT")
	}
	if capturedTransit != token {
		t.Error("observe phase should stamp the transit token (pure transit, zero evaluation)")
	}
}

// TestAuthenticationMiddleware_MHCredentialNotTransited tests that a valid mh_
// hub credential authenticates normally but never produces a transit token.
func TestAuthenticationMiddleware_MHCredentialNotTransited(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})
	clock := &mwMockClock{now: time.Now()}
	store.SetClock(clock)

	issued, err := store.Issue("test-svc", "test-inst")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseProtected,
		Logger: testLogger(),
		JWT:    NewTokenValidator(testJWTSecret),
	}

	middleware := AuthenticationMiddleware(config)

	var capturedPrincipal *Principal
	var capturedTransit string
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedPrincipal, _ = GetPrincipal(r.Context())
		capturedTransit = GetTransitToken(r.Context())
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("POST", "/v1/messages/request", nil)
	req.Header.Set("Authorization", "Bearer "+issued.Credential)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", recorder.Code)
	}
	if capturedPrincipal == nil || capturedPrincipal.ServiceID != "test-svc" {
		t.Error("mh_ credential should authenticate normally")
	}
	if capturedTransit != "" {
		t.Error("mh_ hub credentials must never be transited downstream")
	}
}

// TestAuthenticationMiddleware_NoValidatorRejectsExternalToken tests that a
// non-mh_ token is rejected with 401 in the protected phase when no JWT
// validator is configured.
func TestAuthenticationMiddleware_NoValidatorRejectsExternalToken(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseProtected,
		Logger: testLogger(),
		// JWT intentionally nil — external tokens disabled
	}

	middleware := AuthenticationMiddleware(config)

	handlerCalled := false
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled = true
		w.WriteHeader(http.StatusOK)
	}))

	token := signJWT(t, testJWTSecret, hs256Header, fullClaims)
	req := httptest.NewRequest("POST", "/v1/messages/request", nil)
	req.Header.Set("Authorization", "Bearer "+token)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if handlerCalled {
		t.Error("handler should not have been called when external tokens are disabled")
	}
	if recorder.Code != http.StatusUnauthorized {
		t.Errorf("expected status 401, got %d", recorder.Code)
	}
}

// TestAuthenticationMiddleware_InvalidJWTProtected tests that a broken
// signature is rejected in the protected phase without leaking token material.
func TestAuthenticationMiddleware_InvalidJWTProtected(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, &mwMockGenerationProvider{gen: 1})

	config := MiddlewareConfig{
		Store:  store,
		Phase:  PhaseProtected,
		Logger: testLogger(),
		JWT:    NewTokenValidator(testJWTSecret),
	}

	middleware := AuthenticationMiddleware(config)

	handlerCalled := false
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled = true
		w.WriteHeader(http.StatusOK)
	}))

	token := signJWT(t, "wrong-secret", hs256Header, fullClaims)
	req := httptest.NewRequest("POST", "/v1/messages/request", nil)
	req.Header.Set("Authorization", "Bearer "+token)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if handlerCalled {
		t.Error("handler should not have been called for an invalid JWT")
	}
	if recorder.Code != http.StatusUnauthorized {
		t.Errorf("expected status 401, got %d", recorder.Code)
	}
}

// TestExtractTransitToken covers the pure-transit header parser used in the
// observe phase and non-auth paths.
func TestExtractTransitToken(t *testing.T) {
	newReq := func(header string) *http.Request {
		r := httptest.NewRequest("GET", "/v1/services/list", nil)
		if header != "" {
			r.Header.Set("Authorization", header)
		}
		return r
	}

	cases := []struct {
		name      string
		header    string
		wantToken string
		wantOK    bool
	}{
		{name: "no header", header: "", wantToken: "", wantOK: false},
		{name: "mh credential", header: "Bearer mh_test_svc_abc", wantToken: "", wantOK: false},
		{name: "empty bearer", header: "Bearer ", wantToken: "", wantOK: false},
		{name: "no bearer prefix", header: "mh_test_svc_abc", wantToken: "", wantOK: false},
		{name: "external token", header: "Bearer abc.def.ghi", wantToken: "abc.def.ghi", wantOK: true},
		{name: "jwt token", header: "Bearer " + hs256Header, wantToken: hs256Header, wantOK: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			token, ok := extractTransitToken(newReq(tc.header))
			if ok != tc.wantOK || token != tc.wantToken {
				t.Errorf("extractTransitToken(%q) = (%q, %v), want (%q, %v)", tc.header, token, ok, tc.wantToken, tc.wantOK)
			}
		})
	}
}

// mwMockGenerationProvider provides a fixed generation for middleware testing.
type mwMockGenerationProvider struct {
	gen uint64
}

func (m *mwMockGenerationProvider) GetGeneration(serviceID, instanceID string) uint64 {
	return m.gen
}

// testLogger returns a structured logger writing to a throwaway writer so
// middleware tests exercise the real logging path without emitting output.
func testLogger() *logging.Logger {
	return logging.New(io.Discard, logging.LevelInfo)
}
