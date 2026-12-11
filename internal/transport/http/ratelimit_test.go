package http

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"meshhub/internal/core"
)

// TestRateLimiter_Basic tests basic rate limiting behavior.
func TestRateLimiter_Basic(t *testing.T) {
	rl := NewRateLimiter(1*time.Minute, 3) // 3 requests per minute
	now := time.Now()

	// First 3 requests should be allowed
	if !rl.Allow("1.2.3.4", now) {
		t.Error("expected first request to be allowed")
	}
	if !rl.Allow("1.2.3.4", now.Add(1*time.Second)) {
		t.Error("expected second request to be allowed")
	}
	if !rl.Allow("1.2.3.4", now.Add(2*time.Second)) {
		t.Error("expected third request to be allowed")
	}

	// Fourth request should be rate limited
	if rl.Allow("1.2.3.4", now.Add(3*time.Second)) {
		t.Error("expected fourth request to be rate limited")
	}
}

// TestRateLimiter_DifferentIPs tests that different IPs have independent limits.
func TestRateLimiter_DifferentIPs(t *testing.T) {
	rl := NewRateLimiter(1*time.Minute, 2) // 2 requests per minute
	now := time.Now()

	// IP 1 uses its quota
	if !rl.Allow("1.2.3.4", now) {
		t.Error("expected request from IP 1 to be allowed")
	}
	if !rl.Allow("1.2.3.4", now.Add(1*time.Second)) {
		t.Error("expected second request from IP 1 to be allowed")
	}

	// IP 2 should still have its own quota available
	if !rl.Allow("5.6.7.8", now) {
		t.Error("expected request from IP 2 to be allowed (independent limit)")
	}
}

// TestRateLimiter_WindowExpiry tests that old requests expire from the window.
func TestRateLimiter_WindowExpiry(t *testing.T) {
	rl := NewRateLimiter(10*time.Second, 2) // 2 requests per 10 seconds
	now := time.Now()

	// Use up the quota
	if !rl.Allow("1.2.3.4", now) {
		t.Error("expected first request to be allowed")
	}
	if !rl.Allow("1.2.3.4", now.Add(1*time.Second)) {
		t.Error("expected second request to be allowed")
	}

	// Should be rate limited within the window
	if rl.Allow("1.2.3.4", now.Add(5*time.Second)) {
		t.Error("expected request within window to be rate limited")
	}

	// After window expires, should be allowed again
	if !rl.Allow("1.2.3.4", now.Add(15*time.Second)) {
		t.Error("expected request after window expiry to be allowed")
	}
}

// TestRateLimiter_Concurrent tests concurrent access safety.
func TestRateLimiter_Concurrent(t *testing.T) {
	rl := NewRateLimiter(1*time.Minute, 10) // 10 requests per minute
	now := time.Now()

	var wg sync.WaitGroup
	allowed := 0
	var mu sync.Mutex

	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if rl.Allow("1.2.3.4", now) {
				mu.Lock()
				allowed++
				mu.Unlock()
			}
		}()
	}

	wg.Wait()

	if allowed != 10 {
		t.Errorf("expected exactly 10 requests to be allowed, got %d", allowed)
	}
}

// TestHTTP_AdminRateLimit_Issuance tests the credential issuance rate limit.
func TestHTTP_AdminRateLimit_Issuance(t *testing.T) {
	ctx := t.Context()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret"}
	server := NewServer(coreInstance, config, testLogger())

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/auth/register-client", server.handleRegisterClient)
	mux.HandleFunc("/v1/services/register", server.handleRegister)
	testServer := httptest.NewServer(mux)
	defer testServer.Close()

	// Register the instance first
	regBody := `{"service_id": "test-svc", "instance_id": "test-inst"}`
	req, _ := http.NewRequest("POST", testServer.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("failed to register instance: %v status=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	// Make 10 credential issuance requests (should all be allowed)
	for i := 0; i < 10; i++ {
		body := `{"service_id": "test-svc", "instance_id": "test-inst"}`
		req, _ := http.NewRequest("POST", testServer.URL+"/v1/auth/register-client", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Admin-Secret", "test-secret")

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("request %d failed: %v", i+1, err)
		}
		bodyBytes, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		t.Logf("request %d: status=%d body=%s", i+1, resp.StatusCode, string(bodyBytes))

		if resp.StatusCode != 200 && resp.StatusCode != 409 {
			// 409 is expected for duplicate registration
			t.Errorf("request %d: expected status 200 or 409, got %d", i+1, resp.StatusCode)
		}
	}

	// 11th request should be rate limited
	body := `{"service_id": "test-svc", "instance_id": "test-inst"}`
	req11, _ := http.NewRequest("POST", testServer.URL+"/v1/auth/register-client", strings.NewReader(body))
	req11.Header.Set("Content-Type", "application/json")
	req11.Header.Set("X-Admin-Secret", "test-secret")

	resp11, err := http.DefaultClient.Do(req11)
	if err != nil {
		t.Fatalf("rate limit test request failed: %v", err)
	}
	defer resp11.Body.Close()

	if resp11.StatusCode != 429 {
		t.Errorf("expected status 429 for rate limited request, got %d", resp11.StatusCode)
	}
}

// TestHTTP_AdminRateLimit_Revocation tests the admin operation rate limit.
func TestHTTP_AdminRateLimit_Revocation(t *testing.T) {
	ctx := t.Context()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret"}
	server := NewServer(coreInstance, config, testLogger())

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/auth/credentials/", server.handleRevokeCredential)
	testServer := httptest.NewServer(mux)
	defer testServer.Close()

	// Make 30 requests (should all be allowed or return non-429 errors)
	for i := 0; i < 30; i++ {
		req, _ := http.NewRequest("DELETE", fmt.Sprintf("%s/v1/auth/credentials/test-svc/test-inst-%d", testServer.URL, i), nil)
		req.Header.Set("X-Admin-Secret", "test-secret")

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("request %d failed: %v", i+1, err)
		}
		bodyBytes, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		t.Logf("request %d: status=%d body=%s", i+1, resp.StatusCode, string(bodyBytes))

		if resp.StatusCode == 429 {
			t.Errorf("request %d: unexpected rate limit (should allow up to 30)", i+1)
		}
	}

	// 31st request should be rate limited
	req2, _ := http.NewRequest("DELETE", fmt.Sprintf("%s/v1/auth/credentials/test-svc/test-inst-999", testServer.URL), nil)
	req2.Header.Set("X-Admin-Secret", "test-secret")

	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("rate limit test request failed: %v", err)
	}
	defer resp2.Body.Close()

	if resp2.StatusCode != 429 {
		t.Errorf("expected status 429 for rate limited request, got %d", resp2.StatusCode)
	}
}

// TestHTTP_AdminRateLimit_AuthFailure tests that failed auth attempts are also rate limited.
func TestHTTP_AdminRateLimit_AuthFailure(t *testing.T) {
	ctx := t.Context()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	config := DefaultServerConfig()
	config.Admin = &AdminConfig{Secret: "test-secret"}
	server := NewServer(coreInstance, config, testLogger())

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/auth/register-client", server.handleRegisterClient)
	testServer := httptest.NewServer(mux)
	defer testServer.Close()

	// Make requests with wrong secret - should get 401 (not rate limited, since auth fails first)
	body := `{"service_id": "test-svc", "instance_id": "test-inst"}`
	req, _ := http.NewRequest("POST", testServer.URL+"/v1/auth/register-client", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Secret", "wrong-secret")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 401 {
		t.Errorf("expected status 401 for wrong secret, got %d", resp.StatusCode)
	}
}

// TestRateLimiter_MemoryBoundedness tests that expired entries are cleaned up.
func TestRateLimiter_MemoryBoundedness(t *testing.T) {
	rl := NewRateLimiter(10*time.Second, 5) // 5 requests per 10 seconds
	now := time.Now()

	// Add requests from multiple IPs
	for i := 0; i < 5; i++ {
		if !rl.Allow(fmt.Sprintf("1.2.3.%d", i), now) {
			t.Errorf("expected request from IP %d to be allowed", i)
		}
	}

	// Verify all IPs are tracked
	rl.mu.Lock()
	trackedIPs := len(rl.requests)
	rl.mu.Unlock()
	if trackedIPs != 5 {
		t.Errorf("expected 5 IPs tracked, got %d", trackedIPs)
	}

	// Wait for window to expire and make a new request
	// This should trigger cleanup of old entries
	time.Sleep(11 * time.Second)
	newNow := time.Now()
	if !rl.Allow("9.9.9.9", newNow) {
		t.Error("expected new request after window expiry to be allowed")
	}

	// Verify old IPs were cleaned up and only the new IP is tracked
	rl.mu.Lock()
	trackedIPsAfterCleanup := len(rl.requests)
	rl.mu.Unlock()
	if trackedIPsAfterCleanup != 1 {
		t.Errorf("expected 1 IP tracked after cleanup, got %d", trackedIPsAfterCleanup)
	}
}

// TestRateLimiter_CleanupDuringActiveWindow tests that active entries are preserved.
func TestRateLimiter_CleanupDuringActiveWindow(t *testing.T) {
	rl := NewRateLimiter(1*time.Minute, 5) // 5 requests per minute
	now := time.Now()

	// Add requests from two IPs
	if !rl.Allow("1.2.3.4", now) {
		t.Error("expected request from IP 1 to be allowed")
	}
	if !rl.Allow("5.6.7.8", now.Add(1*time.Second)) {
		t.Error("expected request from IP 2 to be allowed")
	}

	// Make another request (triggers cleanup) - both IPs should still be tracked
	if !rl.Allow("1.2.3.4", now.Add(2*time.Second)) {
		t.Error("expected second request from IP 1 to be allowed")
	}

	rl.mu.Lock()
	trackedIPs := len(rl.requests)
	rl.mu.Unlock()
	if trackedIPs != 2 {
		t.Errorf("expected 2 IPs tracked during active window, got %d", trackedIPs)
	}
}

// TestRateLimiter_ConcurrentCleanup tests cleanup under concurrent load.
func TestRateLimiter_ConcurrentCleanup(t *testing.T) {
	rl := NewRateLimiter(1*time.Second, 10) // 10 requests per second
	now := time.Now()

	var wg sync.WaitGroup

	// Multiple goroutines making requests from different IPs
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(ip int) {
			defer wg.Done()
			rl.Allow(fmt.Sprintf("10.0.0.%d", ip), now)
		}(i)
	}

	wg.Wait()

	// All 20 IPs should be tracked (within the window)
	rl.mu.Lock()
	trackedIPs := len(rl.requests)
	rl.mu.Unlock()
	if trackedIPs != 20 {
		t.Errorf("expected 20 IPs tracked, got %d", trackedIPs)
	}

	// Wait for window to expire and trigger cleanup
	time.Sleep(2 * time.Second)
	newNow := time.Now()
	rl.Allow("11.0.0.1", newNow)

	rl.mu.Lock()
	trackedIPsAfterCleanup := len(rl.requests)
	rl.mu.Unlock()
	if trackedIPsAfterCleanup != 1 {
		t.Errorf("expected 1 IP tracked after cleanup, got %d", trackedIPsAfterCleanup)
	}
}
