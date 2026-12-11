package http

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"

	"meshhub/internal/core"
)

// TestContract_HealthNotReadyCanonical verifies that the /health endpoint
// returns a canonical error response when not ready.
func TestContract_HealthNotReadyCanonical(t *testing.T) {
	coreInstance := core.NewCore()
	// Do NOT start the core — it should be not ready

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	resp, err := http.Get(server.URL + "/health")
	if err != nil {
		t.Fatalf("health request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 503 {
		t.Errorf("expected status 503, got %d", resp.StatusCode)
	}

	body := readJSON(t, resp)

	// Verify canonical error structure
	if !strings.Contains(body, `"error":"not_ready"`) {
		t.Errorf("expected error code 'not_ready', got: %s", body)
	}
	if !strings.Contains(body, `"message":"service not ready"`) {
		t.Errorf("expected message 'service not ready', got: %s", body)
	}

}

// TestContract_HealthReadySuccess verifies that the /health endpoint
// returns the unchanged success response when ready.
func TestContract_HealthReadySuccess(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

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
}

// TestContract_SanitizationNotRegistered verifies that "not registered"
// errors are sanitized and do not expose internal service/instance IDs.
func TestContract_SanitizationNotRegistered(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Heartbeat for unknown instance — should trigger "not registered" error path
	body := `{"service_id": "unknown-svc", "instance_id": "unknown-inst", "generation": 1}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/heartbeat", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 404 {
		t.Errorf("expected status 404, got %d", resp.StatusCode)
	}

	// Empty body should result in invalid_json or read_error (both are valid)
	respBody := readJSON(t, resp)
	if !strings.Contains(respBody, `"error":"not_found"`) {
		t.Errorf("expected error code 'not_found', got: %s", respBody)
	}

	msg := respBody
	// Verify no internal identifiers are exposed
	if strings.Contains(msg, "unknown-svc") || strings.Contains(msg, "unknown-inst") {
		t.Errorf("error message exposes internal identifiers: %s", msg)
	}
	if strings.Contains(msg, "not registered") {
		t.Errorf("error message exposes raw Registry error string: %s", msg)
	}
}

// TestContract_SanitizationStaleGeneration verifies that stale generation
// errors are sanitized.
func TestContract_SanitizationStaleGeneration(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register instance
	regBody := `{"service_id": "stale-test", "instance_id": "stale-inst-1"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("register failed: %v status=%d", err, resp.StatusCode)
	}
	regRespBytes, _ := io.ReadAll(resp.Body)

	// Extract generation from response
	var generation int64
	genPattern := regexp.MustCompile(`"generation":(\d+)`)
	matches := genPattern.FindStringSubmatch(string(regRespBytes))
	if len(matches) > 1 {
		fmt.Sscanf(matches[1], "%d", &generation)
	}

	// Heartbeat with wrong (future) generation — should trigger "stale heartbeat" error path
	wrongGeneration := generation + 100
	hbBody := fmt.Sprintf(`{"service_id": "stale-test", "instance_id": "stale-inst-1", "generation": %d}`, wrongGeneration)
	req, _ = http.NewRequest("POST", server.URL+"/v1/services/heartbeat", strings.NewReader(hbBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 409 {
		t.Errorf("expected status 409, got %d", resp.StatusCode)
	}

	// Empty body should result in invalid_json or read_error (both are valid)
	respBody := readJSON(t, resp)
	if !strings.Contains(respBody, `"error":"stale_generation"`) {
		t.Errorf("expected error code 'stale_generation', got: %s", respBody)
	}

	msg := respBody
	// Verify sanitized message — should not contain raw Registry error string or identifiers
	if strings.Contains(msg, "stale heartbeat") || strings.Contains(msg, "stale-test") {
		t.Errorf("error message exposes raw Registry error string or identifiers: %s", msg)
	}
}

// TestContract_RegistrationIdempotent verifies that duplicate registration
// is idempotent (succeeds with new generation) rather than returning an error.
func TestContract_RegistrationIdempotent(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register instance twice — both should succeed (idempotent re-registration)
	regBody := `{"service_id": "dup-test", "instance_id": "dup-inst-1"}`
	var gen1, gen2 int64
	for i := 0; i < 2; i++ {
		req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != 200 {
			t.Errorf("register expected status 200, got %d", resp.StatusCode)
		}

		respBytes, _ := io.ReadAll(resp.Body)

		// Extract generation from response using regex
		var generation int64
		genPattern := regexp.MustCompile(`"generation":(\d+)`)
		matches := genPattern.FindStringSubmatch(string(respBytes))
		if len(matches) > 1 {
			fmt.Sscanf(matches[1], "%d", &generation)
		}

		if i == 0 {
			gen1 = generation
		} else {
			gen2 = generation
			// Second registration should have a higher generation
			if gen2 <= gen1 {
				t.Errorf("expected second generation (%d) to be greater than first (%d)", gen2, gen1)
			}
		}
	}
}

// TestContract_UnknownPending verifies the unknown_pending error code.
func TestContract_UnknownPending(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Send response for non-existent request
	body := `{
		"message_id": "resp-unknown",
		"parent_id": "msg-does-not-exist",
		"trace_id": "trace-unknown",
		"source": "svc-b",
		"destination": "svc-a",
		"type": "response",
		"method": "test",
		"timestamp": 1700000000,
		"payload": {}
	}`

	req, _ := http.NewRequest("POST", server.URL+"/v1/messages/response", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 404 {
		t.Errorf("expected status 404, got %d", resp.StatusCode)
	}

	// Empty body should result in invalid_json or read_error (both are valid)
	respBody := readJSON(t, resp)
	if !strings.Contains(respBody, `"error":"unknown_pending"`) {
		t.Errorf("expected error code 'unknown_pending', got: %s", respBody)
	}
}

// TestContract_UnsupportedMediaType verifies the unsupported_media_type error code.
func TestContract_UnsupportedMediaType(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	body := `{"service_id": "s", "instance_id": "i"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/messages/request", strings.NewReader(body))
	req.Header.Set("Content-Type", "text/plain")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 415 {
		t.Errorf("expected status 415, got %d", resp.StatusCode)
	}

	// Empty body should result in invalid_json or read_error (both are valid)
	respBody := readJSON(t, resp)
	if !strings.Contains(respBody, `"error":"unsupported_media_type"`) {
		t.Errorf("expected error code 'unsupported_media_type', got: %s", respBody)
	}
}

// TestContract_MissingRequiredField verifies the missing_required_field error code.
func TestContract_MissingRequiredField(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Poll without service_id or instance_id
	resp, err := http.Get(server.URL + "/v1/messages/poll")
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 400 {
		t.Errorf("expected status 400, got %d", resp.StatusCode)
	}

	// Empty body should result in invalid_json or read_error (both are valid)
	respBody := readJSON(t, resp)
	if !strings.Contains(respBody, `"error":"missing_required_field"`) {
		t.Errorf("expected error code 'missing_required_field', got: %s", respBody)
	}
}

// TestContract_InvalidTimeout verifies the invalid_timeout error code.
func TestContract_InvalidTimeout(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register and heartbeat instance first so timeout validation is reached
	regBody := `{"service_id": "timeout-test", "instance_id": "timeout-inst-1"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("register failed: %v status=%d", err, resp.StatusCode)
	}
	regRespBytes, _ := io.ReadAll(resp.Body)

	// Extract generation from response
	var generation int64
	genPattern := regexp.MustCompile(`"generation":(\d+)`)
	matches := genPattern.FindStringSubmatch(string(regRespBytes))
	if len(matches) > 1 {
		fmt.Sscanf(matches[1], "%d", &generation)
	}

	hbBody := fmt.Sprintf(`{"service_id": "timeout-test", "instance_id": "timeout-inst-1", "generation": %d}`, generation)
	req, _ = http.NewRequest("POST", server.URL+"/v1/services/heartbeat", strings.NewReader(hbBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("heartbeat failed: %v status=%d", err, resp.StatusCode)
	}
	io.ReadAll(resp.Body)

	// Now poll with invalid timeout format
	resp, err = http.Get(server.URL + "/v1/messages/poll?service_id=timeout-test&instance_id=timeout-inst-1&timeout=invalid")
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 400 {
		t.Errorf("expected status 400, got %d", resp.StatusCode)
	}

	// Empty body should result in invalid_json or read_error (both are valid)
	respBody := readJSON(t, resp)
	if !strings.Contains(respBody, `"error":"invalid_timeout"`) {
		t.Errorf("expected error code 'invalid_timeout', got: %s", respBody)
	}
}

// TestContract_ReadError verifies the read_error error code.
func TestContract_ReadError(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Send malformed body that cannot be read
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(""))
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	// Empty body should result in invalid_json or read_error (both are valid)
	respBody := readJSON(t, resp)
	if !strings.Contains(respBody, `"error":"invalid_json"`) && !strings.Contains(respBody, `"error":"read_error"`) {
		t.Errorf("expected error code 'invalid_json' or 'read_error', got: %s", respBody)
	}
}

// TestContract_SuccessCompatibilityRegister verifies register success response.
func TestContract_SuccessCompatibilityRegister(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	body := `{"service_id": "compat-test", "instance_id": "compat-inst-1"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	// Empty body should result in invalid_json or read_error (both are valid)
	respBody := readJSON(t, resp)
	if !strings.Contains(respBody, `"status":"registered"`) {
		t.Errorf("expected status 'registered', got: %s", respBody)
	}
	if !strings.Contains(respBody, `"service_id":"compat-test"`) {
		t.Errorf("expected service_id 'compat-test', got: %s", respBody)
	}
	if !strings.Contains(respBody, `"instance_id":"compat-inst-1"`) {
		t.Errorf("expected instance_id 'compat-inst-1', got: %s", respBody)
	}
	if !strings.Contains(respBody, `"generation":`) {
		t.Errorf("response missing 'generation' field")
	}
}

// TestContract_SuccessCompatibilityHeartbeat verifies heartbeat success response.
func TestContract_SuccessCompatibilityHeartbeat(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register first
	regBody := `{"service_id": "hb-test", "instance_id": "hb-inst-1"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("register failed: %v status=%d", err, resp.StatusCode)
	}
	regRespBytes, _ := io.ReadAll(resp.Body)

	// Extract generation from response
	var generation int64
	genPattern := regexp.MustCompile(`"generation":(\d+)`)
	matches := genPattern.FindStringSubmatch(string(regRespBytes))
	if len(matches) > 1 {
		fmt.Sscanf(matches[1], "%d", &generation)
	}

	// Heartbeat
	hbBody := fmt.Sprintf(`{"service_id": "hb-test", "instance_id": "hb-inst-1", "generation": %d}`, generation)
	req, _ = http.NewRequest("POST", server.URL+"/v1/services/heartbeat", strings.NewReader(hbBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	// Empty body should result in invalid_json or read_error (both are valid)
	respBody := readJSON(t, resp)
	if !strings.Contains(respBody, `"status":"ok"`) {
		t.Errorf("expected status 'ok', got: %s", respBody)
	}
}

// TestContract_SuccessCompatibilityUnregister verifies unregister success response.
func TestContract_SuccessCompatibilityUnregister(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register first
	regBody := `{"service_id": "unreg-test", "instance_id": "unreg-inst-1"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("register failed: %v status=%d", err, resp.StatusCode)
	}
	regRespBytes, _ := io.ReadAll(resp.Body)

	// Extract generation from response
	var generation int64
	genPattern := regexp.MustCompile(`"generation":(\d+)`)
	matches := genPattern.FindStringSubmatch(string(regRespBytes))
	if len(matches) > 1 {
		fmt.Sscanf(matches[1], "%d", &generation)
	}

	// Unregister
	unregBody := fmt.Sprintf(`{"service_id": "unreg-test", "instance_id": "unreg-inst-1", "generation": %d}`, generation)
	req, _ = http.NewRequest("POST", server.URL+"/v1/services/unregister", strings.NewReader(unregBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	// Empty body should result in invalid_json or read_error (both are valid)
	respBody := readJSON(t, resp)
	if !strings.Contains(respBody, `"status":"unregistered"`) {
		t.Errorf("expected status 'unregistered', got: %s", respBody)
	}
}

// TestContract_SuccessCompatibilitySubscribe verifies subscribe success response.
func TestContract_SuccessCompatibilitySubscribe(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register instance first (required for subscription)
	regBody := `{"service_id": "sub-test", "instance_id": "sub-inst-1"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("register failed: %v status=%d", err, resp.StatusCode)
	}
	io.ReadAll(resp.Body)

	body := `{"service_id": "sub-test", "instance_id": "sub-inst-1", "topic": "test-topic"}`
	req, _ = http.NewRequest("POST", server.URL+"/v1/topics/subscribe", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	// Empty body should result in invalid_json or read_error (both are valid)
	respBody := readJSON(t, resp)
	if !strings.Contains(respBody, `"status":"subscribed"`) {
		t.Errorf("expected status 'subscribed', got: %s", respBody)
	}
}

// TestContract_SuccessCompatibilityUnsubscribe verifies unsubscribe success response.
func TestContract_SuccessCompatibilityUnsubscribe(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	body := `{"service_id": "unsub-test", "instance_id": "unsub-inst-1", "topic": "test-topic"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/topics/unsubscribe", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	// Empty body should result in invalid_json or read_error (both are valid)
	respBody := readJSON(t, resp)
	if !strings.Contains(respBody, `"status":"unsubscribed"`) {
		t.Errorf("expected status 'unsubscribed', got: %s", respBody)
	}
}

// TestContract_SuccessCompatibilityListServices verifies list services success response.
func TestContract_SuccessCompatibilityListServices(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	resp, err := http.Get(server.URL + "/v1/services")
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	// Empty body should result in invalid_json or read_error (both are valid)
	respBody := readJSON(t, resp)
	if !strings.Contains(respBody, `"services"`) {
		t.Errorf("response missing 'services' field")
	}
}

// TestContract_SuccessCompatibilityListSubscriptions verifies list subscriptions success response.
func TestContract_SuccessCompatibilityListSubscriptions(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	resp, err := http.Get(server.URL + "/v1/topics/subscriptions")
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	// Empty body should result in invalid_json or read_error (both are valid)
	respBody := readJSON(t, resp)
	if !strings.Contains(respBody, `"subscriptions"`) {
		t.Errorf("response missing 'subscriptions' field")
	}
}

// TestContract_SuccessCompatibilityListTopics verifies list topics success response.
func TestContract_SuccessCompatibilityListTopics(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	resp, err := http.Get(server.URL + "/v1/topics")
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	// Empty body should result in invalid_json or read_error (both are valid)
	respBody := readJSON(t, resp)
	if !strings.Contains(respBody, `"topics"`) {
		t.Errorf("response missing 'topics' field")
	}
}

// TestContract_SanitizeErrorMessage verifies the sanitizeErrorMessage function.
func TestContract_SanitizeErrorMessage(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "simple message",
			input:    "resource not found",
			expected: "resource not found",
		},
		{
			name:     "message with stack trace",
			input:    "error occurred\ngoroutine 1 [running]:\nmain.func()\n\t/path/to/file.go:42 +0x100",
			expected: "error occurred",
		},
		{
			name:     "message with file path pattern",
			input:    "validation failed\n(/path/to/registry.go:123)",
			expected: "validation failed",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result := sanitizeErrorMessage(tc.input)
			if result != tc.expected {
				t.Errorf("expected '%s', got '%s'", tc.expected, result)
			}
		})
	}
}

// TestContract_PollTimeout verifies Long Polling timeout error code.
func TestContract_PollTimeout(t *testing.T) {
	ctx := context.Background()
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register and heartbeat to make instance healthy
	regBody := `{"service_id": "timeout-test", "instance_id": "timeout-inst-1"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("register failed: %v status=%d", err, resp.StatusCode)
	}
	regRespBytes, _ := io.ReadAll(resp.Body)

	// Extract generation from response
	var generation int64
	genPattern := regexp.MustCompile(`"generation":(\d+)`)
	matches := genPattern.FindStringSubmatch(string(regRespBytes))
	if len(matches) > 1 {
		fmt.Sscanf(matches[1], "%d", &generation)
	}

	hbBody := fmt.Sprintf(`{"service_id": "timeout-test", "instance_id": "timeout-inst-1", "generation": %d}`, generation)
	req, _ = http.NewRequest("POST", server.URL+"/v1/services/heartbeat", strings.NewReader(hbBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("heartbeat failed: %v status=%d", err, resp.StatusCode)
	}
	io.ReadAll(resp.Body)

	// Poll with very short timeout — should return timeout or not_found
	pollURL := fmt.Sprintf("%s/v1/messages/poll?service_id=timeout-test&instance_id=timeout-inst-1&generation=%d&timeout=100ms", server.URL, generation)
	req, _ = http.NewRequest("GET", pollURL, nil)

	start := time.Now()
	resp, err = http.DefaultClient.Do(req)
	duration := time.Since(start)
	if err != nil {
		t.Fatalf("poll request failed: %v", err)
	}
	defer resp.Body.Close()

	// Should have waited at least 100ms
	if duration < 50*time.Millisecond {
		t.Errorf("poll returned too quickly (%v), expected at least 50ms", duration)
	}

	// Timeout or not_found are both acceptable for empty queue timeout
	var body string
	if resp.StatusCode == 200 {
		body = readJSON(t, resp)
		if strings.Contains(body, `"error":"`) {
			t.Errorf("unexpected error in successful poll response: %s", body)
		}
	} else if resp.StatusCode == 404 || resp.StatusCode == 408 {
		body = readJSON(t, resp)
		if !strings.Contains(body, `"error":"not_found"`) && !strings.Contains(body, `"error":"timeout"`) {
			t.Errorf("expected error code 'not_found' or 'timeout', got: %s", body)
		}
	} else {
		t.Errorf("unexpected status %d for poll timeout", resp.StatusCode)
	}
}
