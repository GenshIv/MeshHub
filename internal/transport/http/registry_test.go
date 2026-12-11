package http

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"meshhub/internal/core"
)

func newTestServerWithCore(t *testing.T, coreInstance core.Core) *httptest.Server {
	config := DefaultServerConfig()
	server := NewServer(coreInstance, config, testLogger())

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/messages/request", server.handleMessageRequest)
	mux.HandleFunc("/v1/services/register", server.handleRegister)
	mux.HandleFunc("/v1/services/heartbeat", server.handleHeartbeat)
	mux.HandleFunc("/v1/services/unregister", server.handleUnregister)
	mux.HandleFunc("/v1/services/", server.handleServiceGet)
	mux.HandleFunc("/health", server.handleHealth)
	mux.HandleFunc("/health/live", server.handleLive)
	mux.HandleFunc("/health/ready", server.handleReady)

	return httptest.NewServer(mux)
}

func TestHTTP_Register(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newTestServerWithCore(t, coreInstance)
	defer server.Close()

	body := `{
		"service_id": "users",
		"name": "Users Service",
		"version": "1.0.0",
		"address": "localhost:8081",
		"instance_id": "users-001",
		"methods": ["users.get", "users.create"]
	}`

	req, err := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		t.Errorf("Expected 200, got %d: %s", resp.StatusCode, string(bodyBytes))
	}
}

func TestHTTP_RegisterInvalidJSON(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newTestServerWithCore(t, coreInstance)
	defer server.Close()

	req, err := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(`{invalid}`))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("Expected 400, got %d", resp.StatusCode)
	}
}

func TestHTTP_Heartbeat(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newTestServerWithCore(t, coreInstance)
	defer server.Close()

	// Register first and get generation from response
	regBody := `{
		"service_id": "users",
		"instance_id": "users-001"
	}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, _ := http.DefaultClient.Do(req)
	regRespBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	// Parse generation from registration response

	// Extract generation from response
	var generation int64
	genPattern := regexp.MustCompile(`"generation":(\d+)`)
	matches := genPattern.FindStringSubmatch(string(regRespBytes))
	if len(matches) > 1 {
		fmt.Sscanf(matches[1], "%d", &generation)
	}

	// Send heartbeat with generation
	hbBody := fmt.Sprintf(`{
		"service_id": "users",
		"instance_id": "users-001",
		"generation": %d
	}`, generation)
	req, err := http.NewRequest("POST", server.URL+"/v1/services/heartbeat", strings.NewReader(hbBody))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		t.Errorf("Expected 200, got %d: %s", resp.StatusCode, string(bodyBytes))
	}
}

func TestHTTP_HeartbeatUnknownInstance(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newTestServerWithCore(t, coreInstance)
	defer server.Close()

	hbBody := `{
		"service_id": "unknown",
		"instance_id": "inst-001",
		"generation": 1
	}`
	req, err := http.NewRequest("POST", server.URL+"/v1/services/heartbeat", strings.NewReader(hbBody))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNotFound {
		bodyBytes, _ := io.ReadAll(resp.Body)
		t.Errorf("Expected 404, got %d: %s", resp.StatusCode, string(bodyBytes))
	}
}

func TestHTTP_Unregister(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newTestServerWithCore(t, coreInstance)
	defer server.Close()

	// Register first and get generation from response
	regBody := `{
		"service_id": "users",
		"instance_id": "users-001"
	}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, _ := http.DefaultClient.Do(req)
	regRespBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	// Parse generation from registration response

	// Extract generation from response
	var generation int64
	genPattern := regexp.MustCompile(`"generation":(\d+)`)
	matches := genPattern.FindStringSubmatch(string(regRespBytes))
	if len(matches) > 1 {
		fmt.Sscanf(matches[1], "%d", &generation)
	}

	// Unregister with generation
	unregBody := fmt.Sprintf(`{
		"service_id": "users",
		"instance_id": "users-001",
		"generation": %d
	}`, generation)
	req, err := http.NewRequest("POST", server.URL+"/v1/services/unregister", strings.NewReader(unregBody))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		t.Errorf("Expected 200, got %d: %s", resp.StatusCode, string(bodyBytes))
	}
}

func TestHTTP_GetService(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newTestServerWithCore(t, coreInstance)
	defer server.Close()

	// Register first
	regBody := `{
		"service_id": "users",
		"name": "Users Service",
		"instance_id": "users-001"
	}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, _ := http.DefaultClient.Do(req)
	resp.Body.Close()

	// Get instance info
	resp, err := http.Get(server.URL + "/v1/services/users/users-001")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		t.Errorf("Expected 200, got %d: %s", resp.StatusCode, string(bodyBytes))
	}
}

func TestHTTP_GetServiceNotFound(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newTestServerWithCore(t, coreInstance)
	defer server.Close()

	resp, err := http.Get(server.URL + "/v1/services/unknown/inst-001")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("Expected 404, got %d", resp.StatusCode)
	}
}

func TestHTTP_ListServices(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newTestServerWithCore(t, coreInstance)
	defer server.Close()

	// Register multiple services
	for _, svc := range []string{"users", "orders", "payments"} {
		regBody := `{"service_id": "` + svc + `", "instance_id": "` + svc + `-001"}`
		req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
		req.Header.Set("Content-Type", "application/json")
		resp, _ := http.DefaultClient.Do(req)
		resp.Body.Close()
	}

	// List services
	resp, err := http.Get(server.URL + "/v1/services")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		t.Errorf("Expected 200, got %d: %s", resp.StatusCode, string(bodyBytes))
		return
	}

	bodyBytes, _ := io.ReadAll(resp.Body)
	bodyStr := string(bodyBytes)
	t.Logf("List services response: %s", bodyStr)
	// Verify all 3 service names are present in the response
	if !strings.Contains(bodyStr, `"payments"`) {
		t.Errorf("Expected 'payments' in list, got: %s", bodyStr)
	}
	if !strings.Contains(bodyStr, `"users"`) {
		t.Errorf("Expected 'users' in list, got: %s", bodyStr)
	}
	if !strings.Contains(bodyStr, `"orders"`) {
		t.Errorf("Expected 'orders' in list, got: %s", bodyStr)
	}
}
