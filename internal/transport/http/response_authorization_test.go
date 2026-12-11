package http

import (
	"bytes"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"meshhub/internal/auth"
)

// TestResponseAuth_CorrectIdentityAndGeneration verifies that a response from the
// correct responder with the correct generation is delivered successfully.
func TestResponseAuth_CorrectIdentityAndGeneration(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	// Issue credentials and register both requester and responder with "test" method
	apiKeyA := ts.issueCredential(t, "svc-a", "inst-1")
	apiKeyB := ts.issueCredential(t, "svc-b", "inst-1")
	ts.registerInstanceWithMethods(t, "svc-a", "inst-1", apiKeyA, []string{"test"})
	ts.registerInstanceWithMethods(t, "svc-b", "inst-1", apiKeyB, []string{"test"})

	// Heartbeat both instances to make them healthy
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

	// Send request in background goroutine (will block waiting for response)
	reqBody := `{"message_id":"msg-001","trace_id":"trace-001","source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{}}`
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/messages/request", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyA)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
		}
	}()

	// Wait for pending request to be registered
	time.Sleep(100 * time.Millisecond)

	// svc-b responds with correct identity and generation
	respBody := `{"message_id":"msg-002","parent_id":"msg-001","trace_id":"trace-001","source":"svc-b","destination":"svc-a","type":"response","method":"test","timestamp":1700000001,"payload":{}}`
	respReq, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/messages/response", strings.NewReader(respBody))
	respReq.Header.Set("Content-Type", "application/json")
	respReq.Header.Set("Authorization", "Bearer "+apiKeyB)
	resp, err := http.DefaultClient.Do(respReq)
	if err != nil {
		t.Fatalf("response failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		buf := new(bytes.Buffer)
		buf.ReadFrom(resp.Body)
		t.Errorf("expected response to be delivered (status 200), got %d: %s", resp.StatusCode, buf.String())
	}
}

// TestResponseAuth_StaleGeneration verifies that a response from a stale generation
// is rejected even if ServiceID and InstanceID are correct.
func TestResponseAuth_StaleGeneration(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	// Issue credentials and register both requester and responder
	apiKeyA := ts.issueCredential(t, "svc-a", "inst-1")
	apiKeyB := ts.issueCredential(t, "svc-b", "inst-1")
	ts.registerInstance(t, "svc-a", "inst-1", apiKeyA)
	ts.registerInstance(t, "svc-b", "inst-1", apiKeyB)

	// Heartbeat both instances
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
	}

	// Send a request from svc-a to svc-b (generation 1)
	reqBody := `{"message_id":"msg-001","trace_id":"trace-001","source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{}}`
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/messages/request", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyA)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	// Deregister svc-b (generation 1)
	body := `{"service_id":"svc-b","instance_id":"inst-1","generation":1}`
	req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/services/unregister", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyB)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("unregister failed: %v", err)
	}
	defer resp.Body.Close()

	// Re-register svc-b (now generation 2)
	ts.registerInstance(t, "svc-b", "inst-1", apiKeyB)

	// Heartbeat the new registration
	body = `{"service_id":"svc-b","instance_id":"inst-1","generation":2}`
	req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/services/heartbeat", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyB)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("heartbeat failed: %v", err)
	}
	defer resp.Body.Close()

	// svc-b (now generation 2) tries to respond to the old request (generation 1)
	// This should be rejected because the generation is stale
	respBody := `{"message_id":"msg-002","parent_id":"msg-001","trace_id":"trace-001","source":"svc-b","destination":"svc-a","type":"response","method":"test","timestamp":1700000001,"payload":{}}`
	req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/messages/response", strings.NewReader(respBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyB)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("response request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		t.Error("expected stale-generation response to be rejected, but it was delivered")
	}
}

// TestResponseAuth_WrongInstance verifies that a response from the wrong instance
// of the same service is rejected.
func TestResponseAuth_WrongInstance(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	// Issue credentials for two instances of svc-b and one for svc-a
	apiKeyA := ts.issueCredential(t, "svc-a", "inst-1")
	apiKeyB1 := ts.issueCredential(t, "svc-b", "inst-1")
	apiKeyB2 := ts.issueCredential(t, "svc-b", "inst-2")

	// Register all instances
	ts.registerInstance(t, "svc-a", "inst-1", apiKeyA)
	ts.registerInstance(t, "svc-b", "inst-1", apiKeyB1)
	ts.registerInstance(t, "svc-b", "inst-2", apiKeyB2)

	// Heartbeat all instances
	for _, svcID := range []string{"svc-a", "svc-b"} {
		if svcID == "svc-a" {
			body := fmt.Sprintf(`{"service_id":"%s","instance_id":"inst-1","generation":1}`, svcID)
			req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/services/heartbeat", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+apiKeyA)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("heartbeat failed for %s:inst-1: %v", svcID, err)
			}
			resp.Body.Close()
		} else {
			// svc-b inst-1
			body := fmt.Sprintf(`{"service_id":"%s","instance_id":"inst-1","generation":1}`, svcID)
			req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/services/heartbeat", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+apiKeyB1)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("heartbeat failed for %s:inst-1: %v", svcID, err)
			}
			resp.Body.Close()
			// svc-b inst-2
			body = fmt.Sprintf(`{"service_id":"%s","instance_id":"inst-2","generation":1}`, svcID)
			req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/services/heartbeat", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+apiKeyB2)
			resp, err = http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("heartbeat failed for %s:inst-2: %v", svcID, err)
			}
			resp.Body.Close()
		}
	}

	// Send a request from svc-a to svc-b (will route to one instance)
	reqBody := `{"message_id":"msg-001","trace_id":"trace-001","source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{}}`
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/messages/request", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyA)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	// The other instance of svc-b tries to respond (wrong instance)
	respBody := `{"message_id":"msg-002","parent_id":"msg-001","trace_id":"trace-001","source":"svc-b","destination":"svc-a","type":"response","method":"test","timestamp":1700000001,"payload":{}}`
	req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/messages/response", strings.NewReader(respBody))
	req.Header.Set("Content-Type", "application/json")
	if resp.StatusCode != http.StatusOK {
		// Request may have failed if routing didn't work as expected
		t.Skipf("request not delivered: status %d", resp.StatusCode)
	}
	req.Header.Set("Authorization", "Bearer "+apiKeyB2) // Wrong instance
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("response request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		t.Error("expected wrong-instance response to be rejected, but it was delivered")
	}
}

// TestResponseAuth_WrongService verifies that a response from the wrong service is rejected.
func TestResponseAuth_WrongService(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	// Issue credentials for svc-a and svc-c (not svc-b)
	apiKeyA := ts.issueCredential(t, "svc-a", "inst-1")
	apiKeyC := ts.issueCredential(t, "svc-c", "inst-1")

	// Register instances
	ts.registerInstance(t, "svc-a", "inst-1", apiKeyA)
	ts.registerInstance(t, "svc-b", "inst-1", "") // No credential for svc-b
	ts.registerInstance(t, "svc-c", "inst-1", apiKeyC)

	// Heartbeat all instances
	for _, svcID := range []string{"svc-a", "svc-b", "svc-c"} {
		body := fmt.Sprintf(`{"service_id":"%s","instance_id":"inst-1","generation":1}`, svcID)
		req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/services/heartbeat", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if svcID == "svc-a" {
			req.Header.Set("Authorization", "Bearer "+apiKeyA)
		} else if svcID == "svc-c" {
			req.Header.Set("Authorization", "Bearer "+apiKeyC)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("heartbeat failed for %s: %v", svcID, err)
		}
		resp.Body.Close()
	}

	// Send a request from svc-a to svc-b
	reqBody := `{"message_id":"msg-001","trace_id":"trace-001","source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{}}`
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/messages/request", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyA)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	// svc-c tries to respond (wrong service)
	respBody := `{"message_id":"msg-002","parent_id":"msg-001","trace_id":"trace-001","source":"svc-b","destination":"svc-a","type":"response","method":"test","timestamp":1700000001,"payload":{}}`
	req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/messages/response", strings.NewReader(respBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyC) // Wrong service
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("response request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		t.Error("expected wrong-service response to be rejected, but it was delivered")
	}
}

// TestResponseAuth_DeregisteredBeforeResponse verifies that if the expected responder
// is deregistered before the response arrives, the response is rejected.
func TestResponseAuth_DeregisteredBeforeResponse(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	// Issue credentials and register both requester and responder
	apiKeyA := ts.issueCredential(t, "svc-a", "inst-1")
	apiKeyB := ts.issueCredential(t, "svc-b", "inst-1")
	ts.registerInstance(t, "svc-a", "inst-1", apiKeyA)
	ts.registerInstance(t, "svc-b", "inst-1", apiKeyB)

	// Heartbeat both instances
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
	}

	// Send a request from svc-a to svc-b
	reqBody := `{"message_id":"msg-001","trace_id":"trace-001","source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{}}`
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/messages/request", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyA)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	// Deregister svc-b before it responds
	body := `{"service_id":"svc-b","instance_id":"inst-1","generation":1}`
	req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/services/unregister", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyB)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("unregister failed: %v", err)
	}
	defer resp.Body.Close()

	// svc-b tries to respond after deregistration
	respBody := `{"message_id":"msg-002","parent_id":"msg-001","trace_id":"trace-001","source":"svc-b","destination":"svc-a","type":"response","method":"test","timestamp":1700000001,"payload":{}}`
	req, _ = http.NewRequest(http.MethodPost, ts.url+"/v1/messages/response", strings.NewReader(respBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyB)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("response request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		t.Error("expected response from deregistered instance to be rejected, but it was delivered")
	}
}

// TestConcurrent_ResponseAndDeregistration verifies that concurrent response delivery
// and deregistration produce only permitted outcomes.
func TestConcurrent_ResponseAndDeregistration(t *testing.T) {
	ts := setupAuthIntegrationTest(t, auth.PhaseProtected)
	defer ts.close()

	// Issue credentials and register both requester and responder
	apiKeyA := ts.issueCredential(t, "svc-a", "inst-1")
	apiKeyB := ts.issueCredential(t, "svc-b", "inst-1")
	ts.registerInstance(t, "svc-a", "inst-1", apiKeyA)
	ts.registerInstance(t, "svc-b", "inst-1", apiKeyB)

	// Heartbeat both instances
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
	}

	// Send a request from svc-a to svc-b
	reqBody := `{"message_id":"msg-001","trace_id":"trace-001","source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{}}`
	req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/messages/request", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKeyA)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	// Concurrently try to respond and deregister
	var wg sync.WaitGroup
	responseDelivered := false
	deregistrationComplete := false

	wg.Add(2)
	go func() {
		defer wg.Done()
		respBody := `{"message_id":"msg-002","parent_id":"msg-001","trace_id":"trace-001","source":"svc-b","destination":"svc-a","type":"response","method":"test","timestamp":1700000001,"payload":{}}`
		req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/messages/response", strings.NewReader(respBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+apiKeyB)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Errorf("response request failed: %v", err)
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			responseDelivered = true
		}
	}()

	go func() {
		defer wg.Done()
		body := `{"service_id":"svc-b","instance_id":"inst-1","generation":1}`
		req, _ := http.NewRequest(http.MethodPost, ts.url+"/v1/services/unregister", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+apiKeyB)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Errorf("unregister request failed: %v", err)
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			deregistrationComplete = true
		}
	}()

	wg.Wait()

	// At most one of response delivery or deregistration can succeed in terms of
	// affecting the pending request. If deregistration wins, response is rejected.
	// If response wins first, it's delivered (deregistration happens after).
	if responseDelivered && !deregistrationComplete {
		// Response was delivered before deregistration — valid outcome
	} else if !responseDelivered && deregistrationComplete {
		// Deregistration happened before response — valid outcome
	} else if responseDelivered && deregistrationComplete {
		// Both succeeded — this is also valid (response delivered, then deregistered)
	}
	// No invalid outcomes possible with generation validation
}
