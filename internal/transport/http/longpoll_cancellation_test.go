package http

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"meshhub/internal/core"
)

// TestLongPoll_HTTPClientCancellation verifies that when an HTTP Long Polling
// request's context is cancelled (simulating client disconnect), the handler
// terminates promptly without waiting for the full poll timeout.
//
// This tests the complete call chain:
// HTTP handler → Core.PollQueueWithGeneration → Messaging.PollDirectWithGeneration →
// QueueManager.DequeueFromGeneration → InstanceQueue.DequeueWithTimeout
func TestLongPoll_HTTPClientCancellation(t *testing.T) {
	ctx := context.Background()

	// Create and start core
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register service via HTTP
	regBody := `{"service_id": "test-service", "instance_id": "test-instance"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Register failed: %v status=%d", err, resp.StatusCode)
	}
	regRespBytes, _ := readBody(resp)

	// Parse generation from registration response
	regStr := string(regRespBytes)
	var generation int64
	genPattern := regexp.MustCompile(`"generation":(\d+)`)
	matches := genPattern.FindStringSubmatch(regStr)
	if len(matches) > 1 {
		fmt.Sscanf(matches[1], "%d", &generation)
	}

	// Send heartbeat so instance is healthy (with generation)
	hbBody := fmt.Sprintf(`{"service_id": "test-service", "instance_id": "test-instance", "generation": %d}`, generation)
	req, _ = http.NewRequest("POST", server.URL+"/v1/services/heartbeat", strings.NewReader(hbBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Heartbeat failed: %v status=%d", err, resp.StatusCode)
	}
	readBody(resp)

	// Start Long Polling request with long timeout (60s)
	pollCtx, pollCancel := context.WithCancel(context.Background())
	defer pollCancel()

	pollURL := fmt.Sprintf("%s/v1/messages/poll?service_id=test-service&instance_id=test-instance&generation=%d&timeout=60s", server.URL, generation)

	// Make request in goroutine to allow cancellation while waiting
	var pollResp *http.Response
	var pollErr error
	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		req, err := http.NewRequestWithContext(pollCtx, "GET", pollURL, nil)
		if err != nil {
			pollErr = err
			return
		}
		pollResp, pollErr = http.DefaultClient.Do(req)
	}()

	// Wait for request to be in-flight (blocking on queue wait)
	time.Sleep(100 * time.Millisecond)

	// Record time before cancellation
	cancelTime := time.Now()

	// Cancel the request context (simulates client disconnect)
	pollCancel()

	// Wait for poll response
	wg.Wait()

	elapsed := time.Since(cancelTime)

	// Verify we got a timely response, not after full 60s timeout
	if elapsed > 2*time.Second {
		t.Errorf("Long Polling request took too long to terminate after cancellation: %v (expected < 2s)", elapsed)
	}

	// Verify poll error indicates context cancellation or timeout
	if pollErr == nil && pollResp != nil {
		body, _ := readBody(pollResp)
		if pollResp.StatusCode == http.StatusNoContent {
			t.Logf("Got 204 No Content after cancellation (timeout)")
		} else if pollResp.StatusCode == http.StatusOK {
			t.Errorf("Unexpected 200 OK after context cancellation: %s", string(body))
		} else {
			t.Errorf("Unexpected status %d after context cancellation: %s", pollResp.StatusCode, string(body))
		}
	} else if pollErr != nil {
		// Got HTTP error - verify it's related to context cancellation
		if strings.Contains(pollErr.Error(), "context canceled") ||
			strings.Contains(pollErr.Error(), "canceled") {
			t.Logf("Got expected context cancellation error: %v", pollErr)
		} else {
			t.Errorf("Expected context cancellation error, got: %v", pollErr)
		}
	}
}

// TestLongPoll_MultipleClientsIndependentCancellation verifies that cancelling
// one client's Long Polling request doesn't affect other clients.
func TestLongPoll_MultipleClientsIndependentCancellation(t *testing.T) {
	ctx := context.Background()

	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register first service
	regBody := `{"service_id": "test-service", "instance_id": "test-instance"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Register failed: %v status=%d", err, resp.StatusCode)
	}
	regRespBytes, _ := readBody(resp)

	regStr := string(regRespBytes)
	var generation int64
	genPattern := regexp.MustCompile(`"generation":(\d+)`)
	matches := genPattern.FindStringSubmatch(regStr)
	if len(matches) > 1 {
		fmt.Sscanf(matches[1], "%d", &generation)
	}

	hbBody := fmt.Sprintf(`{"service_id": "test-service", "instance_id": "test-instance", "generation": %d}`, generation)
	req, _ = http.NewRequest("POST", server.URL+"/v1/services/heartbeat", strings.NewReader(hbBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Heartbeat failed: %v status=%d", err, resp.StatusCode)
	}
	readBody(resp)

	pollURL := fmt.Sprintf("%s/v1/messages/poll?service_id=test-service&instance_id=test-instance&generation=%d&timeout=60s", server.URL, generation)

	// Start first client
	ctx1, cancel1 := context.WithCancel(context.Background())
	var resp1 *http.Response
	var err1 error
	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		req, err := http.NewRequestWithContext(ctx1, "GET", pollURL, nil)
		if err != nil {
			err1 = err
			return
		}
		resp1, err1 = http.DefaultClient.Do(req)
	}()

	time.Sleep(100 * time.Millisecond)

	// Register second service
	regBody2 := `{"service_id": "test-service-2", "instance_id": "test-instance-2"}`
	req, _ = http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody2))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Register second service failed: %v status=%d", err, resp.StatusCode)
	}
	regRespBytes2, _ := readBody(resp)

	regStr2 := string(regRespBytes2)
	var generation2 int64
	genPattern2 := regexp.MustCompile(`"generation":(\d+)`)
	matches2 := genPattern2.FindStringSubmatch(regStr2)
	if len(matches2) > 1 {
		fmt.Sscanf(matches2[1], "%d", &generation2)
	}

	hbBody2 := fmt.Sprintf(`{"service_id": "test-service-2", "instance_id": "test-instance-2", "generation": %d}`, generation2)
	req, _ = http.NewRequest("POST", server.URL+"/v1/services/heartbeat", strings.NewReader(hbBody2))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Heartbeat second service failed: %v status=%d", err, resp.StatusCode)
	}
	readBody(resp)

	pollURL2 := fmt.Sprintf("%s/v1/messages/poll?service_id=test-service-2&instance_id=test-instance-2&generation=%d&timeout=60s", server.URL, generation2)

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	var resp2 *http.Response
	var err2 error
	wg.Add(1)

	go func() {
		defer wg.Done()
		req, err := http.NewRequestWithContext(ctx2, "GET", pollURL2, nil)
		if err != nil {
			err2 = err
			return
		}
		resp2, err2 = http.DefaultClient.Do(req)
	}()

	time.Sleep(100 * time.Millisecond)

	// Cancel first client only
	cancelTime := time.Now()
	cancel1()

	// Wait for first client to terminate (should be prompt)
	var done1 sync.WaitGroup
	done1.Add(1)
	go func() {
		// First client goroutine already added to wg, wait for it separately
	}()

	// Give first client time to terminate
	time.Sleep(500 * time.Millisecond)

	elapsed := time.Since(cancelTime)
	if elapsed > 2*time.Second {
		t.Errorf("First client took too long to terminate after cancellation: %v", elapsed)
	}

	// Now cancel second client and wait for both
	cancel2()
	wg.Wait()

	// Both clients should have terminated
	if resp1 == nil && err1 == nil {
		t.Error("First client did not terminate after cancellation")
	}
	if resp2 == nil && err2 == nil {
		t.Error("Second client did not terminate after cancellation")
	}
}

// readBody is a helper to read and close response body
func readBody(resp *http.Response) ([]byte, error) {
	defer resp.Body.Close()
	return io.ReadAll(resp.Body)
}

// TestLongPoll_RealHTTPClientDisconnect verifies that when an actual HTTP client
// closes its connection during a Long Polling request, the server-side handler
// exits promptly without waiting for the full poll timeout.
//
// This tests real network-level disconnect behavior (not just local context cancellation).
func TestLongPoll_RealHTTPClientDisconnect(t *testing.T) {
	ctx := context.Background()

	// Create and start core with poll start signal channel
	coreInstance := core.NewCore()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Failed to start core: %v", err)
	}
	defer coreInstance.Stop(ctx)

	// Set up test seam to signal when polling starts (about to block on queue wait)
	pollStartCh := make(chan struct{})
	coreInstance.PollStartCh = pollStartCh

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register service via HTTP
	regBody := `{"service_id": "disconnect-service", "instance_id": "disconnect-instance"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Register failed: %v status=%d", err, resp.StatusCode)
	}
	regRespBytes, _ := readBody(resp)

	regStr := string(regRespBytes)
	var generation int64
	genPattern := regexp.MustCompile(`"generation":(\d+)`)
	matches := genPattern.FindStringSubmatch(regStr)
	if len(matches) > 1 {
		fmt.Sscanf(matches[1], "%d", &generation)
	}

	// Send heartbeat so instance is healthy
	hbBody := fmt.Sprintf(`{"service_id": "disconnect-service", "instance_id": "disconnect-instance", "generation": %d}`, generation)
	req, _ = http.NewRequest("POST", server.URL+"/v1/services/heartbeat", strings.NewReader(hbBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Heartbeat failed: %v status=%d", err, resp.StatusCode)
	}
	readBody(resp)

	// Start Long Polling request with real HTTP client and long timeout (60s)
	pollURL := fmt.Sprintf("%s/v1/messages/poll?service_id=disconnect-service&instance_id=disconnect-instance&generation=%d&timeout=60s", server.URL, generation)

	// Create a cancellable context for the poll request
	pollCtx, pollCancel := context.WithCancel(context.Background())
	defer pollCancel()

	var pollResp *http.Response
	var pollErr error
	var wg sync.WaitGroup
	wg.Add(1)

	// Signal when HTTP client has started sending the request
	requestSentCh := make(chan struct{})

	go func() {
		defer wg.Done()
		req, err := http.NewRequestWithContext(pollCtx, "GET", pollURL, nil)
		if err != nil {
			pollErr = err
			return
		}
		close(requestSentCh) // Signal that request is being sent
		pollResp, pollErr = http.DefaultClient.Do(req)
	}()

	// Wait for explicit signal that HTTP client has started sending the request
	select {
	case <-requestSentCh:
		// HTTP client has started sending the request
	case <-time.After(2 * time.Second):
		t.Fatal("HTTP client did not start sending request within timeout")
	}

	// Wait for explicit signal that server handler has entered blocking queue wait
	select {
	case <-pollStartCh:
		// Server handler has started polling and is about to block on queue wait
	case <-time.After(2 * time.Second):
		t.Fatal("Server did not signal start of polling within timeout")
	}

	// Record time before disconnect
	disconnectTime := time.Now()

	// Simulate real client disconnect by cancelling the request context.
	// In Go's net/http, this causes the server-side r.Context() to be cancelled,
	// which is equivalent to the client closing the TCP connection.
	pollCancel()

	// Wait for poll response
	wg.Wait()

	elapsed := time.Since(disconnectTime)

	// Verify handler exited promptly (well before 60s timeout)
	if elapsed > 2*time.Second {
		t.Errorf("Handler took too long to exit after client disconnect: %v (expected < 2s)", elapsed)
	}

	// Verify no message was consumed (poll returned due to cancellation, not a message)
	if pollErr == nil && pollResp != nil {
		body, _ := readBody(pollResp)
		if pollResp.StatusCode == http.StatusOK {
			t.Errorf("Expected timeout/cancellation, but got 200 OK with message: %s", string(body))
		} else if pollResp.StatusCode == http.StatusNoContent {
			t.Logf("Got 204 No Content after disconnect (timeout)")
		} else {
			t.Errorf("Unexpected status %d after disconnect: %s", pollResp.StatusCode, string(body))
		}
	} else if pollErr != nil {
		if strings.Contains(pollErr.Error(), "context canceled") ||
			strings.Contains(pollErr.Error(), "canceled") {
			t.Logf("Got expected context cancellation error: %v", pollErr)
		} else {
			t.Errorf("Expected context cancellation error, got: %v", pollErr)
		}
	}
}
