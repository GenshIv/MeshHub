package http

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"meshhub/internal/core"
)

// These tests cover the envelope's optional http_method transit field: the
// hub validates it (whitelist, normalized to upper case) and transits it
// unchanged to the destination. The hub never executes the HTTP request
// itself — interpretation is the destination's job.

// hmSetup starts a core and a plain (no-auth) test server, registers the
// destination svc-b as healthy, and returns the server URL.
func hmSetup(t *testing.T) (core.Core, *httptest.Server) {
	t.Helper()
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("core start failed: %v", err)
	}

	ts := newPubSubTestServer(t, coreInstance)

	// Register the destination and heartbeat it so routing can reach it.
	regBody := `{"service_id":"svc-b","instance_id":"inst-b","name":"svc-b","methods":["test"]}`
	if status, body := jtPostJSON(t, ts.URL, "/v1/services/register", regBody, ""); status != http.StatusOK {
		t.Fatalf("svc-b registration failed: status %d, body %s", status, body)
	}
	hbBody := `{"service_id":"svc-b","instance_id":"inst-b","generation":1}`
	if status, body := jtPostJSON(t, ts.URL, "/v1/services/heartbeat", hbBody, ""); status != http.StatusOK {
		t.Fatalf("svc-b heartbeat failed: status %d, body %s", status, body)
	}

	return coreInstance, ts
}

// hmTeardown stops the core and closes the test server.
func hmTeardown(t *testing.T, coreInstance core.Core, ts *httptest.Server) {
	t.Helper()
	ts.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	coreInstance.Stop(ctx)
}

// hmPostRequest sends a request envelope from a goroutine (the handler blocks
// until the destination responds) and fails the test on early 4xx/5xx. It
// mirrors the JWT transit test's blocking-call pattern.
func hmPostRequest(t *testing.T, url, reqBody string) chan string {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url+"/v1/messages/request", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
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
	return postErrCh
}

// hmPoll fetches the next envelope queued for svc-b.
func hmPoll(t *testing.T, url string) string {
	t.Helper()
	pollURL := url + "/v1/messages/poll?service_id=svc-b&instance_id=inst-b&timeout=3s"
	pollReq, _ := http.NewRequest(http.MethodGet, pollURL, nil)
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
	return buf.String()
}

// hmRespond delivers a response for the given request so the blocked request
// handler is released before the test server shuts down.
func hmRespond(t *testing.T, url, parentID string) {
	t.Helper()
	respBody := fmt.Sprintf(`{"message_id":"msg-resp-%s","parent_id":"%s","trace_id":"trace-hm","source":"svc-b","destination":"svc-a","type":"response","method":"test","timestamp":1700000001,"payload":{}}`, parentID, parentID)
	status, body := jtPostJSON(t, url, "/v1/messages/response", respBody, "")
	if status != http.StatusOK {
		t.Fatalf("svc-b response failed: status %d, body %s", status, body)
	}
}

// TestHTTPMethodTransit_RequestCarriesMethodToDestination verifies the happy
// path: a request declaring http_method "post" (lower case) is delivered to
// the destination normalized to upper case.
func TestHTTPMethodTransit_RequestCarriesMethodToDestination(t *testing.T) {
	coreInstance, ts := hmSetup(t)
	defer hmTeardown(t, coreInstance, ts)

	reqBody := `{"message_id":"msg-hm-001","trace_id":"trace-hm","source":"svc-a","destination":"svc-b","type":"request","method":"test","http_method":"post","timestamp":1700000000,"payload":{}}`
	hmPostRequest(t, ts.URL, reqBody)

	bodyStr := hmPoll(t, ts.URL)
	if !strings.Contains(bodyStr, "msg-hm-001") {
		t.Fatalf("svc-b did not receive the request envelope; body: %s", bodyStr)
	}
	if !strings.Contains(bodyStr, `"http_method":"POST"`) {
		t.Errorf("polled envelope does not carry the normalized http_method; body: %s", bodyStr)
	}
	if strings.Contains(bodyStr, `"http_method":"post"`) {
		t.Error("polled envelope contains the un-normalized http_method value")
	}

	hmRespond(t, ts.URL, "msg-hm-001")
}

// TestHTTPMethodTransit_InvalidMethodRejected verifies that a non-standard
// verb is rejected with the canonical validation error before enqueue.
func TestHTTPMethodTransit_InvalidMethodRejected(t *testing.T) {
	coreInstance, ts := hmSetup(t)
	defer hmTeardown(t, coreInstance, ts)

	reqBody := `{"message_id":"msg-hm-002","trace_id":"trace-hm","source":"svc-a","destination":"svc-b","type":"request","method":"test","http_method":"FETCH","timestamp":1700000000,"payload":{}}`
	status, body := jtPostJSON(t, ts.URL, "/v1/messages/request", reqBody, "")
	if status != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid http_method, got %d, body %s", status, body)
	}
	if !strings.Contains(body, `"error":"validation_error"`) || !strings.Contains(body, `"field":"http_method"`) {
		t.Errorf("unexpected error contract for invalid http_method: %s", body)
	}
}

// TestHTTPMethodTransit_EmptyFieldUnchanged verifies backward compatibility:
// without http_method the standard path is untouched and the field is
// omitted from the delivered envelope.
func TestHTTPMethodTransit_EmptyFieldUnchanged(t *testing.T) {
	coreInstance, ts := hmSetup(t)
	defer hmTeardown(t, coreInstance, ts)

	reqBody := `{"message_id":"msg-hm-003","trace_id":"trace-hm","source":"svc-a","destination":"svc-b","type":"request","method":"test","timestamp":1700000000,"payload":{}}`
	hmPostRequest(t, ts.URL, reqBody)

	bodyStr := hmPoll(t, ts.URL)
	if !strings.Contains(bodyStr, "msg-hm-003") {
		t.Fatalf("svc-b did not receive the request envelope; body: %s", bodyStr)
	}
	if strings.Contains(bodyStr, "http_method") {
		t.Errorf("empty http_method must be omitted from the delivered envelope; body: %s", bodyStr)
	}

	hmRespond(t, ts.URL, "msg-hm-003")
}
