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

func newPubSubTestServer(t *testing.T, coreInstance core.Core) *httptest.Server {
	config := DefaultServerConfig()
	server := NewServer(coreInstance, config, testLogger())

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

	return httptest.NewServer(mux)
}

func TestHTTP_Subscribe(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register service first
	regBody := `{"service_id": "svc-a", "instance_id": "inst-1"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Register failed: %v status=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	// Subscribe to topic
	subBody := `{"service_id": "svc-a", "instance_id": "inst-1", "topic": "orders.created"}`
	req, _ = http.NewRequest("POST", server.URL+"/v1/topics/subscribe", strings.NewReader(subBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Subscribe request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		t.Errorf("Expected status 200, got %d: %s", resp.StatusCode, body)
	}

	respBody, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(respBody), `"status":"subscribed"`) {
		t.Errorf("Expected status=subscribed, got: %s", string(respBody))
	}
}

func TestHTTP_Subscribe_UnknownInstance(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	subBody := `{"service_id": "unknown-svc", "instance_id": "inst-1", "topic": "orders.created"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/topics/subscribe", strings.NewReader(subBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Subscribe request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 400 {
		body, _ := io.ReadAll(resp.Body)
		t.Errorf("Expected status 400 for unknown instance, got %d: %s", resp.StatusCode, body)
	}
}

func TestHTTP_Unsubscribe(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register and subscribe first
	regBody := `{"service_id": "svc-a", "instance_id": "inst-1"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Register failed: %v status=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	subBody := `{"service_id": "svc-a", "instance_id": "inst-1", "topic": "orders.created"}`
	req, _ = http.NewRequest("POST", server.URL+"/v1/topics/subscribe", strings.NewReader(subBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Subscribe failed: %v status=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	// Unsubscribe
	req, _ = http.NewRequest("POST", server.URL+"/v1/topics/unsubscribe", strings.NewReader(subBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Unsubscribe request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		t.Errorf("Expected status 200, got %d: %s", resp.StatusCode, body)
	}

	respBody, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(respBody), `"status":"unsubscribed"`) {
		t.Errorf("Expected status=unsubscribed, got: %s", string(respBody))
	}
}

func TestHTTP_ListTopics(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register and subscribe
	regBody := `{"service_id": "svc-a", "instance_id": "inst-1"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Register failed: %v status=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	subBody := `{"service_id": "svc-a", "instance_id": "inst-1", "topic": "orders.created"}`
	req, _ = http.NewRequest("POST", server.URL+"/v1/topics/subscribe", strings.NewReader(subBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Subscribe failed: %v status=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	// List topics
	req, _ = http.NewRequest("GET", server.URL+"/v1/topics", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("List topics request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		t.Errorf("Expected status 200, got %d: %s", resp.StatusCode, body)
	}

	respBody, _ := io.ReadAll(resp.Body)
	bodyStr := string(respBody)
	if !strings.Contains(bodyStr, `"topics":[`) {
		t.Errorf("Expected topics array in response: %s", bodyStr)
	}
}

func TestHTTP_ListSubscriptions(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register and subscribe
	regBody := `{"service_id": "svc-a", "instance_id": "inst-1"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Register failed: %v status=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	subBody := `{"service_id": "svc-a", "instance_id": "inst-1", "topic": "orders.created"}`
	req, _ = http.NewRequest("POST", server.URL+"/v1/topics/subscribe", strings.NewReader(subBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Subscribe failed: %v status=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	// List subscriptions
	req, _ = http.NewRequest("GET", server.URL+"/v1/topics/subscriptions", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("List subscriptions request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		t.Errorf("Expected status 200, got %d: %s", resp.StatusCode, body)
	}

	respBody, _ := io.ReadAll(resp.Body)
	bodyStr := string(respBody)
	if !strings.Contains(bodyStr, `"subscriptions":[`) {
		t.Errorf("Expected subscriptions array in response: %s", bodyStr)
	}
}

func TestHTTP_PublishEvent(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register publisher and subscriber
	regPub := `{"service_id": "publisher", "instance_id": "pub-1"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regPub))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Register publisher failed: %v status=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	regSub := `{"service_id": "subscriber", "instance_id": "sub-1"}`
	req, _ = http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regSub))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Register subscriber failed: %v status=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	// Subscribe
	subBody := `{"service_id": "subscriber", "instance_id": "sub-1", "topic": "orders.created"}`
	req, _ = http.NewRequest("POST", server.URL+"/v1/topics/subscribe", strings.NewReader(subBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Subscribe failed: %v status=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	// Publish event
	pubBody := `{
		"message_id": "evt-http-001",
		"trace_id": "trace-http-001",
		"source": "publisher",
		"type": "event",
		"topic": "orders.created",
		"timestamp": 1700000000,
		"payload": {"order_id": 123}
	}`
	req, _ = http.NewRequest("POST", server.URL+"/v1/messages/publish", strings.NewReader(pubBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Publish request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		t.Errorf("Expected status 200, got %d: %s", resp.StatusCode, body)
	}

	respBody, _ := io.ReadAll(resp.Body)
	bodyStr := string(respBody)
	if !strings.Contains(bodyStr, `"status":"published"`) {
		t.Errorf("Expected status=published, got: %s", bodyStr)
	}
	if !strings.Contains(bodyStr, `"delivered":1`) {
		t.Errorf("Expected delivered=1, got: %s", bodyStr)
	}
	if !strings.Contains(bodyStr, `"subscribers":1`) {
		t.Errorf("Expected subscribers=1, got: %s", bodyStr)
	}
}

func TestHTTP_PublishEvent_NoSubscribers(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register publisher only
	regPub := `{"service_id": "publisher", "instance_id": "pub-1"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regPub))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Register publisher failed: %v status=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	// Publish to topic with no subscribers
	pubBody := `{
		"message_id": "evt-http-002",
		"trace_id": "trace-http-002",
		"source": "publisher",
		"type": "event",
		"topic": "empty.topic",
		"timestamp": 1700000000,
		"payload": {}
	}`
	req, _ = http.NewRequest("POST", server.URL+"/v1/messages/publish", strings.NewReader(pubBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Publish request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		t.Errorf("Expected status 200, got %d: %s", resp.StatusCode, body)
	}

	respBody, _ := io.ReadAll(resp.Body)
	bodyStr := string(respBody)
	if !strings.Contains(bodyStr, `"subscribers":0`) {
		t.Errorf("Expected subscribers=0, got: %s", bodyStr)
	}
}

func TestHTTP_PublishEvent_InvalidEnvelope(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Publish with missing topic (invalid for event type)
	pubBody := `{
		"message_id": "evt-http-003",
		"trace_id": "trace-http-003",
		"source": "publisher",
		"type": "event",
		"timestamp": 1700000000,
		"payload": {}
	}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/messages/publish", strings.NewReader(pubBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Publish request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 400 {
		body, _ := io.ReadAll(resp.Body)
		t.Errorf("Expected status 400 for invalid envelope, got %d: %s", resp.StatusCode, body)
	}
}

func TestHTTP_PublishThenPoll(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	server := newPubSubTestServer(t, coreInstance)
	defer server.Close()

	// Register publisher and subscriber
	regPub := `{"service_id": "publisher", "instance_id": "pub-1"}`
	req, _ := http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regPub))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Register publisher failed: %v status=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	regSub := `{"service_id": "subscriber", "instance_id": "sub-1"}`
	req, _ = http.NewRequest("POST", server.URL+"/v1/services/register", strings.NewReader(regSub))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Register subscriber failed: %v status=%d", err, resp.StatusCode)
	}
	regRespBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	// Parse generation from registration response using regex
	regStr := string(regRespBytes)
	var generation int64
	genPattern := regexp.MustCompile(`"generation":(\d+)`)
	matches := genPattern.FindStringSubmatch(regStr)
	if len(matches) > 1 {
		fmt.Sscanf(matches[1], "%d", &generation)
	}

	// Send heartbeat so instance is healthy (with generation)
	hbBody := fmt.Sprintf(`{"service_id": "subscriber", "instance_id": "sub-1", "generation": %d}`, generation)
	req, _ = http.NewRequest("POST", server.URL+"/v1/services/heartbeat", strings.NewReader(hbBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Heartbeat failed: %v status=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	// Subscribe
	subBody := `{"service_id": "subscriber", "instance_id": "sub-1", "topic": "orders.created"}`
	req, _ = http.NewRequest("POST", server.URL+"/v1/topics/subscribe", strings.NewReader(subBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Subscribe failed: %v status=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	// Publish event
	pubBody := `{
		"message_id": "evt-http-004",
		"trace_id": "trace-http-004",
		"source": "publisher",
		"type": "event",
		"topic": "orders.created",
		"timestamp": 1700000000,
		"payload": {"order_id": 999}
	}`
	req, _ = http.NewRequest("POST", server.URL+"/v1/messages/publish", strings.NewReader(pubBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("Publish failed: %v status=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	// Poll for the event
	req, _ = http.NewRequest("GET", server.URL+"/v1/messages/poll?service_id=subscriber&instance_id=sub-1&timeout=2s", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Poll request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		t.Errorf("Expected status 200 for poll, got %d: %s", resp.StatusCode, body)
	}

	respBody, _ := io.ReadAll(resp.Body)
	bodyStr := string(respBody)
	if !strings.Contains(bodyStr, `"message_id":"evt-http-004"`) {
		t.Errorf("Expected message_id=evt-http-004, got: %s", bodyStr)
	}
	if !strings.Contains(bodyStr, `"type":"event"`) {
		t.Errorf("Expected type=event, got: %s", bodyStr)
	}
	if !strings.Contains(bodyStr, `"topic":"orders.created"`) {
		t.Errorf("Expected topic=orders.created, got: %s", bodyStr)
	}
}
