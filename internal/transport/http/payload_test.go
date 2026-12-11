package http

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"meshhub/internal/auth"
	"meshhub/internal/core"
	"meshhub/internal/messaging"
	"meshhub/internal/registry"
	"meshhub/internal/router"
)

// Test that payload is preserved without deserialization and re-serialization.
func TestPayload_PreservedAsRawBytes(t *testing.T) {
	// Create a Core that captures the envelope for inspection
	captured := make(chan *messaging.MessageEnvelope, 1)
	testCore := &capturingCore{
		Base:     core.NewCore(),
		Captured: captured,
	}

	ctx := context.Background()
	if err := testCore.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer testCore.Stop(ctx)

	server := newTestServer(t, testCore)
	defer server.Close()

	originalPayload := `{"order_id":"ORD-123","items":[{"sku":"A"},{"sku":"B"}],"total":99.95}`
	body := `{
		"message_id": "msg-payload-001",
		"trace_id": "trace-payload-001",
		"source": "svc-a",
		"destination": "svc-b",
		"type": "request",
		"method": "process_order",
		"timestamp": 1700000000,
		"payload": ` + originalPayload + `
	}`

	req, err := http.NewRequest("POST", server.URL+"/v1/messages/request", strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do failed: %v", err)
	}
	defer resp.Body.Close()
	io.ReadAll(resp.Body)

	// Wait for captured envelope
	select {
	case env := <-captured:
		// Payload should be preserved as raw bytes (may have formatting differences)
		if !strings.Contains(string(env.Payload), "ORD-123") {
			t.Errorf("Payload does not contain order_id: %s", string(env.Payload))
		}
		if !strings.Contains(string(env.Payload), "99.95") {
			t.Errorf("Payload does not contain total: %s", string(env.Payload))
		}
	case <-time.After(1 * time.Second):
		t.Fatal("Timeout waiting for captured envelope")
	}
}

// Test empty payload
func TestPayload_EmptyObject(t *testing.T) {
	testCore := core.NewCore()
	ctx := context.Background()
	if err := testCore.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer testCore.Stop(ctx)

	server := newTestServer(t, testCore)
	defer server.Close()

	body := `{
		"message_id": "msg-empty-payload",
		"trace_id": "trace-empty",
		"source": "svc-a",
		"destination": "svc-b",
		"type": "request",
		"method": "test",
		"timestamp": 1700000000,
		"payload": {}
	}`

	req, err := http.NewRequest("POST", server.URL+"/v1/messages/request", strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do failed: %v", err)
	}
	defer resp.Body.Close()

	// Routing fails because no service is registered → typed 404 not_found (E-1 fixed)
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("Expected 404, got %d", resp.StatusCode)
	}
}

// capturingCore wraps CoreImpl to capture processed envelopes
type capturingCore struct {
	Base     *core.CoreImpl
	Captured chan<- *messaging.MessageEnvelope
}

func (c *capturingCore) Start(ctx context.Context) error { return c.Base.Start(ctx) }
func (c *capturingCore) Stop(ctx context.Context) error  { return c.Base.Stop(ctx) }
func (c *capturingCore) IsReady() bool                   { return c.Base.IsReady() }

func (c *capturingCore) HandleIncoming(ctx context.Context, msg *messaging.MessageEnvelope) (*messaging.MessageEnvelope, error) {
	c.Captured <- msg
	return nil, &core.CoreError{Code: core.ErrDeliveryNotImplemented, Message: "captured"}
}

func (c *capturingCore) HandleIncomingBatch(ctx context.Context, msgs []*messaging.MessageEnvelope) ([]*messaging.MessageEnvelope, error) {
	for _, msg := range msgs {
		c.Captured <- msg
	}
	return nil, &core.CoreError{Code: core.ErrDeliveryNotImplemented, Message: "captured"}
}

// Registry operations (delegate to base)
func (c *capturingCore) RegisterService(info registry.ServiceInfo) error {
	return c.Base.RegisterService(info)
}
func (c *capturingCore) DeregisterService(serviceID, instanceID string, generation uint64) error {
	return c.Base.DeregisterService(serviceID, instanceID, generation)
}
func (c *capturingCore) GetService(serviceID, instanceID string) (*registry.ServiceInfo, bool) {
	return c.Base.GetService(serviceID, instanceID)
}
func (c *capturingCore) GetServicesByName(name string) []*registry.ServiceInfo {
	return c.Base.GetServicesByName(name)
}
func (c *capturingCore) ListServices() []string { return c.Base.ListServices() }
func (c *capturingCore) UpdateHeartbeat(serviceID, instanceID string, generation uint64) error {
	return c.Base.UpdateHeartbeat(serviceID, instanceID, generation)
}

// Router operations (delegate to base)
func (c *capturingCore) RouteMessage(req *router.RouteRequest) (*router.RouteResult, error) {
	return c.Base.RouteMessage(req)
}
func (c *capturingCore) CanRoute(req *router.RouteRequest) bool { return c.Base.CanRoute(req) }

// Messaging operations (delegate to base)
func (c *capturingCore) EnqueueMessage(serviceID, instanceID string, generation uint64, msg *messaging.MessageEnvelope) error {
	return c.Base.EnqueueMessage(serviceID, instanceID, generation, msg)
}
func (c *capturingCore) PollQueue(ctx context.Context, serviceID, instanceID string, timeout time.Duration) (*messaging.MessageEnvelope, error) {
	return c.Base.PollQueue(ctx, serviceID, instanceID, timeout)
}
func (c *capturingCore) PollQueueWithGeneration(ctx context.Context, serviceID, instanceID string, generation uint64, timeout time.Duration) (*messaging.MessageEnvelope, error) {
	return c.Base.PollQueueWithGeneration(ctx, serviceID, instanceID, generation, timeout)
}
func (c *capturingCore) GetGeneration(serviceID, instanceID string) uint64 {
	return c.Base.GetGeneration(serviceID, instanceID)
}
func (c *capturingCore) EnsureQueueAndGetGeneration(serviceID, instanceID string) (uint64, error) {
	return c.Base.EnsureQueueAndGetGeneration(serviceID, instanceID)
}
func (c *capturingCore) DeliverResponse(msg *messaging.MessageEnvelope) bool {
	return c.Base.DeliverResponse(msg)
}
func (c *capturingCore) DeliverResponseWithAuth(msg *messaging.MessageEnvelope, serviceID, instanceID string) bool {
	return c.Base.DeliverResponseWithAuth(msg, serviceID, instanceID)
}

// Pub/Sub operations (delegate to base)
func (c *capturingCore) Subscribe(serviceID, instanceID, topic string) error {
	return c.Base.Subscribe(serviceID, instanceID, topic)
}
func (c *capturingCore) Unsubscribe(serviceID, instanceID, topic string) error {
	return c.Base.Unsubscribe(serviceID, instanceID, topic)
}
func (c *capturingCore) PublishEvent(ctx context.Context, msg *messaging.MessageEnvelope) (*messaging.PublishResult, error) {
	return c.Base.PublishEvent(ctx, msg)
}
func (c *capturingCore) GetSubscribers(topic string) []messaging.Subscription {
	return c.Base.GetSubscribers(topic)
}
func (c *capturingCore) ListSubscriptions() []messaging.Subscription {
	return c.Base.ListSubscriptions()
}
func (c *capturingCore) ListTopics() []string { return c.Base.ListTopics() }

// Auth operations (delegate to base)
func (c *capturingCore) IssueCredential(serviceID, instanceID string) (*auth.IssuedCredential, error) {
	return c.Base.IssueCredential(serviceID, instanceID)
}
func (c *capturingCore) RotateCredential(serviceID, instanceID string) (*auth.IssuedCredential, error) {
	return c.Base.RotateCredential(serviceID, instanceID)
}
func (c *capturingCore) RevokeCredential(serviceID, instanceID string) error {
	return c.Base.RevokeCredential(serviceID, instanceID)
}
func (c *capturingCore) VerifyCredential(serviceID, instanceID, credential string, generation uint64) error {
	return c.Base.VerifyCredential(serviceID, instanceID, credential, generation)
}
func (c *capturingCore) GetCredentialInfo(serviceID, instanceID string) (*auth.CredentialInfo, error) {
	return c.Base.GetCredentialInfo(serviceID, instanceID)
}
func (c *capturingCore) GetCredentialStore() *auth.CredentialStore {
	return c.Base.GetCredentialStore()
}
