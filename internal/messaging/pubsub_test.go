package messaging

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
)

func TestPublishEvent_SingleSubscriber(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register publisher and subscriber
	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	// Subscribe to topic
	err := msg.Subscribe("subscriber", "sub-1", "orders.created")
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}

	// Publish event
	event := &MessageEnvelope{
		MessageID: "evt-001", TraceID: "trace-001", Source: "publisher",
		Type: "event", Topic: "orders.created", Timestamp: time.Now().Unix(),
		Payload: []byte(`{"order_id": 123}`),
	}

	result, err := msg.PublishEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("PublishEvent failed: %v", err)
	}

	if result.Delivered != 1 {
		t.Errorf("Expected 1 delivered, got %d", result.Delivered)
	}
	if result.Failed != 0 {
		t.Errorf("Expected 0 failed, got %d", result.Failed)
	}

	// Subscriber should receive the event
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	pollMsg, err := msg.PollDirect(ctx, "subscriber", "sub-1", 500*time.Millisecond)
	if err != nil {
		t.Fatalf("PollDirect failed: %v", err)
	}
	if pollMsg == nil || pollMsg.MessageID != "evt-001" {
		t.Errorf("Expected evt-001, got: %v", pollMsg)
	}
}

func TestPublishEvent_MultipleSubscribers(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register publisher and multiple subscribers
	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	for i := 1; i <= 3; i++ {
		reg.Register(registry.ServiceInfo{
			ServiceID:  fmt.Sprintf("subscriber-%d", i),
			InstanceID: fmt.Sprintf("sub-%d-1", i),
			Address:    fmt.Sprintf("localhost:%d", 8080+i),
			Methods:    []string{},
		})
	}

	// All subscribers subscribe to topic
	for i := 1; i <= 3; i++ {
		err := msg.Subscribe(fmt.Sprintf("subscriber-%d", i), fmt.Sprintf("sub-%d-1", i), "orders.created")
		if err != nil {
			t.Fatalf("Subscribe failed for subscriber-%d: %v", i, err)
		}
	}

	// Publish event
	event := &MessageEnvelope{
		MessageID: "evt-multi", TraceID: "trace-multi", Source: "publisher",
		Type: "event", Topic: "orders.created", Timestamp: time.Now().Unix(),
		Payload: []byte(`{"order_id": 456}`),
	}

	result, err := msg.PublishEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("PublishEvent failed: %v", err)
	}

	if result.Delivered != 3 {
		t.Errorf("Expected 3 delivered, got %d", result.Delivered)
	}
	if result.Failed != 0 {
		t.Errorf("Expected 0 failed, got %d", result.Failed)
	}

	// Each subscriber should receive the event
	for i := 1; i <= 3; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancel()
		pollMsg, err := msg.PollDirect(ctx, fmt.Sprintf("subscriber-%d", i), fmt.Sprintf("sub-%d-1", i), 500*time.Millisecond)
		if err != nil {
			t.Errorf("PollDirect failed for subscriber-%d: %v", i, err)
		}
		if pollMsg == nil || pollMsg.MessageID != "evt-multi" {
			t.Errorf("Subscriber-%d expected evt-multi, got: %v", i, pollMsg)
		}
	}
}

func TestPublishEvent_NoSubscribers(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})

	event := &MessageEnvelope{
		MessageID: "evt-no-sub", TraceID: "trace-no-sub", Source: "publisher",
		Type: "event", Topic: "empty.topic", Timestamp: time.Now().Unix(),
	}

	result, err := msg.PublishEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("PublishEvent failed: %v", err)
	}

	if result.Delivered != 0 || result.Failed != 0 {
		t.Errorf("Expected 0 delivered and 0 failed, got delivered=%d failed=%d", result.Delivered, result.Failed)
	}
}

func TestPublishEvent_DifferentTopics(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber-a", InstanceID: "sub-a-1", Address: "localhost:8082", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber-b", InstanceID: "sub-b-1", Address: "localhost:8083", Methods: []string{},
	})

	// subscriber-a subscribes to topic1
	msg.Subscribe("subscriber-a", "sub-a-1", "topic1")
	// subscriber-b subscribes to topic2
	msg.Subscribe("subscriber-b", "sub-b-1", "topic2")

	// Publish to topic1 - only subscriber-a should receive
	event1 := &MessageEnvelope{
		MessageID: "evt-topic1", TraceID: "trace-topic1", Source: "publisher",
		Type: "event", Topic: "topic1", Timestamp: time.Now().Unix(),
	}
	result1, err := msg.PublishEvent(context.Background(), event1)
	if err != nil {
		t.Fatalf("PublishEvent to topic1 failed: %v", err)
	}
	if result1.Delivered != 1 {
		t.Errorf("Expected 1 delivered to topic1, got %d", result1.Delivered)
	}

	// Publish to topic2 - only subscriber-b should receive
	event2 := &MessageEnvelope{
		MessageID: "evt-topic2", TraceID: "trace-topic2", Source: "publisher",
		Type: "event", Topic: "topic2", Timestamp: time.Now().Unix(),
	}
	result2, err := msg.PublishEvent(context.Background(), event2)
	if err != nil {
		t.Fatalf("PublishEvent to topic2 failed: %v", err)
	}
	if result2.Delivered != 1 {
		t.Errorf("Expected 1 delivered to topic2, got %d", result2.Delivered)
	}

	// Verify subscriber-a received only topic1 event
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	msgA, err := msg.PollDirect(ctx, "subscriber-a", "sub-a-1", 500*time.Millisecond)
	if err != nil || msgA == nil || msgA.MessageID != "evt-topic1" {
		t.Errorf("Subscriber-a expected evt-topic1, got: %v", msgA)
	}

	// Verify subscriber-b received only topic2 event
	msgB, err := msg.PollDirect(ctx, "subscriber-b", "sub-b-1", 500*time.Millisecond)
	if err != nil || msgB == nil || msgB.MessageID != "evt-topic2" {
		t.Errorf("Subscriber-b expected evt-topic2, got: %v", msgB)
	}
}

func TestPublishEvent_QueueFullPartialFailure(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber-a", InstanceID: "sub-a-1", Address: "localhost:8082", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber-b", InstanceID: "sub-b-1", Address: "localhost:8083", Methods: []string{},
	})

	msg.Subscribe("subscriber-a", "sub-a-1", "orders.created")
	msg.Subscribe("subscriber-b", "sub-b-1", "orders.created")

	// Fill subscriber-a's queue to capacity (100)
	for i := 0; i < 100; i++ {
		err := msg.EnqueueDirect("subscriber-a", "sub-a-1", 1, &MessageEnvelope{
			MessageID: fmt.Sprintf("fill-%d", i), Type: "request", Method: "test",
		})
		if err != nil {
			t.Fatalf("Failed to fill queue: %v", err)
		}
	}

	// Publish event - subscriber-a should fail (queue full), subscriber-b should succeed
	event := &MessageEnvelope{
		MessageID: "evt-partial", TraceID: "trace-partial", Source: "publisher",
		Type: "event", Topic: "orders.created", Timestamp: time.Now().Unix(),
	}

	result, err := msg.PublishEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("PublishEvent failed: %v", err)
	}

	if result.Delivered != 1 || result.Failed != 1 {
		t.Errorf("Expected 1 delivered and 1 failed, got delivered=%d failed=%d", result.Delivered, result.Failed)
	}
}

func TestPublishEvent_DuplicateSubscriptionNoDuplicateDelivery(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	// Subscribe twice (should be idempotent)
	msg.Subscribe("subscriber", "sub-1", "orders.created")
	msg.Subscribe("subscriber", "sub-1", "orders.created")

	event := &MessageEnvelope{
		MessageID: "evt-dup-sub", TraceID: "trace-dup-sub", Source: "publisher",
		Type: "event", Topic: "orders.created", Timestamp: time.Now().Unix(),
	}

	result, err := msg.PublishEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("PublishEvent failed: %v", err)
	}

	// Should be delivered only once despite duplicate subscription
	if result.Delivered != 1 {
		t.Errorf("Expected 1 delivered (no duplicates), got %d", result.Delivered)
	}
}

func TestPublishEvent_PayloadIntegrity(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	msg.Subscribe("subscriber", "sub-1", "orders.created")

	payload := []byte(`{"order_id": 789, "items": [{"sku": "ABC", "qty": 2}]}`)
	event := &MessageEnvelope{
		MessageID: "evt-payload", TraceID: "trace-payload", Source: "publisher",
		Type: "event", Topic: "orders.created", Timestamp: time.Now().Unix(),
		Payload: payload,
	}

	_, err := msg.PublishEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("PublishEvent failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	pollMsg, err := msg.PollDirect(ctx, "subscriber", "sub-1", 500*time.Millisecond)
	if err != nil {
		t.Fatalf("PollDirect failed: %v", err)
	}

	if string(pollMsg.Payload) != string(payload) {
		t.Errorf("Payload mismatch. Expected: %s, Got: %s", payload, pollMsg.Payload)
	}
}

func TestPublishEvent_Concurrent(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	msg.Subscribe("subscriber", "sub-1", "orders.created")

	var wg sync.WaitGroup
	const numEvents = 100

	// Publish multiple events concurrently
	for i := 0; i < numEvents; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			event := &MessageEnvelope{
				MessageID: fmt.Sprintf("evt-concurrent-%d", id),
				TraceID:   fmt.Sprintf("trace-concurrent-%d", id),
				Source:    "publisher", Type: "event", Topic: "orders.created",
				Timestamp: time.Now().Unix(),
			}
			result, err := msg.PublishEvent(context.Background(), event)
			if err != nil {
				t.Errorf("PublishEvent failed for evt %d: %v", id, err)
			}
			if result.Delivered != 1 {
				t.Errorf("Expected 1 delivered for evt %d, got %d", id, result.Delivered)
			}
		}(i)
	}

	wg.Wait()

	// All events should be in the queue
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	received := make(map[string]bool)
	for i := 0; i < numEvents; i++ {
		pollMsg, err := msg.PollDirect(ctx, "subscriber", "sub-1", 100*time.Millisecond)
		if err != nil || pollMsg == nil {
			break
		}
		received[pollMsg.MessageID] = true
	}

	if len(received) != numEvents {
		t.Errorf("Expected %d events received, got %d", numEvents, len(received))
	}
}

func TestPublishEvent_RacingWithUnsubscribe(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	msg.Subscribe("subscriber", "sub-1", "orders.created")

	var wg sync.WaitGroup

	// Publisher publishes in a loop
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			event := &MessageEnvelope{
				MessageID: fmt.Sprintf("evt-race-%d", i), TraceID: fmt.Sprintf("trace-race-%d", i),
				Source: "publisher", Type: "event", Topic: "orders.created",
				Timestamp: time.Now().Unix(),
			}
			msg.PublishEvent(context.Background(), event)
		}
	}()

	// Subscriber unsubscribes in the middle
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(1 * time.Millisecond)
		msg.Unsubscribe("subscriber", "sub-1", "orders.created")
	}()

	wg.Wait()

	// Some events should have been delivered, some not (race condition is expected)
	// Just verify no crash or panic occurred
}

func TestPublishEvent_RacingWithDeregistration(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	msg.Subscribe("subscriber", "sub-1", "orders.created")

	var wg sync.WaitGroup

	// Publisher publishes in a loop
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			event := &MessageEnvelope{
				MessageID: fmt.Sprintf("evt-dereg-%d", i), TraceID: fmt.Sprintf("trace-dereg-%d", i),
				Source: "publisher", Type: "event", Topic: "orders.created",
				Timestamp: time.Now().Unix(),
			}
			msg.PublishEvent(context.Background(), event)
		}
	}()

	// Subscriber deregisters in the middle
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(1 * time.Millisecond)
		reg.Deregister("subscriber", "sub-1", 0)
		msg.HandleInstanceDeregistered("subscriber", "sub-1", 0)
	}()

	wg.Wait()

	// Some events should have been delivered, some failed (race condition is expected)
	// Just verify no crash or panic occurred
}

func TestPublishEvent_DeregisteredInstanceNoQueueRecreation(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	msg.Subscribe("subscriber", "sub-1", "orders.created")

	// Deregister subscriber
	reg.Deregister("subscriber", "sub-1", 0)
	msg.HandleInstanceDeregistered("subscriber", "sub-1", 0)

	// Publish event - should find no subscribers (subscription removed on deregistration)
	event := &MessageEnvelope{
		MessageID: "evt-dereg-norecreate", TraceID: "trace-dereg-norecreate", Source: "publisher",
		Type: "event", Topic: "orders.created", Timestamp: time.Now().Unix(),
	}

	result, err := msg.PublishEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("PublishEvent failed: %v", err)
	}

	// Subscriber's subscription was removed on deregistration
	if result.Subscribers != 0 {
		t.Errorf("Expected 0 subscribers (removed on deregistration), got %d", result.Subscribers)
	}
	if result.Delivered != 0 || result.Failed != 0 {
		t.Errorf("Expected 0 delivered, 0 failed; got delivered=%d failed=%d",
			result.Delivered, result.Failed)
	}
}

func TestPublishEvent_RaceDeregisterDuringFanOut(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	for i := 1; i <= 5; i++ {
		reg.Register(registry.ServiceInfo{
			ServiceID:  fmt.Sprintf("subscriber-%d", i),
			InstanceID: fmt.Sprintf("sub-%d-1", i),
			Address:    fmt.Sprintf("localhost:%d", 8080+i),
			Methods:    []string{},
		})
	}

	for i := 1; i <= 5; i++ {
		msg.Subscribe(fmt.Sprintf("subscriber-%d", i), fmt.Sprintf("sub-%d-1", i), "orders.created")
	}

	var wg sync.WaitGroup

	// Publisher publishes
	wg.Add(1)
	go func() {
		defer wg.Done()
		event := &MessageEnvelope{
			MessageID: "evt-fanout-race", TraceID: "trace-fanout-race", Source: "publisher",
			Type: "event", Topic: "orders.created", Timestamp: time.Now().Unix(),
		}
		msg.PublishEvent(context.Background(), event)
	}()

	// Deregister some subscribers during fan-out
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(1 * time.Millisecond)
		for i := 3; i <= 5; i++ {
			reg.Deregister(fmt.Sprintf("subscriber-%d", i), fmt.Sprintf("sub-%d-1", i), 0)
			msg.HandleInstanceDeregistered(fmt.Sprintf("subscriber-%d", i), fmt.Sprintf("sub-%d-1", i), 0)
		}
	}()

	wg.Wait()

	// Some subscribers should have received, some not (race condition)
	// Just verify no crash or panic occurred
}

func TestPublishEvent_QueueRemovedDuringFanOut(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	msg.Subscribe("subscriber", "sub-1", "orders.created")

	// First create the queue by enqueuing a message
	primeEvent := &MessageEnvelope{
		MessageID: "evt-prime", TraceID: "trace-prime", Source: "publisher",
		Type: "event", Topic: "orders.created", Timestamp: time.Now().Unix(),
	}
	msg.queues.EnqueueMessage("subscriber", "sub-1", 1, primeEvent)

	// Now remove the queue (simulate race where deregistration happens between
	// subscriber resolution and enqueue)
	msg.queues.RemoveQueue("subscriber", "sub-1", 1)

	// Publish event - should fail because queue was removed
	event := &MessageEnvelope{
		MessageID: "evt-queue-removed", TraceID: "trace-queue-removed", Source: "publisher",
		Type: "event", Topic: "orders.created", Timestamp: time.Now().Unix(),
	}

	result, err := msg.PublishEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("PublishEvent failed: %v", err)
	}

	// Subscriber is still in subscription list but queue is gone
	if result.Subscribers != 1 {
		t.Errorf("Expected 1 subscriber, got %d", result.Subscribers)
	}
	if result.Delivered != 0 || result.Failed != 1 {
		t.Errorf("Expected 0 delivered, 1 failed; got delivered=%d failed=%d",
			result.Delivered, result.Failed)
	}
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > 0 && containsAt(s, substr, 0))
}

func containsAt(s, substr string, start int) bool {
	for i := start; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func TestPublishEvent_QueueNotRecreatedAfterDeregistration(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	msg.Subscribe("subscriber", "sub-1", "orders.created")

	// Deregister subscriber
	reg.Deregister("subscriber", "sub-1", 0)
	msg.HandleInstanceDeregistered("subscriber", "sub-1", 0)

	// Publish event - should find no subscribers (subscription removed on deregistration)
	event := &MessageEnvelope{
		MessageID: "evt-no-recreate", TraceID: "trace-no-recreate", Source: "publisher",
		Type: "event", Topic: "orders.created", Timestamp: time.Now().Unix(),
	}

	result, err := msg.PublishEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("PublishEvent failed: %v", err)
	}

	// No subscribers because subscription was removed on deregistration
	if result.Subscribers != 0 {
		t.Errorf("Expected 0 subscribers (removed on deregistration), got %d", result.Subscribers)
	}
}
