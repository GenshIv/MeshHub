package messaging

import (
	"sync"
	"testing"
)

func TestSubscribe_Basic(t *testing.T) {
	sm := NewSubscriptionManager()

	err := sm.Subscribe("svc-a", "instance-1", "orders.created", 0)
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}

	subscribers := sm.GetSubscribers("orders.created")
	if len(subscribers) != 1 {
		t.Fatalf("Expected 1 subscriber, got %d", len(subscribers))
	}

	if subscribers[0].ServiceID != "svc-a" || subscribers[0].InstanceID != "instance-1" {
		t.Errorf("Wrong subscriber info: %+v", subscribers[0])
	}
}

func TestSubscribe_MultipleInstances(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("svc-a", "instance-1", "orders.created", 0)
	sm.Subscribe("svc-b", "instance-2", "orders.created", 0)
	sm.Subscribe("svc-c", "instance-3", "orders.created", 0)

	subscribers := sm.GetSubscribers("orders.created")
	if len(subscribers) != 3 {
		t.Fatalf("Expected 3 subscribers, got %d", len(subscribers))
	}
}

func TestSubscribe_MultipleTopics(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("svc-a", "instance-1", "orders.created", 0)
	sm.Subscribe("svc-a", "instance-1", "inventory.updated", 0)
	sm.Subscribe("svc-a", "instance-1", "shipping.status", 0)

	// Each topic should have 1 subscriber
	if len(sm.GetSubscribers("orders.created")) != 1 {
		t.Error("Expected 1 subscriber for orders.created")
	}
	if len(sm.GetSubscribers("inventory.updated")) != 1 {
		t.Error("Expected 1 subscriber for inventory.updated")
	}
	if len(sm.GetSubscribers("shipping.status")) != 1 {
		t.Error("Expected 1 subscriber for shipping.status")
	}

	// List all subscriptions should show 3
	all := sm.ListSubscriptions()
	if len(all) != 3 {
		t.Errorf("Expected 3 total subscriptions, got %d", len(all))
	}
}

func TestSubscribe_Duplicate(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("svc-a", "instance-1", "orders.created", 0)
	sm.Subscribe("svc-a", "instance-1", "orders.created", 0) // Duplicate

	subscribers := sm.GetSubscribers("orders.created")
	if len(subscribers) != 1 {
		t.Errorf("Expected 1 subscriber after duplicate, got %d", len(subscribers))
	}
}

func TestSubscribe_EmptyTopic(t *testing.T) {
	sm := NewSubscriptionManager()

	err := sm.Subscribe("svc-a", "instance-1", "", 0)
	if err == nil {
		t.Error("Expected error for empty topic")
	}
}

func TestUnsubscribe_Basic(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("svc-a", "instance-1", "orders.created", 0)
	sm.Unsubscribe("svc-a", "instance-1", "orders.created")

	subscribers := sm.GetSubscribers("orders.created")
	if len(subscribers) != 0 {
		t.Errorf("Expected 0 subscribers after unsubscribe, got %d", len(subscribers))
	}
}

func TestUnsubscribe_Repeated(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("svc-a", "instance-1", "orders.created", 0)
	sm.Unsubscribe("svc-a", "instance-1", "orders.created")
	sm.Unsubscribe("svc-a", "instance-1", "orders.created") // Repeated - should not error

	// Should still have 0 subscribers
	if len(sm.GetSubscribers("orders.created")) != 0 {
		t.Error("Expected 0 subscribers after repeated unsubscribe")
	}
}

func TestUnsubscribe_Partial(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("svc-a", "instance-1", "orders.created", 0)
	sm.Subscribe("svc-b", "instance-2", "orders.created", 0)

	sm.Unsubscribe("svc-a", "instance-1", "orders.created")

	subscribers := sm.GetSubscribers("orders.created")
	if len(subscribers) != 1 {
		t.Errorf("Expected 1 subscriber after partial unsubscribe, got %d", len(subscribers))
	}

	if subscribers[0].ServiceID != "svc-b" {
		t.Errorf("Wrong remaining subscriber: %+v", subscribers[0])
	}
}

func TestRemoveInstance(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("svc-a", "instance-1", "orders.created", 0)
	sm.Subscribe("svc-a", "instance-1", "inventory.updated", 0)
	sm.Subscribe("svc-b", "instance-2", "orders.created", 0)

	// Remove instance-1 from svc-a
	sm.RemoveInstance("svc-a", "instance-1")

	// Should have 0 subscribers for inventory.updated (only instance-1 was subscribed)
	if len(sm.GetSubscribers("inventory.updated")) != 0 {
		t.Error("Expected 0 subscribers for inventory.updated after removal")
	}

	// Should still have 1 subscriber for orders.created (svc-b:instance-2)
	subscribers := sm.GetSubscribers("orders.created")
	if len(subscribers) != 1 {
		t.Errorf("Expected 1 subscriber for orders.created, got %d", len(subscribers))
	}

	if subscribers[0].ServiceID != "svc-b" || subscribers[0].InstanceID != "instance-2" {
		t.Errorf("Wrong remaining subscriber: %+v", subscribers[0])
	}
}

func TestListTopics(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("svc-a", "instance-1", "orders.created", 0)
	sm.Subscribe("svc-b", "instance-2", "inventory.updated", 0)
	sm.Subscribe("svc-c", "instance-3", "orders.created", 0)

	topics := sm.ListTopics()
	if len(topics) != 2 {
		t.Errorf("Expected 2 topics, got %d", len(topics))
	}

	// Check that both topics are present
	foundOrders := false
	foundInventory := false
	for _, topic := range topics {
		if topic == "orders.created" {
			foundOrders = true
		}
		if topic == "inventory.updated" {
			foundInventory = true
		}
	}

	if !foundOrders || !foundInventory {
		t.Errorf("Missing topics: foundOrders=%v, foundInventory=%v", foundOrders, foundInventory)
	}
}

func TestHasTopic(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("svc-a", "instance-1", "orders.created", 0)

	if !sm.HasTopic("orders.created") {
		t.Error("Expected HasTopic to return true for subscribed topic")
	}

	if sm.HasTopic("nonexistent.topic") {
		t.Error("Expected HasTopic to return false for unsubscribed topic")
	}
}

func TestConcurrentSubscribeUnsubscribe(t *testing.T) {
	sm := NewSubscriptionManager()
	var wg sync.WaitGroup

	// Multiple goroutines subscribing to different topics
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			topic := "topic-" + string(rune('a'+id))
			sm.Subscribe("svc-a", "instance-1", topic, 0, 0)
		}(i)
	}

	wg.Wait()

	// Should have 10 topics
	if len(sm.ListTopics()) != 10 {
		t.Errorf("Expected 10 topics after concurrent subscribes, got %d", len(sm.ListTopics()))
	}

	// Now unsubscribe concurrently
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			topic := "topic-" + string(rune('a'+id))
			sm.Unsubscribe("svc-a", "instance-1", topic)
		}(i)
	}

	wg.Wait()

	// Should have 0 topics
	if len(sm.ListTopics()) != 0 {
		t.Errorf("Expected 0 topics after concurrent unsubscribes, got %d", len(sm.ListTopics()))
	}
}
