package messaging

import (
	"context"
	"fmt"
	"testing"
	"time"

	"meshhub/internal/registry"
	"meshhub/internal/router"
)

func BenchmarkSubscribe(b *testing.B) {
	sm := NewSubscriptionManager()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		topic := fmt.Sprintf("topic-%d", i%100)
		sm.Subscribe("svc-a", "instance-1", topic, 0, 0)
	}
}

func BenchmarkUnsubscribe(b *testing.B) {
	sm := NewSubscriptionManager()

	// Pre-subscribe
	for i := 0; i < 100; i++ {
		topic := fmt.Sprintf("topic-%d", i)
		sm.Subscribe("svc-a", "instance-1", topic, 0, 0)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		topic := fmt.Sprintf("topic-%d", i%100)
		sm.Unsubscribe("svc-a", "instance-1", topic)
	}
}

func BenchmarkGetSubscribers(b *testing.B) {
	sm := NewSubscriptionManager()

	// Pre-subscribe many instances to one topic
	for i := 0; i < 100; i++ {
		instanceID := fmt.Sprintf("instance-%d", i)
		sm.Subscribe("svc-a", instanceID, "orders.created", 0)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sm.GetSubscribers("orders.created")
	}
}

func BenchmarkPublishEvent_1Subscriber(b *testing.B) {
	reg := registry.NewRegistry(30 * time.Second)
	rtr := router.NewRouter(reg)
	msg := NewMessaging(rtr, 1000, reg)

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	msg.Subscribe("subscriber", "sub-1", "orders.created")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		event := &MessageEnvelope{
			MessageID: fmt.Sprintf("evt-bench-%d", i),
			TraceID:   "trace-bench",
			Source:    "publisher",
			Type:      "event",
			Topic:     "orders.created",
			Timestamp: time.Now().Unix(),
			Payload:   []byte(`{"data":"test"}`),
		}
		msg.PublishEvent(context.Background(), event)
	}
}

func BenchmarkPublishEvent_10Subscribers(b *testing.B) {
	reg := registry.NewRegistry(30 * time.Second)
	rtr := router.NewRouter(reg)
	msg := NewMessaging(rtr, 1000, reg)

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	for i := 0; i < 10; i++ {
		serviceID := fmt.Sprintf("subscriber-%d", i)
		instanceID := fmt.Sprintf("sub-%d-1", i)
		reg.Register(registry.ServiceInfo{
			ServiceID: serviceID, InstanceID: instanceID, Address: "localhost:8090", Methods: []string{},
		})
		msg.Subscribe("subscriber", "sub-1", "orders.created")
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		event := &MessageEnvelope{
			MessageID: fmt.Sprintf("evt-bench-%d", i),
			TraceID:   "trace-bench",
			Source:    "publisher",
			Type:      "event",
			Topic:     "orders.created",
			Timestamp: time.Now().Unix(),
			Payload:   []byte(`{"data":"test"}`),
		}
		msg.PublishEvent(context.Background(), event)
	}
}

func BenchmarkPublishEvent_100Subscribers(b *testing.B) {
	reg := registry.NewRegistry(30 * time.Second)
	rtr := router.NewRouter(reg)
	msg := NewMessaging(rtr, 1000, reg)

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	for i := 0; i < 100; i++ {
		serviceID := fmt.Sprintf("subscriber-%d", i)
		instanceID := fmt.Sprintf("sub-%d-1", i)
		reg.Register(registry.ServiceInfo{
			ServiceID: serviceID, InstanceID: instanceID, Address: "localhost:8100", Methods: []string{},
		})
		msg.Subscribe("subscriber", "sub-1", "orders.created")
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		event := &MessageEnvelope{
			MessageID: fmt.Sprintf("evt-bench-%d", i),
			TraceID:   "trace-bench",
			Source:    "publisher",
			Type:      "event",
			Topic:     "orders.created",
			Timestamp: time.Now().Unix(),
			Payload:   []byte(`{"data":"test"}`),
		}
		msg.PublishEvent(context.Background(), event)
	}
}
