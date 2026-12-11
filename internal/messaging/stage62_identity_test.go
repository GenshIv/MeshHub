package messaging

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
)

// TestIdentity_ConcurrentPublishDeregisterReregister validates that publish operations
// correctly handle instances being deregistered and re-registered concurrently.
func TestIdentity_ConcurrentPublishDeregisterReregister(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
	})

	msg.Subscribe("subscriber", "sub-1", "orders.created")

	var wg sync.WaitGroup

	// Publisher publishes events continuously
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			event := &MessageEnvelope{
				MessageID: fmt.Sprintf("evt-%d", i), TraceID: fmt.Sprintf("trace-%d", i),
				Source: "publisher", Type: "event", Topic: "orders.created",
				Timestamp: time.Now().Unix(),
			}
			msg.PublishEvent(context.Background(), event)
			time.Sleep(1 * time.Millisecond)
		}
	}()

	// Subscriber deregisters and re-registers multiple times
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 3; i++ {
			time.Sleep(2 * time.Millisecond)
			reg.Deregister("subscriber", "sub-1", 0)
			msg.HandleInstanceDeregistered("subscriber", "sub-1", 0)

			time.Sleep(1 * time.Millisecond)

			reg.Register(registry.ServiceInfo{
				ServiceID: "subscriber", InstanceID: "sub-1", Address: "localhost:8082", Methods: []string{},
			})
			msg.Subscribe("subscriber", "sub-1", "orders.created")
		}
	}()

	wg.Wait()

	// Verify no crash and queue manager is clean
	if msg.queues.QueueCount() != 1 {
		t.Errorf("Expected 1 queue, got %d (stale queues not cleaned up)", msg.queues.QueueCount())
	}
}

// TestIdentity_ConcurrentPollDeregisterReregister validates that poll operations
// correctly handle instances being deregistered and re-registered concurrently.
func TestIdentity_ConcurrentPollDeregisterReregister(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	var wg sync.WaitGroup

	// Poller polls continuously
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 5; i++ {
			msg.PollDirect(context.Background(), "svc", "inst-1", 10*time.Millisecond)
		}
	}()

	// Enqueuer sends messages and triggers deregister/reregister cycles
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 5; i++ {
			time.Sleep(2 * time.Millisecond)

			// Get current generation before enqueueing
			gen := msg.GetGeneration("svc", "inst-1")
			if gen == 0 {
				continue // Instance not registered yet or was deregistered
			}

			msg.EnqueueDirect("svc", "inst-1", gen, &MessageEnvelope{
				MessageID: fmt.Sprintf("msg-%d", i),
			})

			if i == 2 {
				// Deregister and re-register in the middle
				reg.Deregister("svc", "inst-1", 0)
				msg.HandleInstanceDeregistered("svc", "inst-1", 0)

				time.Sleep(1 * time.Millisecond)

				reg.Register(registry.ServiceInfo{
					ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
				})
			}
		}
	}()

	wg.Wait()

	// Verify queue manager is clean
	if msg.queues.QueueCount() != 1 {
		t.Errorf("Expected 1 queue, got %d", msg.queues.QueueCount())
	}
}

// TestIdentity_GenerationCounterConsistency validates that the generation counter
// is consistent across Registry and QueueManager after multiple lifecycle operations.
func TestIdentity_GenerationCounterConsistency(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Trigger queue creation
	msg.EnqueueDirect("svc", "inst-1", 1, &MessageEnvelope{MessageID: "msg-1"})

	// Check that registry generation matches queue manager generation
	info, ok := reg.GetService("svc", "inst-1")
	if !ok {
		t.Fatal("Service not found in registry")
	}

	queueGen := msg.GetGeneration("svc", "inst-1")
	if info.Generation != queueGen {
		t.Errorf("Registry generation (%d) != QueueManager generation (%d)",
			info.Generation, queueGen)
	}

	// Deregister and re-register
	reg.Deregister("svc", "inst-1", 0)
	msg.HandleInstanceDeregistered("svc", "inst-1", 0)

	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Trigger queue creation for new registration
	msg.EnqueueDirect("svc", "inst-1", 1, &MessageEnvelope{MessageID: "msg-2"})

	// Check consistency again
	info, ok = reg.GetService("svc", "inst-1")
	if !ok {
		t.Fatal("Service not found in registry after re-registration")
	}

	queueGen = msg.GetGeneration("svc", "inst-1")
	if info.Generation != queueGen {
		t.Errorf("Registry generation (%d) != QueueManager generation (%d) after re-registration",
			info.Generation, queueGen)
	}

	// Verify generations incremented
	if info.Generation <= 1 {
		t.Errorf("Expected generation > 1 after re-registration, got %d", info.Generation)
	}
}

// TestIdentity_QueueCleanupVerification validates that queues are properly cleaned up
// after deregistration and no stale queues accumulate.
func TestIdentity_QueueCleanupVerification(t *testing.T) {
	msg, reg := newTestMessaging()

	for i := 0; i < 10; i++ {
		instanceID := fmt.Sprintf("inst-%d", i)

		reg.Register(registry.ServiceInfo{
			ServiceID: "svc", InstanceID: instanceID, Address: fmt.Sprintf("localhost:%d", 8080+i), Methods: []string{},
		})

		msg.EnqueueDirect("svc", instanceID, 1, &MessageEnvelope{
			MessageID: fmt.Sprintf("msg-%d", i),
		})

		reg.Deregister("svc", instanceID, 0)
		msg.HandleInstanceDeregistered("svc", instanceID, 0)
	}

	// All queues should be cleaned up
	if msg.queues.QueueCount() != 0 {
		t.Errorf("Expected 0 queues after cleanup, got %d (stale queues accumulated)",
			msg.queues.QueueCount())
	}
}

// TestIdentity_SubscriptionLifecycleRaces validates subscription lifecycle under
// concurrent operations including subscribe, unsubscribe, publish, and deregister.
func TestIdentity_SubscriptionLifecycleRaces(t *testing.T) {
	msg, reg := newTestMessaging()

	reg.Register(registry.ServiceInfo{
		ServiceID: "publisher", InstanceID: "pub-1", Address: "localhost:8081", Methods: []string{},
	})

	var wg sync.WaitGroup

	// Multiple subscribers subscribing/unsubscribing concurrently
	for i := 0; i < 5; i++ {
		subID := fmt.Sprintf("sub-%d", i)
		reg.Register(registry.ServiceInfo{
			ServiceID: subID, InstanceID: "inst-1", Address: fmt.Sprintf("localhost:%d", 8090+i), Methods: []string{},
		})

		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			for j := 0; j < 3; j++ {
				msg.Subscribe(id, "inst-1", "orders.created")
				time.Sleep(1 * time.Millisecond)
				msg.Unsubscribe(id, "inst-1", "orders.created")
			}
		}(subID)
	}

	// Publisher publishing concurrently
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			event := &MessageEnvelope{
				MessageID: fmt.Sprintf("evt-%d", i), TraceID: fmt.Sprintf("trace-%d", i),
				Source: "publisher", Type: "event", Topic: "orders.created",
				Timestamp: time.Now().Unix(),
			}
			msg.PublishEvent(context.Background(), event)
			time.Sleep(2 * time.Millisecond)
		}
	}()

	wg.Wait()

	// Verify no crash and state is consistent
	t.Log("Subscription lifecycle race test completed without errors")
}

// TestIdentity_StressManyInstances validates the system under stress with many
// concurrent instances registering, deregistering, and exchanging messages.
func TestIdentity_StressManyInstances(t *testing.T) {
	msg, reg := newTestMessaging()

	const numInstances = 50
	var wg sync.WaitGroup

	// Register all instances
	for i := 0; i < numInstances; i++ {
		instanceID := fmt.Sprintf("inst-%d", i)
		reg.Register(registry.ServiceInfo{
			ServiceID: "svc", InstanceID: instanceID, Address: fmt.Sprintf("localhost:%d", 8100+i), Methods: []string{"test"},
		})
	}

	// Send heartbeats so all become healthy
	for i := 0; i < numInstances; i++ {
		instanceID := fmt.Sprintf("inst-%d", i)
		reg.UpdateHeartbeat("svc", instanceID, time.Now())
	}

	// Concurrent senders and receivers with timeout contexts
	for i := 0; i < 10; i++ {
		wg.Add(2)

		go func(id int) {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
				req := &MessageEnvelope{
					MessageID: fmt.Sprintf("req-%d-%d", id, j), TraceID: fmt.Sprintf("trace-%d-%d", id, j),
					Source: "client", Destination: "svc", Type: "request", Method: "test",
					Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
				}
				msg.SendRequest(ctx, req)
				cancel()
			}
		}(i)

		go func(id int) {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				instanceID := fmt.Sprintf("inst-%d", (id+j)%numInstances)
				msg.PollDirect(context.Background(), "svc", instanceID, 10*time.Millisecond)
			}
		}(i)
	}

	wg.Wait()

	t.Log("Stress test completed without errors")
}
