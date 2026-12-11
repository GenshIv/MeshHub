package messaging

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
	"meshhub/internal/router"
)

func newTestMessagingWithBudget(maxPending int, memoryLimit int64) (*MessagingImpl, *registry.RegistryImpl) {
	reg := registry.NewRegistry(30 * time.Second)
	rtr := router.NewRouter(reg)
	var opts []MessagingOption
	if maxPending > 0 {
		opts = append(opts, WithMaxPendingRequests(maxPending))
	}
	if memoryLimit > 0 {
		opts = append(opts, WithMemoryBudget(memoryLimit))
	}
	msg := NewMessaging(rtr, 100, reg, opts...)
	return msg, reg
}

func TestMessaging_MaxPendingRequestsLimit(t *testing.T) {
	msg, reg := newTestMessagingWithBudget(3, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()

	// Register requester and responder
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "svc-a-001", Address: "localhost:8081", Methods: []string{"test"},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-b", InstanceID: "svc-b-001", Address: "localhost:8082", Methods: []string{"test"},
	})

	// Send 3 requests — should succeed
	for i := 0; i < 3; i++ {
		req := &MessageEnvelope{
			MessageID: fmt.Sprintf("msg-%d", i), TraceID: fmt.Sprintf("trace-%d", i),
			Source: "svc-a", Destination: "svc-b", Type: "request", Method: "test",
			Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
		}
		go func() {
			msg.SendRequest(context.Background(), req)
		}()
	}

	time.Sleep(100 * time.Millisecond) // Let requests register

	// Send 4th request — should fail due to pending limit
	req := &MessageEnvelope{
		MessageID: "msg-3", TraceID: "trace-3",
		Source: "svc-a", Destination: "svc-b", Type: "request", Method: "test",
		Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
	}
	_, err := msg.SendRequest(context.Background(), req)
	if err == nil {
		t.Error("expected SendRequest to fail when max pending requests limit reached")
	}
}

func TestMessaging_MemoryBudgetExceeded(t *testing.T) {
	msg, reg := newTestMessagingWithBudget(0, 1000) // 1KB memory budget
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()

	// Register instance
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "svc-a-001", Address: "localhost:8081", Methods: []string{"test"},
	})

	// Enqueue message with payload exceeding budget
	msgEnv := &MessageEnvelope{
		MessageID: "msg-1", Payload: make([]byte, 2000), // 2KB payload > 1KB budget
	}
	err := msg.EnqueueDirect("svc-a", "svc-a-001", 1, msgEnv)
	if err == nil {
		t.Error("expected EnqueueDirect to fail when memory budget exceeded")
	}
}

func TestMessaging_MemoryBudgetWithinLimit(t *testing.T) {
	msg, reg := newTestMessagingWithBudget(0, 5000) // 5KB memory budget
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()

	// Register instance
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "svc-a-001", Address: "localhost:8081", Methods: []string{"test"},
	})

	// Enqueue message within budget
	msgEnv := &MessageEnvelope{
		MessageID: "msg-1", Payload: make([]byte, 1000), // 1KB payload < 5KB budget
	}
	err := msg.EnqueueDirect("svc-a", "svc-a-001", 1, msgEnv)
	if err != nil {
		t.Errorf("expected EnqueueDirect to succeed within memory budget: %v", err)
	}
}

func TestMessaging_ConcurrentPendingLimitRace(t *testing.T) {
	msg, reg := newTestMessagingWithBudget(5, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()

	// Register requester and responder
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "svc-a-001", Address: "localhost:8081", Methods: []string{"test"},
	})
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-b", InstanceID: "svc-b-001", Address: "localhost:8082", Methods: []string{"test"},
	})

	const goroutines = 10
	var wg sync.WaitGroup
	successCount := make(chan int, goroutines)

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			req := &MessageEnvelope{
				MessageID: fmt.Sprintf("msg-%d", id), TraceID: fmt.Sprintf("trace-%d", id),
				Source: "svc-a", Destination: "svc-b", Type: "request", Method: "test",
				Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
			}
			_, err := msg.SendRequest(context.Background(), req)
			if err == nil {
				successCount <- 1
			}
		}(i)
	}

	wg.Wait()
	close(successCount)

	count := 0
	for range successCount {
		count++
	}

	// At most 5 should succeed due to pending limit (others will timeout)
	if count > 5 {
		t.Errorf("expected at most 5 successful requests, got %d", count)
	}
}

func TestMessaging_NoLimitsWhenNotConfigured(t *testing.T) {
	msg, reg := newTestMessagingWithBudget(0, 0) // No limits
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()

	// Register instance
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-a", InstanceID: "svc-a-001", Address: "localhost:8081", Methods: []string{"test"},
	})

	// Enqueue many messages — should all succeed
	for i := 0; i < 50; i++ {
		msgEnv := &MessageEnvelope{
			MessageID: fmt.Sprintf("msg-%d", i), Payload: make([]byte, 100),
		}
		err := msg.EnqueueDirect("svc-a", "svc-a-001", 1, msgEnv)
		if err != nil {
			t.Errorf("expected EnqueueDirect to succeed with no limits: %v", err)
		}
	}
}
