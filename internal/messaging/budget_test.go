package messaging

import (
	"fmt"
	"testing"
	"time"

	"meshhub/internal/registry"
	"meshhub/internal/router"
)

// The memory budget guards the pub/sub event queues (EnqueueDirect/PublishEvent
// reserve against it). The request path has no budget tracker anymore: its only
// structural bound is the fixed CAS capacity array (capacity_test.go).

func newTestMessagingWithBudget(memoryLimit int64) (*MessagingImpl, *registry.RegistryImpl) {
	reg := registry.NewRegistry(30 * time.Second)
	rtr := router.NewRouter(reg)
	var opts []MessagingOption
	if memoryLimit > 0 {
		opts = append(opts, WithMemoryBudget(memoryLimit))
	}
	msg := NewMessaging(rtr, 100, reg, opts...)
	return msg, reg
}

func TestMessaging_MemoryBudgetExceeded(t *testing.T) {
	msg, reg := newTestMessagingWithBudget(1000) // 1KB memory budget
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
	msg, reg := newTestMessagingWithBudget(5000) // 5KB memory budget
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

func TestMessaging_NoLimitsWhenNotConfigured(t *testing.T) {
	msg, reg := newTestMessagingWithBudget(0) // No limits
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
