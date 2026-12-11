package messaging

import (
	"context"
	"fmt"
	"testing"
	"time"

	"meshhub/internal/registry"
	"meshhub/internal/router"
)

func newTestMessagingWithCap(capacity int, memoryLimit int64) (*MessagingImpl, *registry.RegistryImpl) {
	reg := registry.NewRegistry(30 * time.Second)
	rtr := router.NewRouter(reg)
	var opts []MessagingOption
	if memoryLimit > 0 {
		opts = append(opts, WithMemoryBudget(memoryLimit))
	}
	return NewMessaging(rtr, capacity, reg, opts...), reg
}

func registerService(t *testing.T, reg *registry.RegistryImpl, serviceID, instanceID string, methods ...string) {
	t.Helper()
	methods = append(methods, "any")
	err := reg.Register(registry.ServiceInfo{
		ServiceID:  serviceID,
		InstanceID: instanceID,
		Address:    "localhost:8081",
		Methods:    methods,
	})
	if err != nil {
		t.Fatalf("failed to register %s:%s: %v", serviceID, instanceID, err)
	}
	// Fresh registrations start as StateRegistered; the router only routes to
	// StateHealthy instances, so mark healthy with a heartbeat.
	if err := reg.UpdateHeartbeat(serviceID, instanceID, time.Now()); err != nil {
		t.Fatalf("failed to heartbeat %s:%s: %v", serviceID, instanceID, err)
	}
}

// ---- Workstream A: memory ownership ----

func TestStage_Memory_EnqueueDirectOwnershipReleasedOnDequeue(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 5000)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")

	err := msg.EnqueueDirect("svc-a", "svc-a-001", 1, &MessageEnvelope{
		MessageID: "m1", Payload: make([]byte, 1000),
	})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}
	if msg.memoryTracker.CurrentUsage() != 1000 {
		t.Errorf("expected 1000 held by queue entry, got %d", msg.memoryTracker.CurrentUsage())
	}

	got, err := msg.PollDirect(context.Background(), "svc-a", "svc-a-001", 200*time.Millisecond)
	if err != nil {
		t.Fatalf("poll failed: %v", err)
	}
	if got == nil || got.MessageID != "m1" {
		t.Fatalf("expected message m1, got %+v", got)
	}
	if msg.memoryTracker.CurrentUsage() != 0 {
		t.Errorf("expected 0 after dequeue, got %d", msg.memoryTracker.CurrentUsage())
	}
}

func TestStage_Memory_EnqueueDirectRollbackOnFailure(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 500)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")

	// Payload exceeds budget — reservation must roll back with zero usage.
	err := msg.EnqueueDirect("svc-a", "svc-a-001", 1, &MessageEnvelope{
		MessageID: "m1", Payload: make([]byte, 1000),
	})
	if err == nil {
		t.Fatal("expected budget-exceeded failure")
	}
	if msg.memoryTracker.CurrentUsage() != 0 {
		t.Errorf("expected 0 usage after rollback, got %d", msg.memoryTracker.CurrentUsage())
	}
}

func TestStage_Memory_EnqueueDirectRollbackOnStaleGeneration(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 5000)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")

	// Generation 7 does not exist — queue acquisition fails.
	err := msg.EnqueueDirect("svc-a", "svc-a-001", 7, &MessageEnvelope{
		MessageID: "m1", Payload: make([]byte, 1000),
	})
	if err == nil {
		t.Fatal("expected stale-generation failure")
	}
	if msg.memoryTracker.CurrentUsage() != 0 {
		t.Errorf("expected 0 usage after stale-generation rollback, got %d", msg.memoryTracker.CurrentUsage())
	}
}

func TestStage_Memory_QueueRemovalReleasesOnce(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 5000)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")

	// Queue full region: cap 2 — two messages retained.
	for i := 0; i < 2; i++ {
		err := msg.EnqueueDirect("svc-a", "svc-a-001", 1, &MessageEnvelope{
			MessageID: fmt.Sprintf("m%d", i), Payload: make([]byte, 1000),
		})
		if err != nil {
			t.Fatalf("enqueue %d failed: %v", i, err)
		}
	}
	if msg.memoryTracker.CurrentUsage() != 2000 {
		t.Fatalf("expected 2000 held, got %d", msg.memoryTracker.CurrentUsage())
	}

	// Remove the queue — both entries' ownership must be released exactly once.
	msg.queues.RemoveQueue("svc-a", "svc-a-001", 1)
	if msg.memoryTracker.CurrentUsage() != 0 {
		t.Errorf("expected 0 after queue removal, got %d", msg.memoryTracker.CurrentUsage())
	}
}

func TestStage_Memory_PublishEventPhysicalAccountingSharedPayload(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 5000)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")
	registerService(t, reg, "svc-c", "svc-c-001", "test")

	if err := msg.Subscribe("svc-b", "svc-b-001", "topic"); err != nil {
		t.Fatalf("subscribe svc-b: %v", err)
	}
	if err := msg.Subscribe("svc-c", "svc-c-001", "topic"); err != nil {
		t.Fatalf("subscribe svc-c: %v", err)
	}

	payload := make([]byte, 1000)
	result, err := msg.PublishEvent(context.Background(), &MessageEnvelope{
		MessageID: "e1", Type: "event", Topic: "topic",
		Source: "svc-a", Timestamp: time.Now().Unix(), Payload: payload,
	})
	if err != nil {
		t.Fatalf("publish failed: %v", err)
	}
	if result.Delivered != 2 || result.Failed != 0 {
		t.Fatalf("expected 2 delivered, got %d/%d", result.Delivered, result.Failed)
	}

	// Physical bytes reserved once — not 2KB.
	if msg.memoryTracker.CurrentUsage() != 1000 {
		t.Errorf("expected 1000 physical bytes across 2 subscribers, got %d", msg.memoryTracker.CurrentUsage())
	}

	// Dequeuing one subscriber releases one reference only.
	got, err := msg.PollDirect(context.Background(), "svc-b", "svc-b-001", 200*time.Millisecond)
	if err != nil || got == nil {
		t.Fatalf("expected event for svc-b, got %v / %v", got, err)
	}
	if msg.memoryTracker.CurrentUsage() != 1000 {
		t.Errorf("expected 1000 retained while svc-c ref remains, got %d", msg.memoryTracker.CurrentUsage())
	}

	// Dequeuing the second subscriber releases the reservation exactly once.
	got2, err := msg.PollDirect(context.Background(), "svc-c", "svc-c-001", 200*time.Millisecond)
	if err != nil || got2 == nil {
		t.Fatalf("expected event for svc-c, got %v / %v", got2, err)
	}
	if msg.memoryTracker.CurrentUsage() != 0 {
		t.Errorf("expected 0 after final dequeue, got %d", msg.memoryTracker.CurrentUsage())
	}
	// Payload integrity — shared bytes.
	if len(got.Payload) != 1000 || len(got2.Payload) != 1000 {
		t.Error("payload integrity broken")
	}
}

func TestStage_Memory_PublishEventPartialFailureNoRetention(t *testing.T) {
	msg, reg := newTestMessagingWithCap(1, 5000) // capacity 1 per queue
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")
	registerService(t, reg, "svc-c", "svc-c-001", "test")

	if err := msg.Subscribe("svc-b", "svc-b-001", "topic"); err != nil {
		t.Fatalf("subscribe svc-b: %v", err)
	}
	if err := msg.Subscribe("svc-c", "svc-c-001", "topic"); err != nil {
		t.Fatalf("subscribe svc-c: %v", err)
	}

	// Fill svc-b's capacity-1 queue so it cannot take the event.
	if err := msg.EnqueueDirect("svc-b", "svc-b-001", 1, &MessageEnvelope{
		MessageID: "filler", Payload: make([]byte, 100),
	}); err != nil {
		t.Fatalf("fill svc-b queue: %v", err)
	}

	result, err := msg.PublishEvent(context.Background(), &MessageEnvelope{
		MessageID: "e1", Type: "event", Topic: "topic",
		Source: "svc-a", Timestamp: time.Now().Unix(), Payload: make([]byte, 1000),
	})
	if err != nil {
		t.Fatalf("publish failed: %v", err)
	}
	if result.Delivered != 1 || result.Failed != 1 {
		t.Fatalf("expected 1 delivered / 1 failed, got %d/%d", result.Delivered, result.Failed)
	}
	// Only svc-c retained a reference (100 → 1000). Filler is 100 bytes.
	if got := msg.memoryTracker.CurrentUsage(); got != 1100 {
		t.Errorf("expected 1100 (100 filler + 1000 event shared), got %d", got)
	}

	// Drain svc-c (200 bytes payload? no — 1000). Filler stays.
	if _, err := msg.PollDirect(context.Background(), "svc-c", "svc-c-001", 200*time.Millisecond); err != nil {
		t.Fatalf("drain svc-c: %v", err)
	}
	if got := msg.memoryTracker.CurrentUsage(); got != 100 {
		t.Errorf("expected 100 (filler only) after drain, got %d", got)
	}
}

func TestStage_Memory_PublishEventZeroDeliveryRollsBack(t *testing.T) {
	msg, reg := newTestMessagingWithCap(1, 5000)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")
	registerService(t, reg, "svc-c", "svc-c-001", "test")

	if err := msg.Subscribe("svc-b", "svc-b-001", "topic"); err != nil {
		t.Fatalf("subscribe svc-b: %v", err)
	}
	if err := msg.Subscribe("svc-c", "svc-c-001", "topic"); err != nil {
		t.Fatalf("subscribe svc-c: %v", err)
	}

	// Fill both capacity-1 queues.
	if err := msg.EnqueueDirect("svc-b", "svc-b-001", 1, &MessageEnvelope{MessageID: "f1", Payload: make([]byte, 50)}); err != nil {
		t.Fatal(err)
	}
	if err := msg.EnqueueDirect("svc-c", "svc-c-001", 1, &MessageEnvelope{MessageID: "f2", Payload: make([]byte, 50)}); err != nil {
		t.Fatal(err)
	}
	before := msg.memoryTracker.CurrentUsage()

	result, err := msg.PublishEvent(context.Background(), &MessageEnvelope{
		MessageID: "e1", Type: "event", Topic: "topic",
		Source: "svc-a", Timestamp: time.Now().Unix(), Payload: make([]byte, 1000),
	})
	if err != nil {
		t.Fatalf("publish failed: %v", err)
	}
	if result.Delivered != 0 || result.Failed != 2 {
		t.Fatalf("expected 0 delivered / 2 failed, got %d/%d", result.Delivered, result.Failed)
	}
	if got := msg.memoryTracker.CurrentUsage(); got != before {
		t.Errorf("expected no retention from failed fan-out, got %d (was %d)", got, before)
	}
}

func TestStage_Memory_PublishEventBudgetRejected(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 500)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")

	if err := msg.Subscribe("svc-b", "svc-b-001", "topic"); err != nil {
		t.Fatalf("subscribe svc-b: %v", err)
	}

	_, err := msg.PublishEvent(context.Background(), &MessageEnvelope{
		MessageID: "e1", Type: "event", Topic: "topic",
		Source: "svc-a", Timestamp: time.Now().Unix(), Payload: make([]byte, 1000),
	})
	if err == nil {
		t.Fatal("expected budget-exceeded failure")
	}
	if msg.memoryTracker.CurrentUsage() != 0 {
		t.Errorf("expected 0 usage, got %d", msg.memoryTracker.CurrentUsage())
	}
}
