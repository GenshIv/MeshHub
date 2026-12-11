package core

// Stage 7.2 — core-level TotalQueueDepth accessor tests.
//
// The metrics layer type-asserts CoreImpl.TotalQueueDepth() on the
// interface-typed core and reads it at scrape time. These tests pin the
// core-level contract:
//   - depth rises after EnqueueMessage
//   - depth falls after a poll/dequeue
//   - depth is 0 after DeregisterService (queue removed)
//
// The core is constructed with the real full stack (registry, router,
// messaging); no sleeps are used — every assertion is synchronous.

import (
	"context"
	"testing"
	"time"

	"meshhub/internal/messaging"
	"meshhub/internal/registry"
)

func TestCore_TotalQueueDepth_RisesAfterEnqueue(t *testing.T) {
	core := NewCore()
	ctx := context.Background()

	if err := core.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer core.Stop(ctx)

	if err := core.RegisterService(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "svc-a-001",
		Address:    "localhost:8081",
		Methods:    []string{"test"},
	}); err != nil {
		t.Fatalf("RegisterService failed: %v", err)
	}

	gen := core.GetGeneration("svc-a", "svc-a-001")
	if gen == 0 {
		t.Fatal("expected a generation after registration")
	}

	if got := core.TotalQueueDepth(); got != 0 {
		t.Fatalf("expected 0 depth before enqueues, got %d", got)
	}

	for i := 0; i < 3; i++ {
		err := core.EnqueueMessage("svc-a", "svc-a-001", gen, &messaging.MessageEnvelope{
			MessageID: "core-qd",
			Payload:   []byte("payload"),
		})
		if err != nil {
			t.Fatalf("EnqueueMessage %d failed: %v", i, err)
		}
	}

	if got := core.TotalQueueDepth(); got != 3 {
		t.Errorf("expected 3 depth after 3 enqueues, got %d", got)
	}
}

func TestCore_TotalQueueDepth_FallsAfterPoll(t *testing.T) {
	core := NewCore()
	ctx := context.Background()

	if err := core.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer core.Stop(ctx)

	if err := core.RegisterService(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "svc-a-001",
		Address:    "localhost:8081",
		Methods:    []string{"test"},
	}); err != nil {
		t.Fatalf("RegisterService failed: %v", err)
	}

	gen := core.GetGeneration("svc-a", "svc-a-001")
	if gen == 0 {
		t.Fatal("expected a generation after registration")
	}

	if err := core.EnqueueMessage("svc-a", "svc-a-001", gen, &messaging.MessageEnvelope{
		MessageID: "core-qd-poll",
		Payload:   []byte("payload"),
	}); err != nil {
		t.Fatalf("EnqueueMessage failed: %v", err)
	}

	if got := core.TotalQueueDepth(); got != 1 {
		t.Fatalf("expected 1 depth before poll, got %d", got)
	}

	if _, err := core.PollQueueWithGeneration(ctx, "svc-a", "svc-a-001", gen, time.Second); err != nil {
		t.Fatalf("PollQueueWithGeneration failed: %v", err)
	}

	if got := core.TotalQueueDepth(); got != 0 {
		t.Errorf("expected 0 depth after poll, got %d", got)
	}
}

func TestCore_TotalQueueDepth_ZeroAfterDeregistration(t *testing.T) {
	core := NewCore()
	ctx := context.Background()

	if err := core.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer core.Stop(ctx)

	if err := core.RegisterService(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "svc-a-001",
		Address:    "localhost:8081",
		Methods:    []string{"test"},
	}); err != nil {
		t.Fatalf("RegisterService failed: %v", err)
	}

	gen := core.GetGeneration("svc-a", "svc-a-001")
	if gen == 0 {
		t.Fatal("expected a generation after registration")
	}

	if err := core.EnqueueMessage("svc-a", "svc-a-001", gen, &messaging.MessageEnvelope{
		MessageID: "core-qd-dereg",
		Payload:   []byte("payload"),
	}); err != nil {
		t.Fatalf("EnqueueMessage failed: %v", err)
	}

	if got := core.TotalQueueDepth(); got != 1 {
		t.Fatalf("expected 1 depth before deregistration, got %d", got)
	}

	if err := core.DeregisterService("svc-a", "svc-a-001", 0); err != nil {
		t.Fatalf("DeregisterService failed: %v", err)
	}

	if got := core.TotalQueueDepth(); got != 0 {
		t.Errorf("expected 0 depth after deregistration, got %d", got)
	}
}
