package messaging

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
	"meshhub/internal/router"
)

// waitFor polls cond until it holds or the timeout elapses. This is a
// condition-based wait, not a sleep-based one, so it is deterministic on a
// correctly-implemented implementation and fails loudly on a broken one.
func waitFor(t *testing.T, cond func() bool, timeout time.Duration, what string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

func newTestMessagingWithCap(capacity int, maxPending int, memoryLimit int64) (*MessagingImpl, *registry.RegistryImpl) {
	reg := registry.NewRegistry(30 * time.Second)
	rtr := router.NewRouter(reg)
	var opts []MessagingOption
	if maxPending > 0 {
		opts = append(opts, WithMaxPendingRequests(maxPending))
	}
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
	msg, reg := newTestMessagingWithCap(10, 0, 5000)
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
	msg, reg := newTestMessagingWithCap(10, 0, 500)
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
	msg, reg := newTestMessagingWithCap(10, 0, 5000)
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
	msg, reg := newTestMessagingWithCap(10, 0, 5000)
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

func TestStage_Memory_SendRequestOwnershipAndReleaseOnTimeout(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 5000)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")

	req := &MessageEnvelope{
		MessageID: "m1", TraceID: "t-1", Source: "svc-a", Destination: "svc-b",
		Type: "request", Method: "test", Timestamp: time.Now().Unix(),
		Payload: make([]byte, 1000),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err := msg.SendRequest(ctx, req)
	if err != ErrTimeout {
		t.Fatalf("expected ErrTimeout, got %v", err)
	}

	// Timeout releases the admission but NOT the queue-owned memory.
	if msg.PendingTotal() != 0 {
		t.Errorf("expected admission released to 0, got %d", msg.PendingTotal())
	}
	if msg.memoryTracker.CurrentUsage() != 1000 {
		t.Errorf("expected 1000 retained by queue entry, got %d", msg.memoryTracker.CurrentUsage())
	}

	// Draining the queue releases the reservation.
	got, err := msg.PollDirect(context.Background(), "svc-b", "svc-b-001", 200*time.Millisecond)
	if err != nil || got == nil {
		t.Fatalf("expected queued message, got %v / %v", got, err)
	}
	if msg.memoryTracker.CurrentUsage() != 0 {
		t.Errorf("expected 0 after drain, got %d", msg.memoryTracker.CurrentUsage())
	}
}

func TestStage_Memory_SendRequestRollbackOnRoutingFailure(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 5000)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	// svc-missing is NOT registered — routing must fail.

	req := &MessageEnvelope{
		MessageID: "m1", Source: "svc-a", Destination: "svc-missing",
		Type: "request", Method: "test", Timestamp: time.Now().Unix(),
		Payload: make([]byte, 1000),
	}
	_, err := msg.SendRequest(context.Background(), req)
	if err == nil {
		t.Fatal("expected routing failure")
	}
	if msg.PendingTotal() != 0 {
		t.Errorf("expected admission rolled back to 0, got %d", msg.PendingTotal())
	}
	if msg.memoryTracker.CurrentUsage() != 0 {
		t.Errorf("expected memory rolled back to 0, got %d", msg.memoryTracker.CurrentUsage())
	}
}

func TestStage_Memory_SendRequestRollbackOnQueueFull(t *testing.T) {
	msg, reg := newTestMessagingWithCap(1, 0, 5000) // capacity 1
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")

	mkReq := func(id string) *MessageEnvelope {
		return &MessageEnvelope{
			MessageID: id, Source: "svc-a", Destination: "svc-b",
			Type: "request", Method: "test", Timestamp: time.Now().Unix(),
			Payload: make([]byte, 1000),
		}
	}

	// First send fills the capacity-1 queue. Do not deliver a response.
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	done := make(chan struct{})
	go func() {
		defer close(done)
		msg.SendRequest(ctx1, mkReq("m1"))
	}()
	waitFor(t, func() bool { return msg.memoryTracker.CurrentUsage() == 1000 }, time.Second, "first request enqueued")

	// Second send — queue is full. Admission + memory must roll back.
	_, err := msg.SendRequest(context.Background(), mkReq("m2"))
	if err == nil {
		t.Fatal("expected queue-full failure")
	}
	if msg.memoryTracker.CurrentUsage() != 1000 {
		t.Errorf("expected 1000 (first request only), got %d", msg.memoryTracker.CurrentUsage())
	}
	if msg.PendingTotal() != 1 {
		t.Errorf("expected 1 pending (first request), got %d", msg.PendingTotal())
	}

	cancel1()
	<-done
}

func TestStage_Memory_PublishEventPhysicalAccountingSharedPayload(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 5000)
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
	msg, reg := newTestMessagingWithCap(1, 0, 5000) // capacity 1 per queue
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
	msg, reg := newTestMessagingWithCap(1, 0, 5000)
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
	msg, reg := newTestMessagingWithCap(10, 0, 500)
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

// ---- Workstream B: pending admission ----

func TestStage_Pending_AtomicAdmissionBehindBarrier(t *testing.T) {
	const limit = 5
	msg, reg := newTestMessagingWithCap(10, limit, 0)
	defer msg.Shutdown() // idempotent; guards the failure path
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	// Five destination instances: the `limit` admitted requests must each land
	// on their own generation (mailbox(1) — one outstanding request per
	// destination), so the pending count stays at the limit instead of
	// oscillating with destination_busy rejections.
	for _, inst := range []string{"svc-b-001", "svc-b-002", "svc-b-003", "svc-b-004", "svc-b-005"} {
		registerService(t, reg, "svc-b", inst, "test")
	}

	barrier := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-barrier
			ctx := context.Background()
			_, _ = msg.SendRequest(ctx, &MessageEnvelope{
				MessageID: fmt.Sprintf("m%d", id), Source: "svc-a", Destination: "svc-b",
				Type: "request", Method: "test", Timestamp: time.Now().Unix(),
				Payload: make([]byte, 10),
			})
		}(i)
	}

	close(barrier) // all 10 goroutines fire together

	// Exactly `limit` must be admitted — never more, even under the barrier race.
	waitFor(t, func() bool { return msg.PendingTotal() == limit }, 2*time.Second, "exactly limit pending")
	if msg.PendingByService()["svc-a"] != limit {
		t.Errorf("expected per-service %d, got %d", limit, msg.PendingByService()["svc-a"])
	}
	if msg.PendingTotal() != limit {
		t.Errorf("expected total %d, got %d", limit, msg.PendingTotal())
	}

	// Drain: cancel nothing — force shutdown so all admissions release.
	msg.Shutdown()
	if msg.PendingTotal() != 0 {
		t.Errorf("expected 0 after shutdown, got %d", msg.PendingTotal())
	}
	wg.Wait()
}

func TestStage_Pending_PerServiceAndGlobalRejection(t *testing.T) {
	const limit = 2
	msg, reg := newTestMessagingWithCap(10, limit, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	// Two destination instances: the two held requests each land on their own
	// generation (mailbox(1)), keeping both admissions stable.
	for _, inst := range []string{"svc-b-001", "svc-b-002"} {
		registerService(t, reg, "svc-b", inst, "test")
	}
	registerService(t, reg, "svc-c", "svc-c-001", "test")

	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	doneA := make(chan struct{})
	go func() {
		defer close(doneA)
		_, _ = msg.SendRequest(ctxA, &MessageEnvelope{
			MessageID: "a1", Source: "svc-a", Destination: "svc-b",
			Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
		})
	}()
	ctxA2, cancelA2 := context.WithCancel(context.Background())
	defer cancelA2()
	doneA2 := make(chan struct{})
	go func() {
		defer close(doneA2)
		_, _ = msg.SendRequest(ctxA2, &MessageEnvelope{
			MessageID: "a2", Source: "svc-a", Destination: "svc-b",
			Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
		})
	}()
	waitFor(t, func() bool { return msg.PendingByService()["svc-a"] == 2 }, time.Second, "svc-a saturated")

	// svc-a is at its per-service limit — the 3rd is rejected with the per-service error.
	_, err := msg.SendRequest(context.Background(), &MessageEnvelope{
		MessageID: "a3", Source: "svc-a", Destination: "svc-b",
		Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
	})
	if err == nil || !strings.Contains(err.Error(), "per service") {
		t.Fatalf("expected per-service admission rejection, got %v", err)
	}

	// svc-c: its per-service bucket is 0 < 2, but the GLOBAL limit is exhausted by
	// svc-a — rejected by the global check, not the per-service check.
	_, err = msg.SendRequest(context.Background(), &MessageEnvelope{
		MessageID: "c1", Source: "svc-c", Destination: "svc-b",
		Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
	})
	if err == nil {
		t.Fatal("expected global admission rejection for svc-c")
	}
	if strings.Contains(err.Error(), "per service") {
		t.Errorf("expected global (not per-service) rejection, got %v", err)
	}

	cancelA()
	cancelA2()
	<-doneA
	<-doneA2
	waitFor(t, func() bool { return msg.PendingTotal() == 0 }, time.Second, "all admissions released")
}

func TestStage_Pending_AtomicGlobalLimit(t *testing.T) {
	const limit = 2
	msg, reg := newTestMessagingWithCap(10, limit, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	// Two destination instances: the two held requests each land on their own
	// generation (mailbox(1)), keeping both admissions stable.
	for _, inst := range []string{"svc-b-001", "svc-b-002"} {
		registerService(t, reg, "svc-b", inst, "test")
	}
	registerService(t, reg, "svc-c", "svc-c-001", "test")

	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	doneA := make(chan struct{})
	go func() {
		defer close(doneA)
		_, _ = msg.SendRequest(ctxA, &MessageEnvelope{
			MessageID: "a1", Source: "svc-a", Destination: "svc-b",
			Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
		})
	}()
	waitFor(t, func() bool { return msg.PendingTotal() == 1 }, time.Second, "first svc-a pending")

	// svc-c: per-service capacity is free (0 < 2) and global has headroom (1 < 2)
	// — admitted independently of svc-a's bucket.
	ctxC, cancelC := context.WithCancel(context.Background())
	defer cancelC()
	doneC := make(chan struct{})
	go func() {
		defer close(doneC)
		_, _ = msg.SendRequest(ctxC, &MessageEnvelope{
			MessageID: "c1", Source: "svc-c", Destination: "svc-b",
			Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
		})
	}()
	waitFor(t, func() bool { return msg.PendingTotal() == 2 }, time.Second, "total 2 pending")
	if msg.PendingByService()["svc-c"] != 1 {
		t.Errorf("expected svc-c bucket 1, got %d", msg.PendingByService()["svc-c"])
	}

	// Global exhausted: a third request from any service is rejected globally.
	_, err := msg.SendRequest(context.Background(), &MessageEnvelope{
		MessageID: "a2", Source: "svc-a", Destination: "svc-b",
		Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
	})
	if err == nil {
		t.Fatal("expected global admission rejection")
	}
	if strings.Contains(err.Error(), "per service") {
		t.Errorf("expected global (not per-service) rejection, got %v", err)
	}

	cancelA()
	cancelC()
	<-doneA
	<-doneC
	waitFor(t, func() bool { return msg.PendingTotal() == 0 }, time.Second, "all admissions released")
}

func TestStage_Pending_CapacityRestoredOnCompletion(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 3, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")

	req := &MessageEnvelope{
		MessageID: "m1", TraceID: "t-1", Source: "svc-a", Destination: "svc-b",
		Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
	}
	done := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(context.Background(), req)
		done <- err
	}()

	waitFor(t, func() bool { return msg.PendingTotal() == 1 }, time.Second, "request pending")

	// Correlate the response through the registry, as DeliverResponse does.
	response := &MessageEnvelope{
		MessageID: "m1", TraceID: "t-1", ParentID: "m1",
		Source: "svc-b", Destination: "svc-a",
		Type: "response", Method: "test", Timestamp: time.Now().Unix(),
		Payload: make([]byte, 5),
	}
	if !msg.pending.Complete("m1", response) {
		t.Fatal("Complete returned false for a pending request")
	}

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("SendRequest should return the response, got error %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not return after completion")
	}

	waitFor(t, func() bool { return msg.PendingTotal() == 0 }, time.Second, "admission released")
	if msg.PendingByService()["svc-a"] != 0 {
		t.Errorf("expected 0 per-service, got %d", msg.PendingByService()["svc-a"])
	}
}

func TestStage_Pending_CapacityRestoredOnTimeout(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 3, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")

	req := &MessageEnvelope{
		MessageID: "m1", Source: "svc-a", Destination: "svc-b",
		Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := msg.SendRequest(ctx, req)
	if err != ErrTimeout {
		t.Fatalf("expected ErrTimeout, got %v", err)
	}
	if msg.PendingTotal() != 0 {
		t.Errorf("expected 0 after timeout, got %d", msg.PendingTotal())
	}
	if msg.PendingByService()["svc-a"] != 0 {
		t.Errorf("expected 0 per-service after timeout, got %d", msg.PendingByService()["svc-a"])
	}
}

func TestStage_Pending_CapacityRestoredOnCancel(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 3, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")

	req := &MessageEnvelope{
		MessageID: "m1", Source: "svc-a", Destination: "svc-b",
		Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(ctx, req)
		done <- err
	}()

	waitFor(t, func() bool { return msg.PendingTotal() == 1 }, time.Second, "request pending")
	cancel()
	select {
	case err := <-done:
		if err != ErrCancelled {
			t.Fatalf("expected ErrCancelled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not return after cancel")
	}
	if msg.PendingTotal() != 0 {
		t.Errorf("expected 0 after cancel, got %d", msg.PendingTotal())
	}
}

func TestStage_Pending_CapacityRestoredOnRoutingFailure(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 3, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	// svc-missing NOT registered.

	req := &MessageEnvelope{
		MessageID: "m1", Source: "svc-a", Destination: "svc-missing",
		Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
	}
	_, err := msg.SendRequest(context.Background(), req)
	if err == nil {
		t.Fatal("expected routing failure")
	}
	if msg.PendingTotal() != 0 {
		t.Errorf("expected 0 after routing failure, got %d", msg.PendingTotal())
	}
	if msg.PendingByService()["svc-a"] != 0 {
		t.Errorf("expected 0 per-service after routing failure, got %d", msg.PendingByService()["svc-a"])
	}
}

func TestStage_Pending_CapacityRestoredOnShutdown(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 3, 0)
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")

	ctx := context.Background()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = msg.SendRequest(ctx, &MessageEnvelope{
			MessageID: "m1", Source: "svc-a", Destination: "svc-b",
			Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
		})
	}()
	waitFor(t, func() bool { return msg.PendingTotal() == 1 }, time.Second, "request pending")

	msg.Shutdown()
	if msg.PendingTotal() != 0 {
		t.Errorf("expected 0 after shutdown, got %d", msg.PendingTotal())
	}
	if msg.PendingByService()["svc-a"] != 0 {
		t.Errorf("expected 0 per-service after shutdown, got %d", msg.PendingByService()["svc-a"])
	}
	<-done

	// Admission attempts after shutdown are rejected with ErrMessagingShutdown.
	_, err := msg.SendRequest(context.Background(), &MessageEnvelope{
		MessageID: "m2", Source: "svc-a", Destination: "svc-b",
		Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
	})
	if err != ErrMessagingShutdown {
		t.Errorf("expected ErrMessagingShutdown, got %v", err)
	}
}

func TestStage_Pending_NoDoubleRelease(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 3, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")

	req := &MessageEnvelope{
		MessageID: "m1", Source: "svc-a", Destination: "svc-b",
		Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(ctx, req)
		done <- err
	}()
	waitFor(t, func() bool { return msg.PendingTotal() == 1 }, time.Second, "request pending")

	// Cancel the SendRequest so the admission is released via the registry.
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not return")
	}

	// Repeat terminal-path calls on the same ID — must be no-ops.
	if msg.pending.Cancel("m1") {
		t.Error("Cancel on completed request must return false")
	}
	if msg.pending.Timeout("m1") {
		t.Error("Timeout on completed request must return false")
	}
	if msg.pending.Complete("m1", &MessageEnvelope{}) {
		t.Error("Complete on completed request must return false")
	}
	if msg.PendingTotal() != 0 {
		t.Errorf("expected 0 after terminal paths, got %d", msg.PendingTotal())
	}
	if msg.PendingByService()["svc-a"] != 0 {
		t.Errorf("expected 0 per-service, got %d", msg.PendingByService()["svc-a"])
	}
}

func TestStage_Pending_PerServiceBucketsIndependent(t *testing.T) {
	const limit = 4
	msg, reg := newTestMessagingWithCap(10, limit, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	// Four destination instances: the four held requests each land on their
	// own generation (mailbox(1)), keeping all admissions stable.
	for _, inst := range []string{"svc-b-001", "svc-b-002", "svc-b-003", "svc-b-004"} {
		registerService(t, reg, "svc-b", inst, "test")
	}
	registerService(t, reg, "svc-c", "svc-c-001", "test")

	// svc-a: 2 pending requests.
	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	doneA := make(chan struct{})
	go func() {
		defer close(doneA)
		_, _ = msg.SendRequest(ctxA, &MessageEnvelope{
			MessageID: "a1", Source: "svc-a", Destination: "svc-b",
			Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
		})
	}()
	waitFor(t, func() bool { return msg.PendingByService()["svc-a"] == 1 }, time.Second, "svc-a admitted 1")
	ctxA2, cancelA2 := context.WithCancel(context.Background())
	defer cancelA2()
	doneA2 := make(chan struct{})
	go func() {
		defer close(doneA2)
		_, _ = msg.SendRequest(ctxA2, &MessageEnvelope{
			MessageID: "a2", Source: "svc-a", Destination: "svc-b",
			Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
		})
	}()
	waitFor(t, func() bool { return msg.PendingByService()["svc-a"] == 2 }, time.Second, "svc-a admitted 2")

	// svc-c: 2 pending requests — independent bucket, shares the global limit.
	ctxC, cancelC := context.WithCancel(context.Background())
	defer cancelC()
	doneC := make(chan struct{})
	go func() {
		defer close(doneC)
		_, _ = msg.SendRequest(ctxC, &MessageEnvelope{
			MessageID: "c1", Source: "svc-c", Destination: "svc-b",
			Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
		})
	}()
	waitFor(t, func() bool { return msg.PendingByService()["svc-c"] == 1 }, time.Second, "svc-c admitted 1")
	ctxC2, cancelC2 := context.WithCancel(context.Background())
	defer cancelC2()
	doneC2 := make(chan struct{})
	go func() {
		defer close(doneC2)
		_, _ = msg.SendRequest(ctxC2, &MessageEnvelope{
			MessageID: "c2", Source: "svc-c", Destination: "svc-b",
			Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
		})
	}()
	waitFor(t, func() bool { return msg.PendingTotal() == 4 }, time.Second, "global 4 pending")
	if msg.PendingByService()["svc-c"] != 2 {
		t.Errorf("expected svc-c bucket 2, got %d", msg.PendingByService()["svc-c"])
	}

	// svc-a's per-service bucket is only 2 (< 4) — its 3rd request is rejected
	// by the GLOBAL limit, not the per-service limit.
	_, err := msg.SendRequest(context.Background(), &MessageEnvelope{
		MessageID: "a3", Source: "svc-a", Destination: "svc-b",
		Type: "request", Method: "test", Timestamp: time.Now().Unix(), Payload: make([]byte, 10),
	})
	if err == nil {
		t.Fatal("expected global admission rejection at 4/4")
	}
	if strings.Contains(err.Error(), "per service") {
		t.Errorf("expected global (not per-service) rejection, got %v", err)
	}

	cancelA()
	cancelA2()
	cancelC()
	cancelC2()
	<-doneA
	<-doneA2
	<-doneC
	<-doneC2
	waitFor(t, func() bool { return msg.PendingTotal() == 0 }, time.Second, "all admissions released")
	if len(msg.PendingByService()) != 0 {
		t.Errorf("expected empty per-service map, got %v", msg.PendingByService())
	}
}
