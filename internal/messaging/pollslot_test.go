package messaging

import (
	"context"
	"errors"
	"testing"
	"time"

	"meshhub/internal/router"
)

// Tests for the direct-handoff request path: the poll slot mailbox(1), the
// destination_busy backpressure rejection, the budget ownership of a
// handoff, the seal on deregistration/shutdown, and the request/event
// multiplexing inside a single poll.

// TestPollSlot_BusyRejectionAndMailboxHandoff pins the core mailbox(1)
// contract: one outstanding request per destination generation; a second
// concurrent request is rejected busy (its reservation rolled back, no
// pending slot held); the poller take releases the budget reference; and a
// freed mailbox accepts the next handoff.
func TestPollSlot_BusyRejectionAndMailboxHandoff(t *testing.T) {
	msg, reg := newTestMessagingWithBudget(0, 1024)
	defer msg.Shutdown()
	batchTestRoute(t, reg, "svc-b-001")

	// Request #1: handoff succeeds; the sender blocks waiting for a response.
	done1 := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(context.Background(), batchTestRequest("m-1", "svc-a"))
		done1 <- err
	}()
	time.Sleep(100 * time.Millisecond) // let the handoff land

	// Request #2 to the same destination: the mailbox is occupied → rejected
	// busy (backpressure, never buffering). The short deadline turns a broken
	// mailbox into a loud failure instead of a hang.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel2()
	_, err2 := msg.SendRequest(ctx2, batchTestRequest("m-2", "svc-a"))
	if !errors.Is(err2, ErrDestinationBusy) {
		t.Fatalf("expected ErrDestinationBusy for the second concurrent request, got %v", err2)
	}

	// The busy rejection rolled back its own reservation and holds no pending
	// slot: only the blocked #1 remains (payload {"x":1} = 7 bytes).
	if got := msg.PendingTotal(); got != 1 {
		t.Fatalf("PendingTotal = %d, want 1", got)
	}
	if got := msg.memoryTracker.CurrentUsage(); got != 7 {
		t.Fatalf("CurrentUsage = %d, want 7 (only #1's reference)", got)
	}

	// Polling takes #1 from the mailbox and releases its budget reference.
	polled, err := msg.PollDirect(context.Background(), "svc-b", "svc-b-001", time.Second)
	if err != nil || polled == nil || polled.MessageID != "m-1" {
		t.Fatalf("poll failed: err=%v msg=%v", err, polled)
	}
	if got := msg.memoryTracker.CurrentUsage(); got != 0 {
		t.Fatalf("CurrentUsage = %d, want 0 after the handoff take", got)
	}

	// With the mailbox free, the next request hands off again.
	done3 := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(context.Background(), batchTestRequest("m-3", "svc-a"))
		done3 <- err
	}()
	time.Sleep(100 * time.Millisecond)
	polled3, err := msg.PollDirect(context.Background(), "svc-b", "svc-b-001", time.Second)
	if err != nil || polled3 == nil || polled3.MessageID != "m-3" {
		t.Fatalf("poll after take failed: err=%v msg=%v", err, polled3)
	}

	// Release both senders.
	if !msg.DeliverResponse(batchTestResponse(polled)) {
		t.Fatal("failed to deliver response for m-1")
	}
	if err := <-done1; err != nil {
		t.Fatalf("m-1 sender failed: %v", err)
	}
	if !msg.DeliverResponse(batchTestResponse(polled3)) {
		t.Fatal("failed to deliver response for m-3")
	}
	if err := <-done3; err != nil {
		t.Fatalf("m-3 sender failed: %v", err)
	}
}

// TestPollSlot_SealReleasesMailboxAndWakesPollers pins the seal semantics:
// deregistration drains the mailbox (releasing the budget reference of the
// request waiting in it), wakes parked pollers immediately (parity with the
// old removed-queue behavior), and releases blocked senders with
// ErrInstanceDeregistered.
func TestPollSlot_SealReleasesMailboxAndWakesPollers(t *testing.T) {
	msg, reg := newTestMessagingWithBudget(0, 1024)
	defer msg.Shutdown()
	batchTestRoute(t, reg, "svc-b-001")

	// Phase 1: a handed-off request nobody polls — the mailbox holds it and
	// its budget reference until the seal.
	done := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(context.Background(), batchTestRequest("m-seal", "svc-a"))
		done <- err
	}()
	time.Sleep(100 * time.Millisecond)
	if got := msg.memoryTracker.CurrentUsage(); got != 7 {
		t.Fatalf("CurrentUsage = %d, want 7 (mailbox holds the reference)", got)
	}

	// Deregister: the seal releases the mailbox reference and wakes the
	// blocked sender.
	reg.Deregister("svc-b", "svc-b-001", 0)
	msg.HandleInstanceDeregistered("svc-b", "svc-b-001", 0)

	if got := msg.memoryTracker.CurrentUsage(); got != 0 {
		t.Fatalf("CurrentUsage = %d, want 0 (seal released the mailbox reference)", got)
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrInstanceDeregistered) {
			t.Errorf("expected ErrInstanceDeregistered for the blocked sender, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sender did not complete after deregistration")
	}

	// Phase 2: a parked poller (empty mailbox, generous timeout) must wake
	// immediately when the next registration is sealed.
	batchTestRoute(t, reg, "svc-b-001") // re-register → generation 2
	pollDone := make(chan error, 1)
	go func() {
		_, err := msg.PollDirect(context.Background(), "svc-b", "svc-b-001", 5*time.Second)
		pollDone <- err
	}()
	time.Sleep(100 * time.Millisecond) // let the poller park

	reg.Deregister("svc-b", "svc-b-001", 0)
	msg.HandleInstanceDeregistered("svc-b", "svc-b-001", 0)

	select {
	case err := <-pollDone:
		var de *DeliveryError
		if !errors.As(err, &de) || de.Code != "timeout" {
			t.Errorf("expected the sealed poll to surface as a timeout, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("parked poller was not woken by the slot seal")
	}
}

// TestPollSlot_MultiplexesRequestsAndEvents proves a single poll serves both
// wake sources: the request mailbox (checked first — requests are
// latency-sensitive) and the event queue (pub/sub keeps the queue mechanism).
func TestPollSlot_MultiplexesRequestsAndEvents(t *testing.T) {
	msg, reg := newTestMessagingWithBudget(0, 1024)
	defer msg.Shutdown()
	route := batchTestRoute(t, reg, "svc-b-001")

	// An event travels through the event queue (direct injection).
	event := &MessageEnvelope{
		MessageID: "evt-1", TraceID: "t-evt", Source: "svc-a", Destination: "svc-b",
		Type: "event", Topic: "topic", Timestamp: time.Now().Unix(), Payload: []byte(`{}`),
	}
	if err := msg.EnqueueDirect("svc-b", "svc-b-001", route.Generation, event); err != nil {
		t.Fatalf("EnqueueDirect: %v", err)
	}

	// A request travels through the mailbox.
	done := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(context.Background(), batchTestRequest("m-mux", "svc-a"))
		done <- err
	}()
	time.Sleep(100 * time.Millisecond)

	// First poll takes the request (mailbox precedence), second the event.
	first, err := msg.PollDirect(context.Background(), "svc-b", "svc-b-001", time.Second)
	if err != nil || first == nil || first.MessageID != "m-mux" {
		t.Fatalf("expected the request first, got err=%v msg=%v", err, first)
	}
	second, err := msg.PollDirect(context.Background(), "svc-b", "svc-b-001", time.Second)
	if err != nil || second == nil || second.MessageID != "evt-1" {
		t.Fatalf("expected the event second, got err=%v msg=%v", err, second)
	}

	if !msg.DeliverResponse(batchTestResponse(first)) {
		t.Fatal("failed to deliver response for m-mux")
	}
	if err := <-done; err != nil {
		t.Fatalf("m-mux sender failed: %v", err)
	}
}

// TestSendRequestBatch_SameDestinationBusy pins the batch backpressure
// contract: a batch parallelizes across distinct destinations, never against
// a single destination's mailbox — the losing leg fails with
// ErrDestinationBusy and cancels the batch. The already handed-off sibling
// stays in the mailbox holding its budget reference (bounded orphan: at most
// one request per destination), released by the seal at shutdown.
func TestSendRequestBatch_SameDestinationBusy(t *testing.T) {
	msg, reg := newTestMessagingWithBudget(0, 1024)
	defer msg.Shutdown()
	route := batchTestRoute(t, reg, "svc-b-001")

	msgs := []*MessageEnvelope{batchTestRequest("m-1", "svc-a"), batchTestRequest("m-2", "svc-a")}
	routes := []*router.RouteResult{route, route}

	_, err := msg.SendRequestBatch(context.Background(), msgs, routes)
	if !errors.Is(err, ErrDestinationBusy) {
		t.Fatalf("expected ErrDestinationBusy, got %v", err)
	}
	if got := msg.PendingTotal(); got != 0 {
		t.Fatalf("PendingTotal = %d, want 0", got)
	}
	if got := msg.memoryTracker.CurrentUsage(); got != 7 {
		t.Fatalf("CurrentUsage = %d, want 7 (the mailbox orphan holds its reference)", got)
	}

	msg.Shutdown()
	if got := msg.memoryTracker.CurrentUsage(); got != 0 {
		t.Fatalf("CurrentUsage = %d after shutdown, want 0 (seal released the orphan)", got)
	}
}
