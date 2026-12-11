package messaging

// OD-1 — SendRequest Response-vs-Done race: deterministic regression tests.
//
// Scenario construction:
//   - Tests A, B, C, D, E, G drive real SendRequest + real DeliverResponse so the
//     production commit path is exercised end to end.
//   - Test A gates the caller deterministically at queue acquisition (the test
//     holds the queue manager mutex), commits the response via the real
//     DeliverResponse path, and only then releases the caller. The buffered
//     response and the closed Done channel are both ready before the caller
//     enters its select, so the race is exercised exactly as the audit
//     described it — the caller must return the committed response regardless
//     of which ready channel the select picks.
//   - Test F races real completion and real cancellation behind a shared barrier
//     and asserts the caller-observable result always matches the committed
//     terminal state, whichever outcome wins.
//
// No test here relies on a scheduler branch outcome, an arbitrary sleep, or a
// polling loop to decide the outcome: every assertion is checked after explicit
// synchronization (barrier close, cancel, real registry events, bounded selects).

import (
	"context"
	"testing"
	"time"
)

type od1SendResult struct {
	resp *MessageEnvelope
	err  error
}

func od1Response(req *MessageEnvelope) *MessageEnvelope {
	return &MessageEnvelope{
		MessageID:   "od1-response",
		TraceID:     req.TraceID,
		ParentID:    req.MessageID,
		Source:      "svc-b",
		Destination: "svc-a",
		Type:        "response",
		Method:      req.Method,
		Timestamp:   time.Now().Unix(),
		Payload:     []byte(`{"ok":true}`),
	}
}

// keepAlive asserts the returned value is consistent with a successful
// completion: a non-nil response with the committed identity and no error.
func assertCommittedResponse(t *testing.T, res od1SendResult, req *MessageEnvelope) {
	t.Helper()
	if res.err != nil {
		t.Fatalf("expected the committed response, got error %v", res.err)
	}
	if res.resp == nil {
		t.Fatal("expected the committed response, got nil")
	}
	if res.resp.ParentID != req.MessageID {
		t.Errorf("expected response parent %s, got %s", req.MessageID, res.resp.ParentID)
	}
	if res.resp.TraceID != req.TraceID {
		t.Errorf("expected response trace %s, got %s", req.TraceID, res.resp.TraceID)
	}
	if res.resp.Source != "svc-b" || res.resp.Destination != "svc-a" {
		t.Errorf("expected swapped source/destination, got %s->%s", res.resp.Source, res.resp.Destination)
	}
}

// A. The response is committed while the caller is blocked at queue acquisition —
//
//	both the buffered response and the closed Done channel are ready before
//	SendRequest enters its select, so both cases are ready when the caller
//	resolves. The caller must return the committed response, never an error.
//
//	This is the deterministic construction that surfaces the race: the caller
//	is gated deterministically (the queue manager mutex is held by the test)
//	while DeliverResponse commits, so the completion and the select are never
//	interleaved by scheduler timing.
func TestOD1_ResponseCommittedWithBothChannelsReady(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")

	req := &MessageEnvelope{
		MessageID:   "od1-a",
		TraceID:     "od1-a-trace",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
		Payload:     make([]byte, 10),
	}

	// Block the caller at queue acquisition: it will proceed once the mutex is
	// released, after the response is committed.
	msg.queues.mu.Lock()

	results := make(chan od1SendResult, 1)
	go func() {
		resp, err := msg.SendRequest(context.Background(), req)
		results <- od1SendResult{resp, err}
	}()

	// The caller is registered but blocked in queue acquisition.
	waitFor(t, func() bool { return msg.pending.Count() == 1 }, time.Second, "request registered")

	// Commit the response while the caller is blocked: the response is buffered
	// and Done is closed, so both channels are ready before the caller proceeds.
	respDelivered := make(chan bool, 1)
	go func() {
		respDelivered <- msg.DeliverResponse(od1Response(req))
	}()
	select {
	case delivered := <-respDelivered:
		if !delivered {
			t.Fatal("DeliverResponse did not commit the response")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("DeliverResponse did not return")
	}
	if got := msg.pending.Count(); got != 0 {
		t.Fatalf("expected 0 pending requests after completion, got %d", got)
	}

	// Release the caller; it enqueues and enters the select with both channels ready.
	msg.queues.mu.Unlock()

	select {
	case res := <-results:
		assertCommittedResponse(t, res, req)
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not resolve after the response was committed")
	}

	waitFor(t, func() bool { return msg.pendingTotal == 0 }, time.Second, "admission released")
}

// B. Cancellation wins: cancellation commits before completion; the caller sees
//
//	the cancellation error; a late response is dropped and cannot turn the
//	terminal outcome into success.
func TestOD1_CancellationWins_LateResponseDropped(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")

	req := &MessageEnvelope{
		MessageID:   "od1-b",
		TraceID:     "od1-b-trace",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
		Payload:     make([]byte, 10),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	results := make(chan od1SendResult, 1)
	go func() {
		resp, err := msg.SendRequest(ctx, req)
		results <- od1SendResult{resp, err}
	}()

	waitFor(t, func() bool { return msg.pending.Count() == 1 }, time.Second, "request registered")
	cancel()

	select {
	case res := <-results:
		if res.err != ErrCancelled {
			t.Fatalf("expected ErrCancelled, got %v", res.err)
		}
		if res.resp != nil {
			t.Fatalf("cancellation must not return a response, got %+v", res.resp)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not resolve after cancellation")
	}

	// A late response must be dropped — the terminal state is already cancelled.
	if msg.DeliverResponse(od1Response(req)) {
		t.Error("late response must not be delivered after cancellation")
	}

	waitFor(t, func() bool { return msg.pendingTotal == 0 }, time.Second, "admission released")
}

// C. Timeout wins: timeout commits before completion; the caller sees the
//
//	timeout error and a late response is dropped.
func TestOD1_TimeoutWins_LateResponseDropped(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")

	req := &MessageEnvelope{
		MessageID:   "od1-c",
		TraceID:     "od1-c-trace",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
		Payload:     make([]byte, 10),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	results := make(chan od1SendResult, 1)
	go func() {
		resp, err := msg.SendRequest(ctx, req)
		results <- od1SendResult{resp, err}
	}()

	waitFor(t, func() bool { return msg.pending.Count() == 1 }, time.Second, "request registered")

	select {
	case res := <-results:
		if res.err != ErrTimeout {
			t.Fatalf("expected ErrTimeout, got %v", res.err)
		}
		if res.resp != nil {
			t.Fatalf("timeout must not return a response, got %+v", res.resp)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not resolve after timeout")
	}

	if msg.DeliverResponse(od1Response(req)) {
		t.Error("late response must not be delivered after timeout")
	}

	waitFor(t, func() bool { return msg.pendingTotal == 0 }, time.Second, "admission released")
}

// D. Instance deregistration wins: deregistration terminates the pending
//
//	request with the existing error; a late response is dropped.
func TestOD1_DeregistrationWins_LateResponseDropped(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")

	req := &MessageEnvelope{
		MessageID:   "od1-d",
		TraceID:     "od1-d-trace",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
		Payload:     make([]byte, 10),
	}

	results := make(chan od1SendResult, 1)
	go func() {
		resp, err := msg.SendRequest(context.Background(), req)
		results <- od1SendResult{resp, err}
	}()

	waitFor(t, func() bool { return msg.pending.Count() == 1 }, time.Second, "request registered")

	msg.HandleInstanceDeregistered("svc-b", "svc-b-001", 0)

	select {
	case res := <-results:
		if res.err != ErrInstanceDeregistered {
			t.Fatalf("expected ErrInstanceDeregistered, got %v", res.err)
		}
		if res.resp != nil {
			t.Fatalf("deregistration must not return a response, got %+v", res.resp)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not resolve after deregistration")
	}

	if msg.DeliverResponse(od1Response(req)) {
		t.Error("late response must not be delivered after deregistration")
	}

	waitFor(t, func() bool { return msg.pendingTotal == 0 }, time.Second, "admission released")
}

// E. Shutdown wins: shutdown terminates the pending request with the existing
//
//	shutdown error; a late response is dropped.
func TestOD1_ShutdownWins_LateResponseDropped(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 0)
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")

	req := &MessageEnvelope{
		MessageID:   "od1-e",
		TraceID:     "od1-e-trace",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
		Payload:     make([]byte, 10),
	}

	results := make(chan od1SendResult, 1)
	go func() {
		resp, err := msg.SendRequest(context.Background(), req)
		results <- od1SendResult{resp, err}
	}()

	waitFor(t, func() bool { return msg.pending.Count() == 1 }, time.Second, "request registered")

	msg.Shutdown()
	defer msg.Shutdown() // idempotent cleanup; already shut down above

	select {
	case res := <-results:
		if res.err != ErrMessagingShutdown {
			t.Fatalf("expected ErrMessagingShutdown, got %v", res.err)
		}
		if res.resp != nil {
			t.Fatalf("shutdown must not return a response, got %+v", res.resp)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not resolve after shutdown")
	}

	if msg.DeliverResponse(od1Response(req)) {
		t.Error("late response must not be delivered after shutdown")
	}

	if msg.pendingTotal != 0 {
		t.Errorf("expected 0 pending after shutdown, got %d", msg.pendingTotal)
	}
}

// F. Concurrent completion and cancellation behind explicit barriers: exactly
//
//	one terminal outcome wins, and the caller-observable result always matches
//	the committed terminal state (via the DeliverResponse return value).
func TestOD1_ConcurrentCompletionAndCancellation(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 0)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")

	req := &MessageEnvelope{
		MessageID:   "od1-f",
		TraceID:     "od1-f-trace",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
		Payload:     make([]byte, 10),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	barrier := make(chan struct{})
	results := make(chan od1SendResult, 1)
	respDelivered := make(chan bool, 1)

	go func() {
		resp, err := msg.SendRequest(ctx, req)
		results <- od1SendResult{resp, err}
	}()

	// Both racers block on the barrier; closing it releases both together so
	// the completion and the cancellation are concurrent, not sequential.
	go func() {
		<-barrier
		respDelivered <- msg.DeliverResponse(od1Response(req))
	}()
	go func() {
		<-barrier
		cancel()
	}()

	waitFor(t, func() bool { return msg.pending.Count() == 1 }, time.Second, "request registered")
	close(barrier)

	var res od1SendResult
	select {
	case res = <-results:
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not resolve after the race")
	}
	var delivered bool
	select {
	case delivered = <-respDelivered:
	case <-time.After(2 * time.Second):
		t.Fatal("DeliverResponse did not return")
	}

	// Either completion wins (response returned, delivery returned true) or
	// cancellation wins (no response, error ErrCancelled, delivery returned
	// false). Anything else means the terminal outcome was overwritten or the
	// result is fabricated.
	if delivered {
		assertCommittedResponse(t, res, req)
	} else {
		if res.resp != nil {
			t.Fatalf("cancellation must not return a response, got %+v", res.resp)
		}
		if res.err != ErrCancelled {
			t.Fatalf("cancellation must surface ErrCancelled, got %v", res.err)
		}
	}

	waitFor(t, func() bool { return msg.pendingTotal == 0 }, time.Second, "admission released")
}

// G. Admission and memory ownership regression — success path: after a
//
//	successful completion the memory stays retained by the queue entry (no
//	premature release) while the admission is released exactly once.
func TestOD1_SuccessPathMemoryRetainedOwnershipEndsOnDequeue(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 5000)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")

	req := &MessageEnvelope{
		MessageID:   "od1-g1",
		TraceID:     "od1-g1-trace",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
		Payload:     make([]byte, 1000),
	}

	results := make(chan od1SendResult, 1)
	go func() {
		resp, err := msg.SendRequest(context.Background(), req)
		results <- od1SendResult{resp, err}
	}()

	waitFor(t, func() bool { return msg.pending.Count() == 1 }, time.Second, "request registered")

	if !msg.DeliverResponse(od1Response(req)) {
		t.Fatal("expected DeliverResponse to commit the response")
	}

	select {
	case res := <-results:
		assertCommittedResponse(t, res, req)
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not resolve after the response was committed")
	}

	// Admission released, memory retained by the queue entry.
	waitFor(t, func() bool { return msg.pendingTotal == 0 }, time.Second, "admission released")
	if got := msg.memoryTracker.CurrentUsage(); got != 1000 {
		t.Fatalf("expected 1000 retained by the queue entry after completion, got %d", got)
	}

	// Ownership ends exactly once on dequeue.
	if _, err := msg.PollDirect(context.Background(), "svc-b", "svc-b-001", 200*time.Millisecond); err != nil {
		t.Fatalf("expected queued message to be drained, got %v", err)
	}
	if got := msg.memoryTracker.CurrentUsage(); got != 0 {
		t.Fatalf("expected 0 usage after dequeue, got %d", got)
	}
}

// G. Admission and memory ownership regression — cancellation path: the memory
//
//	reservation is NOT released on cancellation; the queue entry keeps it until
//	dequeue. No admission leak.
func TestOD1_CancellationPathMemoryRetainedOwnershipEndsOnDequeue(t *testing.T) {
	msg, reg := newTestMessagingWithCap(10, 0, 5000)
	defer msg.Shutdown()
	reg.Start()
	defer reg.Stop()
	registerService(t, reg, "svc-a", "svc-a-001", "test")
	registerService(t, reg, "svc-b", "svc-b-001", "test")

	req := &MessageEnvelope{
		MessageID:   "od1-g2",
		TraceID:     "od1-g2-trace",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "test",
		Timestamp:   time.Now().Unix(),
		Payload:     make([]byte, 1000),
	}

	ctx, cancel := context.WithCancel(context.Background())
	results := make(chan od1SendResult, 1)
	go func() {
		resp, err := msg.SendRequest(ctx, req)
		results <- od1SendResult{resp, err}
	}()

	waitFor(t, func() bool { return msg.pending.Count() == 1 }, time.Second, "request registered")
	cancel()

	select {
	case res := <-results:
		if res.err != ErrCancelled {
			t.Fatalf("expected ErrCancelled, got %v", res.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not resolve after cancellation")
	}

	// Admission released, memory still retained by the queue entry.
	waitFor(t, func() bool { return msg.pendingTotal == 0 }, time.Second, "admission released")
	if got := msg.memoryTracker.CurrentUsage(); got != 1000 {
		t.Fatalf("expected 1000 retained by the queue entry after cancellation, got %d", got)
	}

	if _, err := msg.PollDirect(context.Background(), "svc-b", "svc-b-001", 200*time.Millisecond); err != nil {
		t.Fatalf("expected queued message to be drained, got %v", err)
	}
	if got := msg.memoryTracker.CurrentUsage(); got != 0 {
		t.Fatalf("expected 0 usage after dequeue, got %d", got)
	}
}
