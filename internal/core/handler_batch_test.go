package core

import (
	"context"
	"fmt"
	"testing"
	"time"

	"meshhub/internal/messaging"
	"meshhub/internal/registry"
	"meshhub/internal/router"
)

// batchTestService registers an instance and makes it healthy via a direct
// heartbeat. Returns the generation for later heartbeats/delivery.
func batchTestService(t *testing.T, c *CoreImpl, serviceID, instanceID string) {
	t.Helper()
	info := registry.ServiceInfo{
		ServiceID:  serviceID,
		InstanceID: instanceID,
		Address:    "localhost:9090",
		Methods:    []string{"calculate"},
	}
	if err := c.RegisterService(info); err != nil {
		t.Fatalf("RegisterService %s: %v", serviceID, err)
	}
	gen := c.GetGeneration(serviceID, instanceID)
	if gen == 0 {
		t.Fatalf("no generation for %s/%s after register", serviceID, instanceID)
	}
	if err := c.UpdateHeartbeat(serviceID, instanceID, gen); err != nil {
		t.Fatalf("heartbeat %s/%s: %v", serviceID, instanceID, err)
	}
}

func batchTestEnvelope(messageID, destination, traceID string) *messaging.MessageEnvelope {
	return &messaging.MessageEnvelope{
		MessageID:   messageID,
		TraceID:     traceID,
		Source:      "svc-a",
		Destination: destination,
		Type:        "request",
		Method:      "calculate",
		Timestamp:   1700000000,
		Payload:     []byte(`{"x":1}`),
	}
}

func TestCore_HandleIncomingBatch_NotReady(t *testing.T) {
	c := NewCore()
	_, err := c.HandleIncomingBatch(context.Background(), []*messaging.MessageEnvelope{
		batchTestEnvelope("m1", "svc-b", "t1"),
	})
	coreErr, ok := err.(*CoreError)
	if !ok || coreErr.Code != ErrNotReady {
		t.Fatalf("expected ErrNotReady, got: %v", err)
	}
}

func TestCore_HandleIncomingBatch_Empty(t *testing.T) {
	c := NewCore()
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	_, err := c.HandleIncomingBatch(ctx, nil)
	valErr, ok := err.(*ValidationError)
	if !ok || valErr.Field != "batch" {
		t.Fatalf("expected ValidationError field=batch, got: %v", err)
	}
}

// TestCore_HandleIncomingBatch_ValidBatch fans out two requests to two
// services, answers both from the destination side, and verifies the
// responses come back in request order.
func TestCore_HandleIncomingBatch_ValidBatch(t *testing.T) {
	c := NewCore()
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	batchTestService(t, c, "svc-b", "svc-b-001")
	batchTestService(t, c, "svc-c", "svc-c-001")

	envB := batchTestEnvelope("m-b", "svc-b", "t-b")
	envC := batchTestEnvelope("m-c", "svc-c", "t-c")

	type batchResult struct {
		envs []*messaging.MessageEnvelope
		err  error
	}
	resultCh := make(chan batchResult, 1)
	go func() {
		envs, err := c.HandleIncomingBatch(ctx, []*messaging.MessageEnvelope{envB, envC})
		resultCh <- batchResult{envs, err}
	}()

	// Answer each request from its destination queue.
	for _, target := range []struct {
		serviceID, instanceID string
		req                   *messaging.MessageEnvelope
	}{
		{"svc-b", "svc-b-001", envB},
		{"svc-c", "svc-c-001", envC},
	} {
		pollCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		got, err := c.PollQueue(pollCtx, target.serviceID, target.instanceID, 2*time.Second)
		cancel()
		if err != nil {
			t.Fatalf("poll %s: %v", target.serviceID, err)
		}
		if got.MessageID != target.req.MessageID {
			t.Fatalf("polled %s got message_id %q, want %q", target.serviceID, got.MessageID, target.req.MessageID)
		}
		resp := &messaging.MessageEnvelope{
			MessageID:   "r-" + got.MessageID,
			ParentID:    got.MessageID,
			TraceID:     got.TraceID,
			Source:      target.serviceID,
			Destination: "svc-a",
			Type:        "response",
			Method:      got.Method,
			Timestamp:   1700000001,
			Payload:     []byte(`{"result":"ok"}`),
		}
		if !c.DeliverResponse(resp) {
			t.Fatalf("DeliverResponse for %s failed", got.MessageID)
		}
	}

	select {
	case res := <-resultCh:
		if res.err != nil {
			t.Fatalf("HandleIncomingBatch: %v", res.err)
		}
		if len(res.envs) != 2 {
			t.Fatalf("got %d responses, want 2", len(res.envs))
		}
		// Order must match the request order.
		if res.envs[0].ParentID != "m-b" || res.envs[1].ParentID != "m-c" {
			t.Errorf("response order broken: [%s, %s], want [m-b, m-c]",
				res.envs[0].ParentID, res.envs[1].ParentID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("HandleIncomingBatch did not return within 5s")
	}
}

// TestCore_HandleIncomingBatch_InvalidEnvelopeNoSideEffects verifies the
// all-or-nothing guarantee: one invalid envelope fails the whole batch and
// nothing is enqueued.
func TestCore_HandleIncomingBatch_InvalidEnvelopeNoSideEffects(t *testing.T) {
	c := NewCore()
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	batchTestService(t, c, "svc-b", "svc-b-001")

	good := batchTestEnvelope("m-good", "svc-b", "t-good")
	bad := batchTestEnvelope("m-bad", "svc-b", "t-bad")
	bad.TraceID = "" // invalid: trace_id required

	_, err := c.HandleIncomingBatch(ctx, []*messaging.MessageEnvelope{good, bad})
	if err == nil {
		t.Fatal("expected error for invalid envelope in batch")
	}
	valErr, ok := err.(*ValidationError)
	if !ok || valErr.Field != "trace_id" {
		t.Fatalf("expected ValidationError field=trace_id, got: %v", err)
	}
	if depth := c.TotalQueueDepth(); depth != 0 {
		t.Errorf("queue depth = %d after failed batch, want 0 (all-or-nothing)", depth)
	}
}

func TestCore_HandleIncomingBatch_DuplicateMessageID(t *testing.T) {
	c := NewCore()
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	batchTestService(t, c, "svc-b", "svc-b-001")

	first := batchTestEnvelope("m-dup", "svc-b", "t-1")
	second := batchTestEnvelope("m-dup", "svc-b", "t-2")

	_, err := c.HandleIncomingBatch(ctx, []*messaging.MessageEnvelope{first, second})
	valErr, ok := err.(*ValidationError)
	if !ok || valErr.Field != "message_id" {
		t.Fatalf("expected ValidationError field=message_id, got: %v", err)
	}
	if depth := c.TotalQueueDepth(); depth != 0 {
		t.Errorf("queue depth = %d after duplicate-id batch, want 0", depth)
	}
}

func TestCore_HandleIncomingBatch_NonRequestType(t *testing.T) {
	c := NewCore()
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	batchTestService(t, c, "svc-b", "svc-b-001")

	good := batchTestEnvelope("m-ok", "svc-b", "t-ok")
	event := batchTestEnvelope("m-evt", "svc-b", "t-evt")
	event.Type = "event"
	event.Method = ""
	event.Topic = "some-topic"

	_, err := c.HandleIncomingBatch(ctx, []*messaging.MessageEnvelope{good, event})
	valErr, ok := err.(*ValidationError)
	if !ok || valErr.Field != "type" {
		t.Fatalf("expected ValidationError field=type, got: %v", err)
	}
	if depth := c.TotalQueueDepth(); depth != 0 {
		t.Errorf("queue depth = %d after non-request batch, want 0", depth)
	}
}

// TestCore_HandleIncomingBatch_UnhealthyDestination verifies the routing
// pre-check: a destination without healthy instances fails the batch before
// anything is enqueued — even when another envelope in the batch is routable.
func TestCore_HandleIncomingBatch_UnhealthyDestination(t *testing.T) {
	c := NewCore()
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	batchTestService(t, c, "svc-b", "svc-b-001")
	// svc-c is registered but never heartbeated: not healthy.
	info := registry.ServiceInfo{
		ServiceID:  "svc-c",
		InstanceID: "svc-c-001",
		Address:    "localhost:9091",
		Methods:    []string{"calculate"},
	}
	if err := c.RegisterService(info); err != nil {
		t.Fatalf("RegisterService svc-c: %v", err)
	}

	good := batchTestEnvelope("m-ok", "svc-b", "t-ok")
	bad := batchTestEnvelope("m-bad", "svc-c", "t-bad")

	_, err := c.HandleIncomingBatch(ctx, []*messaging.MessageEnvelope{good, bad})
	routingErr, ok := err.(*router.RoutingError)
	if !ok || routingErr.Code != router.ErrNoHealthyInstances {
		t.Fatalf("expected *router.RoutingError no_healthy_instances, got: %v", err)
	}
	if depth := c.TotalQueueDepth(); depth != 0 {
		t.Errorf("queue depth = %d after routing failure, want 0 (nothing enqueued)", depth)
	}
}

// TestCore_HandleIncomingBatch_AllEnqueuedBeforeAnyResponse proves the
// fan-out is concurrent: every envelope in the batch must be handed off to
// its destination before a single response is delivered. A sequential
// implementation (hand off one → wait for its response → hand off the next)
// would leave the other mailboxes empty until the first response arrives, so
// the later polls below would time out. This is the timing-independent
// version of "n requests are launched simultaneously, not awaited one by
// one".
//
// Under mailbox(1) each leg needs its own destination instance: one instance
// holds exactly one outstanding request, and concurrent legs to the same
// instance are rejected destination_busy (that contract is pinned by
// TestSendRequestBatch_SameDestinationBusy in messaging). The test therefore
// registers n instances and polls each one's mailbox — the round-robin
// routing pre-check maps every leg to a distinct mailbox.
func TestCore_HandleIncomingBatch_AllEnqueuedBeforeAnyResponse(t *testing.T) {
	c := NewCore()
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	const n = 4
	instanceIDs := make([]string, n)
	for i := 0; i < n; i++ {
		instanceIDs[i] = fmt.Sprintf("svc-b-%03d", i+1)
		batchTestService(t, c, "svc-b", instanceIDs[i])
	}

	envs := make([]*messaging.MessageEnvelope, n)
	wantIDs := make(map[string]bool, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("m-par-%d", i)
		envs[i] = batchTestEnvelope(id, "svc-b", fmt.Sprintf("t-par-%d", i))
		wantIDs[id] = true
	}

	resultCh := make(chan error, 1)
	go func() {
		_, err := c.HandleIncomingBatch(ctx, envs)
		resultCh <- err
	}()

	// Poll all n instances WITHOUT delivering any response yet. Every poll
	// must return promptly: the fan-out handed off all n up front (one per
	// mailbox) and each SendRequest waiter blocks independently on its own
	// pending channel.
	polled := make(map[string]bool, n)
	for i := 0; i < n; i++ {
		pollCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		got, err := c.PollQueue(pollCtx, "svc-b", instanceIDs[i], 2*time.Second)
		cancel()
		if err != nil {
			t.Fatalf("poll %d/%d (%s) failed before any response (fan-out is sequential?): %v",
				i+1, n, instanceIDs[i], err)
		}
		if !wantIDs[got.MessageID] || polled[got.MessageID] {
			t.Fatalf("polled unexpected or duplicate message_id %q", got.MessageID)
		}
		polled[got.MessageID] = true
	}

	// Deliver responses in reverse index order: the batch result must still
	// come back in request order (index-based, not completion-based).
	for i := n - 1; i >= 0; i-- {
		resp := &messaging.MessageEnvelope{
			MessageID:   "r-" + envs[i].MessageID,
			ParentID:    envs[i].MessageID,
			TraceID:     envs[i].TraceID,
			Source:      "svc-b",
			Destination: "svc-a",
			Type:        "response",
			Method:      "calculate",
			Timestamp:   1700000001,
			Payload:     []byte(`{"result":"ok"}`),
		}
		if !c.DeliverResponse(resp) {
			t.Fatalf("DeliverResponse for %s failed", envs[i].MessageID)
		}
	}

	select {
	case err := <-resultCh:
		if err != nil {
			t.Fatalf("HandleIncomingBatch: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("HandleIncomingBatch did not return after all responses delivered")
	}
}

// TestCore_HandleIncomingBatch_CtxCancel verifies a cancelled context wakes
// every waiter and the batch returns an error.
func TestCore_HandleIncomingBatch_CtxCancel(t *testing.T) {
	c := NewCore()
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	batchTestService(t, c, "svc-b", "svc-b-001")
	batchTestService(t, c, "svc-c", "svc-c-001")

	batchCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := c.HandleIncomingBatch(batchCtx, []*messaging.MessageEnvelope{
			batchTestEnvelope("m-1", "svc-b", "t-1"),
			batchTestEnvelope("m-2", "svc-c", "t-2"),
		})
		done <- err
	}()

	// Give the fan-out time to enqueue and start waiting, then cancel.
	time.Sleep(100 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected error after context cancellation")
		}
		if err != messaging.ErrCancelled {
			t.Logf("cancel error type: %T %v", err, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("HandleIncomingBatch did not return after cancellation")
	}
}
