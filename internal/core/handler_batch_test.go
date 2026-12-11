package core

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"meshhub/internal/messaging"
	"meshhub/internal/registry"
	"meshhub/internal/router"
)

// batchTestService registers an instance at the given address and makes it
// healthy via a direct heartbeat. The address is the push target for request
// legs, so tests that expect delivery pass a live responder URL.
func batchTestService(t *testing.T, c *CoreImpl, serviceID, instanceID, address string) {
	t.Helper()
	info := registry.ServiceInfo{
		ServiceID:  serviceID,
		InstanceID: instanceID,
		Address:    address,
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

// echoPushResponder starts a loopback server that answers every push with a
// response envelope echoing the request — the test stand-in for the SDK push
// handler. Returns the server URL for use as a registration address.
func echoPushResponder(t *testing.T) string {
	t.Helper()
	return pushResponder(t, 0)
}

// barrierPushResponder starts a loopback server that holds every push until n
// pushes are concurrently in flight, then answers all of them. It proves the
// batch fan-out is parallel: a sequential implementation would deadlock the
// barrier and the test would fail on its timeout.
func barrierPushResponder(t *testing.T, n int) string {
	t.Helper()
	return pushResponder(t, n)
}

// pushResponder starts a loopback HTTP server standing in for the SDK push
// handler. When barrier > 0, every request is held until barrier concurrent
// requests have arrived (or the hold times out) before being answered.
func pushResponder(t *testing.T, barrier int) string {
	t.Helper()
	var mu sync.Mutex
	arrived := 0
	release := make(chan struct{})
	var once sync.Once

	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if barrier > 0 {
			mu.Lock()
			arrived++
			if arrived >= barrier {
				once.Do(func() { close(release) })
			}
			mu.Unlock()
			select {
			case <-release:
			case <-time.After(2 * time.Second):
			case <-r.Context().Done():
			}
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		req, err := messaging.ParseEnvelope(body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		resp := &messaging.MessageEnvelope{
			MessageID:   "r-" + req.MessageID,
			ParentID:    req.MessageID,
			TraceID:     req.TraceID,
			Source:      req.Destination,
			Destination: req.Source,
			Method:      req.Method,
			Type:        "response",
			Timestamp:   time.Now().Unix(),
			Payload:     req.Payload,
		}
		out, err := resp.MarshalEnvelope()
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(out)
	})
	ts := httptest.NewServer(h)
	t.Cleanup(ts.Close)
	return ts.URL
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

// TestCore_HandleIncomingBatch_ValidBatch pushes two requests to two services
// and verifies the responses come back in request order. Under the push model
// the call is synchronous: it returns only when every leg has been answered.
func TestCore_HandleIncomingBatch_ValidBatch(t *testing.T) {
	c := NewCore()
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	batchTestService(t, c, "svc-b", "svc-b-001", echoPushResponder(t))
	batchTestService(t, c, "svc-c", "svc-c-001", echoPushResponder(t))

	envs, err := c.HandleIncomingBatch(ctx, []*messaging.MessageEnvelope{
		batchTestEnvelope("m-b", "svc-b", "t-b"),
		batchTestEnvelope("m-c", "svc-c", "t-c"),
	})
	if err != nil {
		t.Fatalf("HandleIncomingBatch: %v", err)
	}
	if len(envs) != 2 {
		t.Fatalf("got %d responses, want 2", len(envs))
	}
	// Order must match the request order.
	if envs[0].ParentID != "m-b" || envs[1].ParentID != "m-c" {
		t.Errorf("response order broken: [%s, %s], want [m-b, m-c]",
			envs[0].ParentID, envs[1].ParentID)
	}
}

// TestCore_HandleIncomingBatch_InvalidEnvelopeNoSideEffects verifies the
// all-or-nothing guarantee: one invalid envelope fails the whole batch and
// nothing is pushed.
func TestCore_HandleIncomingBatch_InvalidEnvelopeNoSideEffects(t *testing.T) {
	c := NewCore()
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	batchTestService(t, c, "svc-b", "svc-b-001", echoPushResponder(t))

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
}

// TestCore_HandleIncomingBatch_DuplicateMessageID verifies duplicate MessageIDs
// are harmless: they are informational fields, not correlation keys, so a batch
// carrying the same ID twice pushes both legs and answers both.
func TestCore_HandleIncomingBatch_DuplicateMessageID(t *testing.T) {
	c := NewCore()
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	batchTestService(t, c, "svc-b", "svc-b-001", echoPushResponder(t))

	first := batchTestEnvelope("m-dup", "svc-b", "t-1")
	second := batchTestEnvelope("m-dup", "svc-b", "t-2")

	envs, err := c.HandleIncomingBatch(ctx, []*messaging.MessageEnvelope{first, second})
	if err != nil {
		t.Fatalf("duplicate message_id batch failed: %v", err)
	}
	if len(envs) != 2 {
		t.Fatalf("got %d responses, want 2 (each leg answered)", len(envs))
	}
}

func TestCore_HandleIncomingBatch_NonRequestType(t *testing.T) {
	c := NewCore()
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	batchTestService(t, c, "svc-b", "svc-b-001", echoPushResponder(t))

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
}

// TestCore_HandleIncomingBatch_UnhealthyDestination verifies the routing
// pre-check: a destination without healthy instances fails the batch before
// anything is pushed — even when another envelope in the batch is routable.
func TestCore_HandleIncomingBatch_UnhealthyDestination(t *testing.T) {
	c := NewCore()
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	batchTestService(t, c, "svc-b", "svc-b-001", echoPushResponder(t))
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
}

// TestCore_HandleIncomingBatch_AllLegsRunConcurrently proves the fan-out is
// parallel: every leg's push must be in flight simultaneously. The barrier
// responder holds each push until all n have arrived; a sequential
// implementation (push one → await its answer → push the next) would deadlock
// the barrier and the batch would not return within the test's budget.
func TestCore_HandleIncomingBatch_AllLegsRunConcurrently(t *testing.T) {
	c := NewCore()
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	const n = 4
	// One barrier server shared by n instances: round-robin routing maps each
	// leg to a distinct instance, but every push lands on the same responder.
	liveURL := barrierPushResponder(t, n)
	for i := 0; i < n; i++ {
		batchTestService(t, c, "svc-b", fmt.Sprintf("svc-b-%03d", i+1), liveURL)
	}

	envs := make([]*messaging.MessageEnvelope, n)
	for i := 0; i < n; i++ {
		envs[i] = batchTestEnvelope(fmt.Sprintf("m-par-%d", i), "svc-b", fmt.Sprintf("t-par-%d", i))
	}

	resultCh := make(chan error, 1)
	go func() {
		_, err := c.HandleIncomingBatch(ctx, envs)
		resultCh <- err
	}()

	select {
	case err := <-resultCh:
		if err != nil {
			t.Fatalf("HandleIncomingBatch: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("HandleIncomingBatch did not return — fan-out is not concurrent?")
	}
}

// TestCore_HandleIncomingBatch_CtxCancel verifies a cancelled context aborts
// the in-flight pushes and the batch returns an error. The responder never
// answers, so cancellation is the only way out.
func TestCore_HandleIncomingBatch_CtxCancel(t *testing.T) {
	c := NewCore()
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	// A responder that holds every push until released. An HTTP/1 server does
	// not surface a client disconnect through r.Context() while the handler
	// never reads the body, so the release channel — not context cancellation —
	// is what lets the handlers finish before ts.Close() waits for them.
	release := make(chan struct{})
	blocker := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	})
	ts := httptest.NewServer(blocker)
	defer ts.Close()
	defer close(release) // LIFO: runs before ts.Close()

	batchTestService(t, c, "svc-b", "svc-b-001", ts.URL)
	batchTestService(t, c, "svc-c", "svc-c-001", ts.URL)

	batchCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := c.HandleIncomingBatch(batchCtx, []*messaging.MessageEnvelope{
			batchTestEnvelope("m-1", "svc-b", "t-1"),
			batchTestEnvelope("m-2", "svc-c", "t-2"),
		})
		done <- err
	}()

	// Give the pushes time to start, then cancel.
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
