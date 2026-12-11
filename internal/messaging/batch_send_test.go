package messaging

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"meshhub/internal/registry"
	"meshhub/internal/router"
)

// batchTestRoute registers a heartbeated svc-b instance and returns a route
// bound to its current registration generation — the identity the batch leg
// path delivers against. Each call registers a DISTINCT instance (callers
// pass the instance ID): under mailbox(1) semantics every destination
// generation holds at most one outstanding request, so concurrent legs must
// target distinct instances.
func batchTestRoute(t *testing.T, reg *registry.RegistryImpl, instanceID string) *router.RouteResult {
	t.Helper()
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc-b", InstanceID: instanceID, Address: "localhost:8082", Methods: []string{"test"},
	})
	reg.UpdateHeartbeat("svc-b", instanceID, time.Now())
	gen := reg.GetGeneration("svc-b", instanceID)
	if gen == 0 {
		t.Fatal("expected non-zero generation after registration")
	}
	return &router.RouteResult{ServiceID: "svc-b", InstanceID: instanceID, Generation: gen}
}

func batchTestRequest(id, source string) *MessageEnvelope {
	return &MessageEnvelope{
		MessageID:   id,
		TraceID:     "trace-" + id,
		Source:      source,
		Destination: "svc-b",
		Method:      "test",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
		Payload:     []byte(`{"x":1}`),
	}
}

func batchTestResponse(req *MessageEnvelope) *MessageEnvelope {
	return &MessageEnvelope{
		MessageID:   "r-" + req.MessageID,
		ParentID:    req.MessageID,
		TraceID:     req.TraceID,
		Source:      req.Destination,
		Destination: req.Source,
		Method:      req.Method,
		Type:        "response",
		Timestamp:   time.Now().Unix(),
		Payload:     []byte(`{"result":"ok"}`),
	}
}

// TestSendRequestBatch_OrderAndDelivery proves the batch contract end to end:
// every leg hands off independently (nothing waits for a sibling's response),
// responses may arrive in any order, and the batch returns them in input
// order. Two distinct sources also exercise the per-source admission
// grouping inside one batch. Each leg targets a distinct instance — a batch
// parallelizes across destinations, never against a single destination's
// mailbox(1).
func TestSendRequestBatch_OrderAndDelivery(t *testing.T) {
	msg, reg := newTestMessaging()
	defer msg.Shutdown()

	instances := []string{"svc-b-001", "svc-b-002", "svc-b-003"}
	routes := make([]*router.RouteResult, len(instances))
	for i, inst := range instances {
		routes[i] = batchTestRoute(t, reg, inst)
	}

	msgs := []*MessageEnvelope{
		batchTestRequest("m-1", "svc-a"),
		batchTestRequest("m-2", "svc-a"),
		batchTestRequest("m-3", "svc-a-other"),
	}

	type batchResult struct {
		envs []*MessageEnvelope
		err  error
	}
	done := make(chan batchResult, 1)
	go func() {
		envs, err := msg.SendRequestBatch(context.Background(), msgs, routes)
		done <- batchResult{envs: envs, err: err}
	}()

	// Poll all three before delivering any response (handoff order across
	// parallel legs is unspecified — match by message ID, not by poll order).
	polledByID := make(map[string]*MessageEnvelope, len(msgs))
	for _, inst := range instances {
		polled, err := msg.PollDirect(context.Background(), "svc-b", inst, 2*time.Second)
		if err != nil {
			t.Fatalf("poll %s failed: %v", inst, err)
		}
		polledByID[polled.MessageID] = polled
	}
	for _, id := range []string{"m-1", "m-2", "m-3"} {
		if _, ok := polledByID[id]; !ok {
			t.Fatalf("message %s never reached the queue", id)
		}
	}

	// Deliver responses in reverse request order.
	for _, id := range []string{"m-3", "m-2", "m-1"} {
		if !msg.DeliverResponse(batchTestResponse(polledByID[id])) {
			t.Fatalf("failed to deliver response for %s", id)
		}
	}

	select {
	case res := <-done:
		if res.err != nil {
			t.Fatalf("SendRequestBatch failed: %v", res.err)
		}
		if len(res.envs) != len(msgs) {
			t.Fatalf("expected %d responses, got %d", len(msgs), len(res.envs))
		}
		for i, id := range []string{"m-1", "m-2", "m-3"} {
			if res.envs[i].ParentID != id {
				t.Fatalf("response %d: expected parent %s, got %s", i, id, res.envs[i].ParentID)
			}
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SendRequestBatch did not complete")
	}

	if got := msg.PendingTotal(); got != 0 {
		t.Fatalf("PendingTotal = %d, want 0 after completion", got)
	}
}

// TestSendRequestBatch_LegFailureCancelsSiblings pins the failure semantics:
// a leg whose route no longer matches the live registration fails with
// ErrInstanceDeregistered, the batch context cancels the siblings (releasing
// their pending slots), and the batch returns that error. The already
// handed-off sibling stays in the destination mailbox — a bounded orphan (at
// most one request per destination), released by the slot seal on
// deregistration/shutdown. The request path never queues, so the event-queue
// depth stays zero.
func TestSendRequestBatch_LegFailureCancelsSiblings(t *testing.T) {
	msg, reg := newTestMessaging()
	defer msg.Shutdown()
	route := batchTestRoute(t, reg, "svc-b-001")
	stale := &router.RouteResult{
		ServiceID:  "svc-b",
		InstanceID: "svc-b-001",
		Generation: route.Generation + 100, // not the live registration
	}

	msgs := []*MessageEnvelope{batchTestRequest("m-1", "svc-a"), batchTestRequest("m-2", "svc-a")}
	routes := []*router.RouteResult{route, stale}

	_, err := msg.SendRequestBatch(context.Background(), msgs, routes)
	if !errors.Is(err, ErrInstanceDeregistered) {
		t.Fatalf("expected ErrInstanceDeregistered, got %v", err)
	}
	if got := msg.PendingTotal(); got != 0 {
		t.Fatalf("PendingTotal = %d, want 0 after batch failure", got)
	}
	if got := msg.TotalQueueDepth(); got != 0 {
		t.Fatalf("TotalQueueDepth = %d, want 0 (the request path never queues)", got)
	}
}

// TestSendRequestBatch_AdmissionRejection_NoEnqueue proves the prepare-phase
// guarantee: when the batch does not fit the pending limit, the whole batch
// is rejected before anything is enqueued and no slots stay reserved.
func TestSendRequestBatch_AdmissionRejection_NoEnqueue(t *testing.T) {
	msg, reg := newTestMessagingWithBudget(2, 0) // limit 2, batch of 3
	defer msg.Shutdown()
	route := batchTestRoute(t, reg, "svc-b-001")

	msgs := []*MessageEnvelope{
		batchTestRequest("m-1", "svc-a"),
		batchTestRequest("m-2", "svc-a"),
		batchTestRequest("m-3", "svc-a"),
	}
	routes := []*router.RouteResult{route, route, route}

	_, err := msg.SendRequestBatch(context.Background(), msgs, routes)
	var de *DeliveryError
	if !errors.As(err, &de) || de.Code != "pending_limit_exceeded" {
		t.Fatalf("expected pending_limit_exceeded, got %v", err)
	}
	if got := msg.TotalQueueDepth(); got != 0 {
		t.Fatalf("TotalQueueDepth = %d, want 0 (rejection before any enqueue)", got)
	}
	if got := msg.PendingTotal(); got != 0 {
		t.Fatalf("PendingTotal = %d, want 0 after rejection", got)
	}
}

// TestSendRequestBatch_BudgetRejection_RollsBackEntireBatch proves that a
// mid-batch budget rejection releases the reservations already taken for
// earlier messages — nothing leaks and nothing is enqueued.
func TestSendRequestBatch_BudgetRejection_RollsBackEntireBatch(t *testing.T) {
	msg, reg := newTestMessagingWithBudget(0, 64) // 64-byte aggregate budget
	defer msg.Shutdown()
	route := batchTestRoute(t, reg, "svc-b-001")

	first := batchTestRequest("m-1", "svc-a")
	first.Payload = make([]byte, 40) // fits: usage 40/64
	second := batchTestRequest("m-2", "svc-a")
	second.Payload = make([]byte, 40) // 40+40 > 64: whole batch must roll back

	_, err := msg.SendRequestBatch(context.Background(),
		[]*MessageEnvelope{first, second},
		[]*router.RouteResult{route, route})

	var de *DeliveryError
	if !errors.As(err, &de) || de.Code != "budget_exceeded" {
		t.Fatalf("expected budget_exceeded, got %v", err)
	}
	if got := msg.memoryTracker.CurrentUsage(); got != 0 {
		t.Fatalf("CurrentUsage = %d, want 0 (first reservation rolled back)", got)
	}
	if got := msg.TotalQueueDepth(); got != 0 {
		t.Fatalf("TotalQueueDepth = %d, want 0", got)
	}
	if got := msg.PendingTotal(); got != 0 {
		t.Fatalf("PendingTotal = %d, want 0", got)
	}
}

// TestAdmitPendingBatch_LimitsAndEquivalence covers the batch admission unit:
// per-service and global checks mirror admitPending, n=1 is exactly one
// admitPending slot, and tokens release exactly once (idempotent Release).
func TestAdmitPendingBatch_LimitsAndEquivalence(t *testing.T) {
	msg, _ := newTestMessagingWithBudget(5, 0) // limit 5 per service AND global
	defer msg.Shutdown()

	if ads, err := msg.admitPendingBatch("svc-a", 0); err != nil || ads != nil {
		t.Fatalf("n=0: expected nil tokens and nil error, got %v, %v", ads, err)
	}

	adsA, err := msg.admitPendingBatch("svc-a", 3)
	if err != nil {
		t.Fatalf("admit 3 for svc-a: %v", err)
	}
	if got := msg.PendingTotal(); got != 3 {
		t.Fatalf("PendingTotal = %d, want 3", got)
	}

	// Per-service: 3+3 > 5.
	if _, err := msg.admitPendingBatch("svc-a", 3); err == nil {
		t.Fatal("expected per-service rejection (3+3 > 5)")
	} else if de, ok := err.(*DeliveryError); !ok || de.Code != "pending_limit_exceeded" {
		t.Fatalf("unexpected rejection error: %v", err)
	}

	adsB, err := msg.admitPendingBatch("svc-b", 2)
	if err != nil {
		t.Fatalf("admit 2 for svc-b: %v", err)
	}

	// Global: 5+1 > 5.
	if _, err := msg.admitPendingBatch("svc-b", 1); err == nil {
		t.Fatal("expected global rejection (5+1 > 5)")
	}

	// Release one svc-a token (idempotent: a second Release must not
	// decrement twice) and use the freed slot — n=1 parity with admitPending.
	adsA[0].Release()
	adsA[0].Release()
	if got := msg.PendingTotal(); got != 4 {
		t.Fatalf("PendingTotal = %d, want 4 after one release", got)
	}
	adsC, err := msg.admitPendingBatch("svc-c", 1)
	if err != nil {
		t.Fatalf("admit 1 for svc-c: %v", err)
	}
	if _, err := msg.admitPendingBatch("svc-c", 1); err == nil {
		t.Fatal("expected global rejection at 5/5")
	}

	// Release every remaining token: counters return to zero.
	for _, a := range append(adsA[1:], adsB...) {
		a.Release()
	}
	adsC[0].Release()
	if got := msg.PendingTotal(); got != 0 {
		t.Fatalf("PendingTotal = %d, want 0 after full release", got)
	}
	for svc, n := range msg.pendingByService {
		if n != 0 {
			t.Fatalf("pendingByService[%s] = %d, want 0", svc, n)
		}
	}
}

// TestPendingRegistry_RegisterBatch covers the batch registry insert: one
// lock acquisition, every ID retrievable afterwards.
func TestPendingRegistry_RegisterBatch(t *testing.T) {
	pr := NewPendingRegistry()
	env := batchTestRequest("m-x", "svc-a")
	p1 := NewPendingRequest(env, "svc-b", "svc-b-001", 1)
	p2 := NewPendingRequest(env, "svc-b", "svc-b-002", 1)

	pr.RegisterBatch([]string{"m-1", "m-2"}, []*PendingRequest{p1, p2})

	if pr.Count() != 2 {
		t.Fatalf("Count = %d, want 2", pr.Count())
	}
	if got, ok := pr.Get("m-1"); !ok || got != p1 {
		t.Fatal("Get(m-1) did not return the registered request")
	}
	if got, ok := pr.Get("m-2"); !ok || got != p2 {
		t.Fatal("Get(m-2) did not return the registered request")
	}
}

// TestMarshalEnvelopeArray_BytesIdenticalAndRoundTrip pins the single-buffer
// assembly: byte-identical to the per-element MarshalEnvelope join, the empty
// contract, and a clean wire round-trip through the splitter/parser.
func TestMarshalEnvelopeArray_BytesIdenticalAndRoundTrip(t *testing.T) {
	envs := []*MessageEnvelope{
		{
			MessageID: "m-1", TraceID: "t-1", Source: "svc-a", Destination: "svc-b",
			Method: "test", Type: "response", Timestamp: 1700000000,
			Payload: []byte(`{"result":"ok"}`),
		},
		{
			MessageID: "m-2", TraceID: "t-2", Source: "svc-a", Destination: "svc-b",
			Method: "test", HTTPMethod: "POST", Type: "response", Timestamp: 1700000001,
			Payload: []byte(`{"nested":{"a":[1,2,3]}}`),
		},
	}

	got, err := MarshalEnvelopeArray(envs)
	if err != nil {
		t.Fatalf("MarshalEnvelopeArray: %v", err)
	}

	// Byte-identical to the per-element join.
	want := []byte{'['}
	for i, env := range envs {
		if i > 0 {
			want = append(want, ',')
		}
		b, err := env.MarshalEnvelope()
		if err != nil {
			t.Fatalf("MarshalEnvelope: %v", err)
		}
		want = append(want, b...)
	}
	want = append(want, ']')
	if !bytes.Equal(got, want) {
		t.Fatalf("output differs from per-element join:\n got %s\nwant %s", got, want)
	}

	empty, err := MarshalEnvelopeArray(nil)
	if err != nil || string(empty) != "[]" {
		t.Fatalf("empty batch: got %q, err %v", empty, err)
	}

	elements, err := SplitTopLevelArray(got)
	if err != nil {
		t.Fatalf("SplitTopLevelArray: %v", err)
	}
	if len(elements) != len(envs) {
		t.Fatalf("split yielded %d elements, want %d", len(elements), len(envs))
	}
	for i, elem := range elements {
		env, err := ParseEnvelope(elem)
		if err != nil {
			t.Fatalf("ParseEnvelope element %d: %v", i, err)
		}
		if env.MessageID != envs[i].MessageID || env.HTTPMethod != envs[i].HTTPMethod {
			t.Fatalf("element %d round-trip mismatch: %+v", i, env)
		}
		if !bytes.Equal(env.Payload, envs[i].Payload) {
			t.Fatalf("element %d payload mismatch: %s", i, env.Payload)
		}
	}
}
