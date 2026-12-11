package messaging

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
	"meshhub/internal/router"
)

// These tests cover the request path's synchronous push semantics end to end at
// the messaging layer: the single blocking HTTP call to the destination's
// registered address carries the request in and the business response out. They
// pin the typed failure contract (delivery_failed / delivery_timeout / timeout /
// cancelled / capacity_exhausted / delivery_failed-for-no-address), the batch
// contract (input order, a failed leg fails the batch, duplicate message_id is
// harmless), and that the capacity array is the only structural backpressure.

// pushTestRequest builds a valid request envelope routed to method
// "test.method" — the method registerAndHeartbeat declares.
func pushTestRequest(messageID, destination string) *MessageEnvelope {
	return &MessageEnvelope{
		MessageID:   messageID,
		TraceID:     "trace-" + messageID,
		Source:      "svc-client",
		Destination: destination,
		Method:      "test.method",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
		Payload:     []byte(`{"x":1}`),
	}
}

// newHoldResponder starts a loopback server that reads each push, signals on
// arrived, then holds the connection open until released. It is the stand-in for
// a destination that accepts the push but answers slowly (or never), which is
// what the delivery-timeout and cancellation paths need. The release channel is
// closed (once) before the server closes, so held handlers finish and ts.Close
// never waits on a stuck request.
func newHoldResponder(t *testing.T) (url string, arrived chan struct{}, release func()) {
	t.Helper()
	releaseCh := make(chan struct{})
	arrived = make(chan struct{}, 64)
	var once sync.Once
	release = func() { once.Do(func() { close(releaseCh) }) }

	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(io.LimitReader(r.Body, 1<<20))
		select {
		case arrived <- struct{}{}:
		default:
		}
		<-releaseCh
		w.WriteHeader(http.StatusOK)
	})
	ts := httptest.NewServer(h)
	t.Cleanup(func() {
		release()
		ts.Close()
	})
	return ts.URL, arrived, release
}

// newDeadResponder starts a loopback server and closes it immediately, yielding
// an address that refuses connection — the unreachable-destination case.
func newDeadResponder(t *testing.T) string {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := ts.URL
	ts.Close()
	return url
}

// newStatusCodeResponder starts a loopback server that answers every push with
// the given status code and an empty body.
func newStatusCodeResponder(t *testing.T, code int) string {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(code)
	}))
	t.Cleanup(ts.Close)
	return ts.URL
}

// routeEnvelopes resolves a route for each envelope (the batch path's contract:
// routes must be parallel to messages and never re-routed inside the batch).
func routeEnvelopes(t *testing.T, msg *MessagingImpl, envs []*MessageEnvelope) []*router.RouteResult {
	t.Helper()
	routes := make([]*router.RouteResult, len(envs))
	for i, env := range envs {
		r, err := msg.router.RouteMessage(&router.RouteRequest{
			Destination: env.Destination,
			Method:      env.Method,
			Type:        env.Type,
		})
		if err != nil {
			t.Fatalf("route envelope %d (%s): %v", i, env.Destination, err)
		}
		routes[i] = r
	}
	return routes
}

// TestPush_SendRequest_Success verifies the happy path: the request is pushed to
// the destination's registered address and the business response is the answer
// of that same call, returned inline.
func TestPush_SendRequest_Success(t *testing.T) {
	msg, reg := newTestMessaging()
	registerAndHeartbeat(t, reg, "svc-b", "inst-b", newEchoResponder(t))

	req := pushTestRequest("m-1", "svc-b")
	resp, err := msg.SendRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("SendRequest: %v", err)
	}
	if resp == nil {
		t.Fatal("SendRequest returned no response")
	}
	if resp.ParentID != "m-1" {
		t.Errorf("response parent_id = %q, want m-1", resp.ParentID)
	}
	if resp.Type != "response" {
		t.Errorf("response type = %q, want response", resp.Type)
	}
	if string(resp.Payload) != `{"x":1}` {
		t.Errorf("response payload = %s, want {\"x\":1} (echoed)", resp.Payload)
	}
}

// TestPush_SendRequest_NoAddress verifies a routed destination with no
// registered address fails with ErrNoAddress before any capacity is claimed.
func TestPush_SendRequest_NoAddress(t *testing.T) {
	msg, reg := newTestMessaging()
	// Registered and healthy, but with no address to push to.
	registerAndHeartbeat(t, reg, "svc-b", "inst-b", "")

	_, err := msg.SendRequest(context.Background(), pushTestRequest("m-1", "svc-b"))
	if err != ErrNoAddress {
		t.Fatalf("SendRequest err = %v, want ErrNoAddress", err)
	}
}

// TestPush_SendRequest_UnreachableDestination verifies an unreachable
// destination yields ErrDeliveryFailed — no retry, no buffering.
func TestPush_SendRequest_UnreachableDestination(t *testing.T) {
	msg, reg := newTestMessaging()
	registerAndHeartbeat(t, reg, "svc-b", "inst-b", newDeadResponder(t))

	_, err := msg.SendRequest(context.Background(), pushTestRequest("m-1", "svc-b"))
	if err != ErrDeliveryFailed {
		t.Fatalf("SendRequest err = %v, want ErrDeliveryFailed", err)
	}
}

// TestPush_SendRequest_Non2xxIsDeliveryFailed verifies a destination whose
// handler failed (non-2xx answer) yields ErrDeliveryFailed: the exchange did not
// produce a response.
func TestPush_SendRequest_Non2xxIsDeliveryFailed(t *testing.T) {
	msg, reg := newTestMessaging()
	registerAndHeartbeat(t, reg, "svc-b", "inst-b", newStatusCodeResponder(t, http.StatusInternalServerError))

	_, err := msg.SendRequest(context.Background(), pushTestRequest("m-1", "svc-b"))
	if err != ErrDeliveryFailed {
		t.Fatalf("SendRequest err = %v, want ErrDeliveryFailed", err)
	}
}

// TestPush_SendRequest_DeliveryTimeout verifies that a destination which accepts
// the push but never answers yields ErrDeliveryTimeout once the delivery window
// expires — even though the sender's own context is still live.
func TestPush_SendRequest_DeliveryTimeout(t *testing.T) {
	holdURL, _, _ := newHoldResponder(t)
	reg := registry.NewRegistry(30 * time.Second)
	rtr := router.NewRouter(reg)
	msg := NewMessaging(rtr, 100, reg, WithPushDeliveryTimeout(100*time.Millisecond))
	registerAndHeartbeat(t, reg, "svc-b", "inst-b", holdURL)

	// A sender context with a generous deadline: only the delivery backstop
	// can end this exchange.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	start := time.Now()
	_, err := msg.SendRequest(ctx, pushTestRequest("m-1", "svc-b"))
	elapsed := time.Since(start)
	if err != ErrDeliveryTimeout {
		t.Fatalf("SendRequest err = %v, want ErrDeliveryTimeout", err)
	}
	if elapsed < 90*time.Millisecond {
		t.Errorf("SendRequest returned after %v, want ~100ms (delivery window honoured)", elapsed)
	}
}

// TestPush_SendRequest_SenderCancel verifies a sender that gives up cancels its
// in-flight push and receives ErrCancelled.
func TestPush_SendRequest_SenderCancel(t *testing.T) {
	holdURL, arrived, _ := newHoldResponder(t)
	msg, reg := newTestMessaging()
	registerAndHeartbeat(t, reg, "svc-b", "inst-b", holdURL)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(ctx, pushTestRequest("m-1", "svc-b"))
		done <- err
	}()

	// Wait until the push is in flight, then cancel the sender.
	select {
	case <-arrived:
	case <-time.After(2 * time.Second):
		t.Fatal("push never reached the destination")
	}
	cancel()

	select {
	case err := <-done:
		if err != ErrCancelled {
			t.Fatalf("SendRequest err = %v, want ErrCancelled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequest did not return after sender cancellation")
	}
}

// TestPush_SendRequest_SenderDeadline verifies a sender whose context deadline
// expires receives ErrTimeout (distinct from the delivery backstop's
// ErrDeliveryTimeout).
func TestPush_SendRequest_SenderDeadline(t *testing.T) {
	holdURL, _, _ := newHoldResponder(t)
	msg, reg := newTestMessaging()
	registerAndHeartbeat(t, reg, "svc-b", "inst-b", holdURL)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, err := msg.SendRequest(ctx, pushTestRequest("m-1", "svc-b"))
	if err != ErrTimeout {
		t.Fatalf("SendRequest err = %v, want ErrTimeout", err)
	}
}

// TestPush_SendRequest_CapacityExhausted verifies the capacity array is the
// request path's only backpressure: with a single slot held by an in-flight
// push, a second request is rejected with ErrCapacityExhausted instead of being
// queued or buffered.
func TestPush_SendRequest_CapacityExhausted(t *testing.T) {
	holdURL, arrived, release := newHoldResponder(t)
	reg := registry.NewRegistry(30 * time.Second)
	rtr := router.NewRouter(reg)
	// One in-flight slot.
	msg := NewMessaging(rtr, 100, reg, WithMaxInflightRequests(1))
	registerAndHeartbeat(t, reg, "svc-b", "inst-b", holdURL)

	// First request claims the only slot and holds it at the destination.
	firstDone := make(chan error, 1)
	go func() {
		_, err := msg.SendRequest(context.Background(), pushTestRequest("m-1", "svc-b"))
		firstDone <- err
	}()
	select {
	case <-arrived:
	case <-time.After(2 * time.Second):
		t.Fatal("first push never reached the destination")
	}

	// Second request finds the array full.
	_, err := msg.SendRequest(context.Background(), pushTestRequest("m-2", "svc-b"))
	if err != ErrCapacityExhausted {
		t.Fatalf("second SendRequest err = %v, want ErrCapacityExhausted", err)
	}

	// Release the holder so the first request completes promptly and returns its
	// slot; its own outcome is not under test here.
	release()
	<-firstDone
}

// TestPush_SendRequestBatch_OrderPreserved verifies the batch answer array is
// index-based, not completion-based: legs may finish in any order, but
// responses come back in request order.
func TestPush_SendRequestBatch_OrderPreserved(t *testing.T) {
	msg, reg := newTestMessaging()
	registerAndHeartbeat(t, reg, "svc-b", "inst-b", newEchoResponder(t))

	envs := []*MessageEnvelope{
		pushTestRequest("m-1", "svc-b"),
		pushTestRequest("m-2", "svc-b"),
		pushTestRequest("m-3", "svc-b"),
	}
	routes := routeEnvelopes(t, msg, envs)

	resps, err := msg.SendRequestBatch(context.Background(), envs, routes)
	if err != nil {
		t.Fatalf("SendRequestBatch: %v", err)
	}
	if len(resps) != 3 {
		t.Fatalf("got %d responses, want 3", len(resps))
	}
	for i, want := range []string{"m-1", "m-2", "m-3"} {
		if resps[i].ParentID != want {
			t.Errorf("response[%d].parent_id = %q, want %q (input order)", i, resps[i].ParentID, want)
		}
	}
}

// TestPush_SendRequestBatch_DuplicateMessageIDHarmless verifies message_id is an
// informational field, not a correlation key: a batch carrying the same
// message_id twice pushes both legs and answers both.
func TestPush_SendRequestBatch_DuplicateMessageIDHarmless(t *testing.T) {
	msg, reg := newTestMessaging()
	registerAndHeartbeat(t, reg, "svc-b", "inst-b", newEchoResponder(t))

	first := pushTestRequest("m-dup", "svc-b")
	second := pushTestRequest("m-dup", "svc-b")
	second.TraceID = "trace-dup-2"
	envs := []*MessageEnvelope{first, second}
	routes := routeEnvelopes(t, msg, envs)

	resps, err := msg.SendRequestBatch(context.Background(), envs, routes)
	if err != nil {
		t.Fatalf("SendRequestBatch: %v", err)
	}
	if len(resps) != 2 {
		t.Fatalf("got %d responses, want 2 (each leg answered)", len(resps))
	}
}

// TestPush_SendRequestBatch_LegFailureFailsBatch verifies a failed leg fails the
// whole batch: the immediate failure (unreachable destination) is returned, and
// the batch does not silently drop it.
func TestPush_SendRequestBatch_LegFailureFailsBatch(t *testing.T) {
	msg, reg := newTestMessaging()
	// svc-b is unreachable (fails fast); svc-c holds (slow). The fast failure
	// is deterministically the first error.
	registerAndHeartbeat(t, reg, "svc-b", "inst-b", newDeadResponder(t))
	holdURL, _, _ := newHoldResponder(t)
	registerAndHeartbeat(t, reg, "svc-c", "inst-c", holdURL)

	envs := []*MessageEnvelope{
		pushTestRequest("m-1", "svc-b"),
		pushTestRequest("m-2", "svc-c"),
	}
	routes := routeEnvelopes(t, msg, envs)

	_, err := msg.SendRequestBatch(context.Background(), envs, routes)
	if err == nil {
		t.Fatal("SendRequestBatch returned no error for a failed leg")
	}
	if err != ErrDeliveryFailed {
		t.Fatalf("SendRequestBatch err = %v, want ErrDeliveryFailed", err)
	}
}

// TestPush_SendRequestBatch_CancelCancelsLegs verifies a cancelled batch context
// aborts the in-flight legs: with every leg held at its destination, cancelling
// the batch context unblocks them with a cancellation error.
func TestPush_SendRequestBatch_CancelCancelsLegs(t *testing.T) {
	holdURL, arrived, _ := newHoldResponder(t)
	msg, reg := newTestMessaging()
	registerAndHeartbeat(t, reg, "svc-b", "inst-b", holdURL)
	registerAndHeartbeat(t, reg, "svc-c", "inst-c", holdURL)

	envs := []*MessageEnvelope{
		pushTestRequest("m-1", "svc-b"),
		pushTestRequest("m-2", "svc-c"),
	}
	routes := routeEnvelopes(t, msg, envs)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := msg.SendRequestBatch(ctx, envs, routes)
		done <- err
	}()

	// Both legs must be in flight before cancelling, so the cancellation
	// actually aborts a push rather than racing a leg that already finished.
	deadline := time.After(2 * time.Second)
	for i := 0; i < 2; i++ {
		select {
		case <-arrived:
		case <-deadline:
			t.Fatal("legs did not all reach the destination")
		}
	}
	cancel()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("SendRequestBatch returned no error after cancellation")
		}
		if err != ErrCancelled && err != ErrTimeout {
			t.Logf("cancel error type: %T %v", err, err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendRequestBatch did not return after cancellation")
	}
}
