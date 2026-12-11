package core

// Stage 7.2 — DeliverResponse/DeliverResponseWithAuth accounting regression tests.
//
// DeliverResponse and DeliverResponseWithAuth both execute deferred complete()
// but used to execute no matching admit() — the only two CoreImpl methods with
// that imbalance. Each unmatched complete() decremented inFlight below zero,
// which (a) made Stop() skip its doneCh gate entirely (inFlight never > 0),
// letting Stop() return while admitted operations were still in flight, and
// (b) could close a pending doneCh early, same effect. These tests pin the
// invariant restored by the fix: every DeliverResponse/DeliverResponseWithAuth
// call is admitted at entry and completed at exit, so the in-flight counter is
// balanced (never negative) after every call and after every concurrent batch.
//
// No test relies on an arbitrary sleep; the Stop-wait assertion follows the
// same bounded-settle pattern as the existing shutdown admission tests.

import (
	"context"
	"sync"
	"testing"
	"time"

	"meshhub/internal/messaging"
	"meshhub/internal/registry"
)

func inFlightCount(core *CoreImpl) int {
	core.mu.RLock()
	defer core.mu.RUnlock()
	return core.inFlight
}

func deliverResponseEnvelope(parentID string) *messaging.MessageEnvelope {
	return &messaging.MessageEnvelope{
		MessageID:   "msg-resp-probe",
		ParentID:    parentID,
		TraceID:     "trace-probe",
		Source:      "svc-a",
		Destination: "svc-b",
		Method:      "test.method",
		Type:        "response",
		Timestamp:   time.Now().Unix(),
		Payload:     nil,
	}
}

// 1. Repeated calls never drive the counter negative: every call balances on a
// fresh core, and the counter returns to zero after each one.
func TestDeliverResponseBalancesInFlight(t *testing.T) {
	core := NewCore()
	core.Start(context.Background())
	defer core.Stop(context.Background())

	for i := 0; i < 20; i++ {
		if core.DeliverResponse(deliverResponseEnvelope("parent-does-not-exist")) {
			t.Errorf("iteration %d: DeliverResponse returned true with no pending request", i)
		}
		if got := inFlightCount(core); got != 0 {
			t.Fatalf("iteration %d: inFlight = %d, want 0 after DeliverResponse", i, got)
		}

		if core.DeliverResponseWithAuth(deliverResponseEnvelope("parent-does-not-exist"), "svc-a", "inst-1") {
			t.Errorf("iteration %d: DeliverResponseWithAuth returned true with no pending request", i)
		}
		if got := inFlightCount(core); got != 0 {
			t.Fatalf("iteration %d: inFlight = %d, want 0 after DeliverResponseWithAuth", i, got)
		}
	}
}

// 2. DeliverResponse is rejected (and balanced) before the core is ready.
func TestDeliverResponseBeforeStartRejected(t *testing.T) {
	core := NewCore() // not started

	if core.DeliverResponse(deliverResponseEnvelope("parent-does-not-exist")) {
		t.Error("DeliverResponse returned true before Start()")
	}
	if core.DeliverResponseWithAuth(deliverResponseEnvelope("parent-does-not-exist"), "svc-a", "inst-1") {
		t.Error("DeliverResponseWithAuth returned true before Start()")
	}
	if got := inFlightCount(core); got != 0 {
		t.Errorf("inFlight = %d, want 0 before Start()", got)
	}
}

// 3. Concurrent repeated execution: inFlight returns to zero after the batch
// and never goes negative. Run under the race detector.
func TestDeliverResponseConcurrentAccounting(t *testing.T) {
	core := NewCore()
	core.Start(context.Background())
	defer core.Stop(context.Background())

	const workers = 8
	const iterations = 100

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				_ = core.DeliverResponse(deliverResponseEnvelope("parent-does-not-exist"))
				_ = core.DeliverResponseWithAuth(
					deliverResponseEnvelope("parent-does-not-exist"), "svc-a", "inst-1",
				)
			}
		}(i)
	}
	wg.Wait()

	if got := inFlightCount(core); got != 0 {
		t.Errorf("inFlight = %d after concurrent batch, want 0", got)
	}
}

// 4. Post-shutdown rejection: after Stop() returns, both methods are rejected
// by the admission gate and leave the counter at zero.
func TestDeliverResponseAfterStopRejected(t *testing.T) {
	core := NewCore()
	core.Start(context.Background())
	core.Stop(context.Background())

	if core.DeliverResponse(deliverResponseEnvelope("parent-does-not-exist")) {
		t.Error("DeliverResponse returned true after Stop()")
	}
	if core.DeliverResponseWithAuth(deliverResponseEnvelope("parent-does-not-exist"), "svc-a", "inst-1") {
		t.Error("DeliverResponseWithAuth returned true after Stop()")
	}
	if got := inFlightCount(core); got != 0 {
		t.Errorf("inFlight = %d after Stop(), want 0", got)
	}
}

// 5. Regression for the shutdown-coordination failure mode: an admitted
// operation races a concurrent DeliverResponse, then Stop() begins. The
// DeliverResponse must not steal the admission token of the admitted
// operation — Stop() must still wait for the operation to complete.
// Pre-fix, DeliverResponse's unmatched complete() drove inFlight to zero and
// Stop() would return while the admitted operation was still in flight.
func TestDeliverResponseDoesNotReleaseAdmittedOperation(t *testing.T) {
	core := NewCore()
	core.Start(context.Background())

	core.registerPauseCh = make(chan struct{})
	core.afterStopCh = make(chan struct{})

	var regErr error
	regDone := make(chan struct{})
	go func() {
		defer close(regDone)
		info := registry.ServiceInfo{
			ServiceID: "svc-a", InstanceID: "inst-1", Address: "localhost:8080",
			Methods: []string{"test.method"},
		}
		regErr = core.RegisterService(info)
	}()

	// Wait for the registration to be admitted and reach the pause point
	// (inFlight=1, paused before registry.Register).
	select {
	case <-core.registerPauseCh:
	case <-time.After(2 * time.Second):
		t.Fatal("RegisterService did not reach pause point within timeout")
	}

	// Concurrent, admitted response delivery. With the fix, DeliverResponse
	// returns false (no pending request) and the counter returns to 1 after
	// it completes; the admitted registration is untouched.
	if core.DeliverResponse(deliverResponseEnvelope("parent-does-not-exist")) {
		t.Error("DeliverResponse returned true with no pending request")
	}
	if got := inFlightCount(core); got != 1 {
		t.Errorf("inFlight = %d, want 1 after concurrent DeliverResponse", got)
	}

	// Stop now — it must wait for the admitted registration to complete.
	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		core.Stop(context.Background())
	}()

	// Bounded settle — mirror the existing shutdown admission tests.
	time.Sleep(50 * time.Millisecond)

	select {
	case <-stopDone:
		t.Error("Stop() completed before the admitted operation finished")
	default:
		// Correct — Stop is waiting on the admitted registration.
	}

	// Resume the registration so it can finish its mutation.
	close(core.afterStopCh)

	// Wait for registration to complete.
	select {
	case <-regDone:
		if regErr != nil {
			t.Errorf("RegisterService failed after being admitted: %v", regErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RegisterService did not complete after resume")
	}

	// Wait for Stop to complete.
	select {
	case <-stopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop() did not complete after admitted operation finished")
	}

	if core.IsReady() {
		t.Error("core should not be ready after Stop()")
	}
	if got := inFlightCount(core); got != 0 {
		t.Errorf("inFlight = %d after Stop(), want 0", got)
	}
}
