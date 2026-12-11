package core

import (
	"context"
	"errors"
	"testing"
	"time"

	"meshhub/internal/messaging"
	"meshhub/internal/registry"
)

// TestSilentDeathReleasesInFlightLeg is the end-to-end proof of the silent-death
// release path through the real NewCore wiring (registry heartbeat checker →
// unhealthy hook → messaging.HandleInstanceUnhealthy → CancelByInstance).
//
// Scenario: a request leg blocks in waitForResponse for a responder that died
// silently — it stopped heartbeating and never gracefully deregistered, and it
// never answers. Before the unhealthy hook was wired, this leg (and the pool
// worker or handler goroutine running it) was pinned until the caller itself
// gave up; a caller without a client timeout would pin it forever. With the
// hook, marking the instance unhealthy releases the leg with a delivery error.
//
// The heartbeat timeout is shortened so the checker acts quickly; its tick
// interval has a 1s floor, so release lands at ~1s. The caller's own 10s
// context is a safety net that must NOT be what releases the leg.
func TestSilentDeathReleasesInFlightLeg(t *testing.T) {
	c := NewCore(WithHeartbeatTimeout(100 * time.Millisecond))
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	// Register a responder instance and heartbeat it so it is healthy/routable.
	if err := c.RegisterService(registry.ServiceInfo{
		ServiceID:  "echo",
		InstanceID: "echo-1",
		Address:    "localhost:9",
		Methods:    []string{"calculate"},
	}); err != nil {
		t.Fatalf("RegisterService: %v", err)
	}
	if err := c.registry.UpdateHeartbeat("echo", "echo-1", time.Now()); err != nil {
		t.Fatalf("UpdateHeartbeat: %v", err)
	}

	req := &messaging.MessageEnvelope{
		MessageID:   "msg-silent-1",
		TraceID:     "trace-silent-1",
		Source:      "caller",
		Destination: "echo",
		Type:        "request",
		Method:      "calculate",
		Timestamp:   time.Now().Unix(),
		Payload:     []byte(`{"x":1}`),
	}

	// Generous caller context: if the fix is broken the leg pins until this
	// 10s timeout. If it works, the unhealthy hook releases it at ~1s.
	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	start := time.Now()
	_, err := c.HandleIncoming(reqCtx, req)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("HandleIncoming should fail: the responder died silently without answering")
	}
	// Decisive proof: the leg was released by the unhealthy hook
	// (pending.Done → ErrInstanceDeregistered, code "instance_deregistered"),
	// not by the caller's 10s safety-net context — which would surface after
	// ~10s as a DeliveryError with code "timeout" instead.
	var deliveryErr *messaging.DeliveryError
	if !errors.As(err, &deliveryErr) || deliveryErr.Code != "instance_deregistered" {
		t.Fatalf("release error = %T (%v), want code instance_deregistered (elapsed %v) — leg was not released by the unhealthy hook", err, err, elapsed)
	}
	if elapsed >= 5*time.Second {
		t.Fatalf("leg took %v to release; the unhealthy hook (~1s tick) should release it well before the 10s caller timeout", elapsed)
	}

	// The dead instance is now unhealthy and therefore out of routing.
	if st, ok := c.registry.GetService("echo", "echo-1"); !ok || st.State != registry.StateUnhealthy {
		t.Errorf("instance state after silent death = %v (found=%v), want unhealthy", st, ok)
	}
}

// TestSilentDeathReleasesBatchLeg covers the batch/worker-pool path
// specifically: a batch leg submitted to the fixed pool and pinned to a
// silently-dead responder is released by the unhealthy hook, so the pool worker
// is freed instead of being held by a leg that will never get its response.
// This is the exact resource the worker pool introduced — without release, a
// dead responder would pin pool workers (and at scale exhaust the pool).
//
// A single-leg batch is used deliberately: two legs to one instance would trip
// mailbox(1) destination_busy immediately rather than reaching the silent-death
// wait, and the single leg still runs the full batch pipeline
// (SendRequestBatch → pool.Submit → sendPrepared → waitForResponse).
func TestSilentDeathReleasesBatchLeg(t *testing.T) {
	c := NewCore(WithHeartbeatTimeout(100 * time.Millisecond))
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Stop(ctx)

	if err := c.RegisterService(registry.ServiceInfo{
		ServiceID:  "echo",
		InstanceID: "echo-1",
		Address:    "localhost:9",
		Methods:    []string{"calculate"},
	}); err != nil {
		t.Fatalf("RegisterService: %v", err)
	}
	if err := c.registry.UpdateHeartbeat("echo", "echo-1", time.Now()); err != nil {
		t.Fatalf("UpdateHeartbeat: %v", err)
	}

	// HandleIncomingBatch resolves routes itself (routing pre-check), so the
	// test supplies only the envelopes.
	envs := []*messaging.MessageEnvelope{
		{MessageID: "b-1", TraceID: "t-1", Source: "caller", Destination: "echo", Type: "request", Method: "calculate", Timestamp: time.Now().Unix(), Payload: []byte(`{"x":1}`)},
	}

	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	start := time.Now()
	_, err := c.HandleIncomingBatch(reqCtx, envs)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("HandleIncomingBatch should fail: the responder died silently without answering")
	}
	// Decisive proof: released by the unhealthy hook (the batch leg's
	// ErrInstanceDeregistered becomes firstErr, passed through unwrapped), not
	// by the caller's 10s safety-net context (which would surface after ~10s as
	// code "timeout" instead).
	var deliveryErr *messaging.DeliveryError
	if !errors.As(err, &deliveryErr) || deliveryErr.Code != "instance_deregistered" {
		t.Fatalf("batch release error = %T (%v), want code instance_deregistered (elapsed %v) — leg was not released by the unhealthy hook", err, err, elapsed)
	}
	if elapsed >= 5*time.Second {
		t.Fatalf("batch took %v to release; expected the unhealthy hook (~1s) to release it well before 10s", elapsed)
	}
}
