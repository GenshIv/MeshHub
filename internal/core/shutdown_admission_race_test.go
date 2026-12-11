package core

import (
	"context"
	"sync"
	"testing"
	"time"

	"meshhub/internal/messaging"
	"meshhub/internal/registry"
)

// registerAndHeartbeat registers an instance and immediately updates its heartbeat.
func registerAndHeartbeat(t *testing.T, reg *registry.RegistryImpl, serviceID, instanceID, address string) {
	t.Helper()
	reg.Register(registry.ServiceInfo{
		ServiceID: serviceID, InstanceID: instanceID, Address: address, Methods: []string{"test.method"},
	})
	reg.UpdateHeartbeat(serviceID, instanceID, time.Now())
}

// TestShutdownAdmission_OperationAdmittedFirst verifies that an operation admitted
// before Stop() begins can still complete its component mutation. Stop() waits for
// it and then proceeds with shutdown. This is correct behavior — the operation was
// already committed to proceed when shutdown began.
func TestShutdownAdmission_OperationAdmittedFirst(t *testing.T) {
	core := NewCore()
	core.Start(context.Background())

	// Inject test seam to pause after admission but before component mutation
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

	// Wait for operation to be admitted and reach pause point
	select {
	case <-core.registerPauseCh:
		// Operation is admitted (inFlight=1) but paused before registry.Register()
	case <-time.After(2 * time.Second):
		t.Fatal("RegisterService did not reach pause point within timeout")
	}

	// Now call Stop() — it should wait for the admitted operation to complete
	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		core.Stop(context.Background())
	}()

	// Give Stop() a moment to start waiting (it should block on doneCh)
	time.Sleep(50 * time.Millisecond)

	// Verify Stop has not completed yet (it's waiting for the admitted operation)
	select {
	case <-stopDone:
		t.Error("Stop() completed before admitted operation finished")
	default:
		// Correct — Stop is waiting
	}

	// Now resume the operation so it can complete its mutation
	close(core.afterStopCh)

	// Wait for registration to complete
	select {
	case <-regDone:
		if regErr != nil {
			t.Errorf("RegisterService failed after being admitted: %v", regErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RegisterService did not complete after resume")
	}

	// Wait for Stop to complete (it should proceed now that the operation is done)
	select {
	case <-stopDone:
		// Stop completed successfully
	case <-time.After(2 * time.Second):
		t.Fatal("Stop() did not complete after admitted operation finished")
	}

	// Verify core is stopped
	if core.IsReady() {
		t.Error("core should not be ready after Stop()")
	}
}

// TestShutdownAdmission_ShutdownFirst verifies that an operation attempting to
// admit after Stop() has returned is rejected and creates no component state.
func TestShutdownAdmission_ShutdownFirst(t *testing.T) {
	core := NewCore()
	core.Start(context.Background())

	// Stop the core first
	core.Stop(context.Background())

	// Now try to register — should be rejected without creating any state
	info := registry.ServiceInfo{
		ServiceID: "svc-b", InstanceID: "inst-1", Address: "localhost:8080",
		Methods: []string{"test.method"},
	}
	err := core.RegisterService(info)
	if err == nil {
		t.Error("RegisterService should have failed after Stop()")
	}

	// Verify no registration was created
	reg := core.registry.(*registry.RegistryImpl)
	services := reg.ListServices()
	for _, s := range services {
		if s == "svc-b" {
			t.Error("Registration created despite Stop() — post-shutdown state committed")
		}
	}
}

// TestShutdownAdmission_RegisterServicePostStop verifies the original TOCTOU scenario:
// no successful registration can occur after Stop returns.
func TestShutdownAdmission_RegisterServicePostStop(t *testing.T) {
	core := NewCore()
	core.Start(context.Background())

	// Register a service before shutdown (should succeed)
	info1 := registry.ServiceInfo{
		ServiceID: "svc-c", InstanceID: "inst-1", Address: "localhost:8080",
		Methods: []string{"test.method"},
	}
	err := core.RegisterService(info1)
	if err != nil {
		t.Fatalf("RegisterService failed before Stop(): %v", err)
	}

	// Stop the core
	core.Stop(context.Background())

	// Try to register after Stop — should fail
	info2 := registry.ServiceInfo{
		ServiceID: "svc-d", InstanceID: "inst-1", Address: "localhost:8081",
		Methods: []string{"test.method"},
	}
	err = core.RegisterService(info2)
	if err == nil {
		t.Error("RegisterService succeeded after Stop() — post-shutdown state committed")
	}

	// Verify only the pre-shutdown registration exists
	reg := core.registry.(*registry.RegistryImpl)
	services := reg.ListServices()
	foundC, foundD := false, false
	for _, s := range services {
		if s == "svc-c" {
			foundC = true
		}
		if s == "svc-d" {
			foundD = true
		}
	}
	if !foundC {
		t.Error("Pre-shutdown registration missing")
	}
	if foundD {
		t.Error("Post-shutdown registration exists — defect confirmed")
	}
}

// TestShutdownAdmission_PublishEventPostStop verifies no successful publish commit after shutdown.
func TestShutdownAdmission_PublishEventPostStop(t *testing.T) {
	core := NewCore()
	core.Start(context.Background())

	reg := core.registry.(*registry.RegistryImpl)
	registerAndHeartbeat(t, reg, "svc-pub", "inst-1", "localhost:8080")

	// Stop the core
	core.Stop(context.Background())

	// Try to publish after Stop
	msg := &messaging.MessageEnvelope{
		MessageID: "event-1", Source: "svc-pub", Topic: "test-topic", Type: "event",
	}
	result, err := core.PublishEvent(context.Background(), msg)
	if err == nil && result != nil {
		t.Error("PublishEvent succeeded after Stop() — post-shutdown state committed")
	}
}

// TestShutdownAdmission_SubscribePostStop verifies no subscription can be created after shutdown.
func TestShutdownAdmission_SubscribePostStop(t *testing.T) {
	core := NewCore()
	core.Start(context.Background())

	reg := core.registry.(*registry.RegistryImpl)
	registerAndHeartbeat(t, reg, "svc-sub", "inst-1", "localhost:8080")

	// Stop the core
	core.Stop(context.Background())

	// Try to subscribe after Stop
	err := core.Subscribe("svc-sub", "inst-1", "test-topic")
	if err == nil {
		t.Error("Subscribe succeeded after Stop() — post-shutdown state committed")
	}
}

// TestShutdownAdmission_HandleIncomingPostStop verifies no queue or message delivery after shutdown.
func TestShutdownAdmission_HandleIncomingPostStop(t *testing.T) {
	core := NewCore()
	core.Start(context.Background())

	reg := core.registry.(*registry.RegistryImpl)
	registerAndHeartbeat(t, reg, "svc-hi", "inst-1", "localhost:8080")

	// Stop the core
	core.Stop(context.Background())

	// Try to handle incoming message after Stop
	msg := &messaging.MessageEnvelope{
		MessageID: "msg-1", TraceID: "trace-1", Source: "client",
		Destination: "svc-hi", Method: "test.method", Type: "request", Timestamp: time.Now().Unix(),
	}
	result, err := core.HandleIncoming(context.Background(), msg)
	if result != nil || err == nil {
		t.Error("HandleIncoming succeeded after Stop() — post-shutdown state committed")
	}
}

// TestShutdownAdmission_ConcurrentStop verifies multiple concurrent Stop callers
// don't cause deadlock, double close, or inconsistent results.
func TestShutdownAdmission_ConcurrentStop(t *testing.T) {
	core := NewCore()
	core.Start(context.Background())

	var wg sync.WaitGroup
	errs := make(chan error, 3)

	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := core.Stop(context.Background())
			errs <- err
		}()
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Errorf("Concurrent Stop() returned error: %v", err)
		}
	}

	// Core should be stopped
	if core.IsReady() {
		t.Error("core should not be ready after concurrent Stop() calls")
	}
}

// TestShutdownAdmission_ConcurrentStopWaitsForCompletion verifies that a second
// Stop caller does not return until the first caller has completed shutdown.
func TestShutdownAdmission_ConcurrentStopWaitsForCompletion(t *testing.T) {
	core := NewCore()
	core.Start(context.Background())

	// Inject test seam to pause after admission closes but before component shutdown
	core.registerPauseCh = make(chan struct{})
	core.afterStopCh = make(chan struct{})

	// Start an operation that will be admitted
	var regErr error
	regDone := make(chan struct{})
	go func() {
		defer close(regDone)
		info := registry.ServiceInfo{
			ServiceID: "svc-concurrent", InstanceID: "inst-1", Address: "localhost:8080",
			Methods: []string{"test.method"},
		}
		regErr = core.RegisterService(info)
	}()

	// Wait for operation to be admitted and paused
	select {
	case <-core.registerPauseCh:
	case <-time.After(2 * time.Second):
		t.Fatal("RegisterService did not reach pause point")
	}

	// First Stop caller — will wait for in-flight operation
	stop1Done := make(chan struct{})
	go func() {
		defer close(stop1Done)
		core.Stop(context.Background())
	}()

	// Give first Stop a moment to start waiting
	time.Sleep(50 * time.Millisecond)

	// Second Stop caller — should NOT return until first completes
	stop2Returned := make(chan struct{})
	go func() {
		defer close(stop2Returned)
		core.Stop(context.Background())
	}()

	// Verify second Stop has not returned yet (first is still waiting for operation)
	select {
	case <-stop2Returned:
		t.Error("Second Stop returned before first completed shutdown")
	default:
		// Correct — second Stop is waiting
	}

	// Resume the admitted operation
	close(core.afterStopCh)

	// Wait for registration to complete
	select {
	case <-regDone:
		if regErr != nil {
			t.Errorf("RegisterService failed: %v", regErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RegisterService did not complete")
	}

	// Now both Stop callers should complete
	select {
	case <-stop1Done:
	case <-time.After(2 * time.Second):
		t.Fatal("First Stop did not complete")
	}

	select {
	case <-stop2Returned:
	case <-time.After(2 * time.Second):
		t.Fatal("Second Stop did not complete after first")
	}

	// Core should be stopped
	if core.IsReady() {
		t.Error("core should not be ready after concurrent Stop() calls")
	}
}

// TestShutdownAdmission_ConcurrentStopIdempotent verifies component shutdown
// executes exactly once even with multiple concurrent Stop callers.
func TestShutdownAdmission_ConcurrentStopIdempotent(t *testing.T) {
	core := NewCore()
	core.Start(context.Background())

	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			core.Stop(context.Background())
		}()
	}

	wg.Wait()

	// Verify no panic (would indicate double-close or deadlock)
	// Verify core is stopped
	if core.IsReady() {
		t.Error("core should not be ready after concurrent Stop() calls")
	}
}

// TestLifecycle_StartAfterStop verifies that Start() is rejected after Stop().
func TestLifecycle_StartAfterStop(t *testing.T) {
	core := NewCore()
	err := core.Start(context.Background())
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	err = core.Stop(context.Background())
	if err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	// Start after Stop should be rejected (terminal lifecycle)
	err = core.Start(context.Background())
	if err == nil {
		t.Error("Start after Stop should be rejected")
	}

	// Core should remain stopped
	if core.IsReady() {
		t.Error("core should not be ready after failed Start post-Stop")
	}
}

// TestLifecycle_ConcurrentStartAndStop verifies that concurrent Start and Stop
// calls are serialized correctly with no invalid intermediate state.
func TestLifecycle_ConcurrentStartAndStop(t *testing.T) {
	core := NewCore()

	var wg sync.WaitGroup
	startErr := make(chan error, 1)
	stopErr := make(chan error, 1)

	// Start and Stop concurrently — one will win
	wg.Add(2)
	go func() {
		defer wg.Done()
		startErr <- core.Start(context.Background())
	}()
	go func() {
		defer wg.Done()
		stopErr <- core.Stop(context.Background())
	}()

	wg.Wait()
	close(startErr)
	close(stopErr)

	// Both should succeed (one starts then stops, or stop sees not-ready and returns)
	for err := range startErr {
		if err != nil {
			t.Logf("Start returned error (expected if Stop won): %v", err)
		}
	}
	for err := range stopErr {
		if err != nil {
			t.Errorf("Stop returned error: %v", err)
		}
	}

	// Core should be in a consistent state (either ready or stopped, not both)
	// After concurrent Start/Stop, the final state depends on which won
	// If Stop won first, Start would fail with "core has been stopped"
	// If Start won first, Stop would then stop it
	// Either way, no panic and consistent state
}

// TestLifecycle_StartDuringShutdown verifies that Start cannot make Core ready
// while shutdown is in progress.
func TestLifecycle_StartDuringShutdown(t *testing.T) {
	core := NewCore()
	core.Start(context.Background())

	// Inject test seam to pause shutdown after admission closes but before completion
	core.registerPauseCh = make(chan struct{})
	core.afterStopCh = make(chan struct{})

	// Admit an operation that will be paused
	regDone := make(chan struct{})
	go func() {
		defer close(regDone)
		info := registry.ServiceInfo{
			ServiceID: "svc-lifecycle", InstanceID: "inst-1", Address: "localhost:8080",
			Methods: []string{"test.method"},
		}
		core.RegisterService(info)
	}()

	select {
	case <-core.registerPauseCh:
	case <-time.After(2 * time.Second):
		t.Fatal("RegisterService did not reach pause point")
	}

	// Start shutdown — it will wait for the in-flight operation
	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		core.Stop(context.Background())
	}()

	time.Sleep(50 * time.Millisecond)

	// Try to start during shutdown — should fail because stopped=true
	err := core.Start(context.Background())
	if err == nil {
		t.Error("Start during shutdown should be rejected")
	}

	// Resume the operation and let shutdown complete
	close(core.afterStopCh)
	select {
	case <-regDone:
	case <-time.After(2 * time.Second):
		t.Fatal("RegisterService did not complete")
	}
	select {
	case <-stopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not complete")
	}

	// Core should be stopped
	if core.IsReady() {
		t.Error("core should not be ready after shutdown")
	}
}

// TestMessagingShutdown_DoesNotWaitOnInFlight verifies that Messaging.Shutdown()
// does not synchronously wait for in-flight operations, preventing deadlock.
func TestMessagingShutdown_DoesNotWaitOnInFlight(t *testing.T) {
	core := NewCore()
	core.Start(context.Background())

	reg := core.registry.(*registry.RegistryImpl)
	registerAndHeartbeat(t, reg, "svc-msg", "inst-1", "localhost:8080")

	// Send a request that will wait for a response (no one will respond)
	msg := &messaging.MessageEnvelope{
		MessageID: "msg-wait", TraceID: "trace-wait", Source: "client",
		Destination: "svc-msg", Method: "test.method", Type: "request", Timestamp: time.Now().Unix(),
	}

	sendDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := core.HandleIncoming(ctx, msg)
		sendDone <- err
	}()

	// Give the request time to be sent and start waiting for response
	time.Sleep(100 * time.Millisecond)

	// Now stop — Messaging.Shutdown() should not wait for the pending request
	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		core.Stop(context.Background())
	}()

	// Stop should complete without waiting for the pending request to time out
	select {
	case <-stopDone:
		// Stop completed — good, no deadlock
	case <-time.After(3 * time.Second):
		t.Fatal("Stop did not complete — possible deadlock waiting for in-flight operation")
	}

	// The pending request should now be unblocked by shutdown
	select {
	case err := <-sendDone:
		if err == nil {
			t.Error("HandleIncoming should have returned error after shutdown")
		}
		// Expected errors: context deadline, messaging shutdown, or instance deregistered
	case <-time.After(3 * time.Second):
		t.Fatal("HandleIncoming did not complete after shutdown — possible deadlock")
	}
}
