package core

import (
	"context"
	"sync"
	"testing"
	"time"

	"meshhub/internal/messaging"
	"meshhub/internal/registry"
)

// TestShutdown_A_RegisterWinsBeforeStop
// Registration commits before Stop is allowed to proceed.
func TestShutdown_A_RegisterWinsBeforeStop(t *testing.T) {
	c := NewCore()
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}

	// Register first
	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
		Address:    "localhost:8080",
		Methods:    []string{"test"},
	}
	if err := c.RegisterService(info); err != nil {
		t.Fatalf("registration failed: %v", err)
	}

	// Verify registration succeeded
	svcInfo, ok := c.GetService("svc-a", "inst-1")
	if !ok || svcInfo.Generation == 0 {
		t.Fatal("registration did not succeed or generation not assigned")
	}

	// Now stop — should clean up the registration
	if err := c.Stop(context.Background()); err != nil {
		t.Fatalf("stop failed: %v", err)
	}

	// After stop, service should not be accessible
	if _, ok := c.GetService("svc-a", "inst-1"); ok {
		t.Error("service still accessible after stop")
	}
}

// TestShutdown_B_StopWinsBeforeRegister
// Stop closes admission boundary before RegisterService proceeds.
func TestShutdown_B_StopWinsBeforeRegister(t *testing.T) {
	c := NewCore()
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}

	// Stop immediately
	if err := c.Stop(context.Background()); err != nil {
		t.Fatalf("stop failed: %v", err)
	}

	// Now try to register — should be rejected
	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
		Address:    "localhost:8080",
		Methods:    []string{"test"},
	}
	err := c.RegisterService(info)
	if err == nil {
		t.Error("registration succeeded after stop — expected rejection")
	}
}

// TestShutdown_C_ConcurrentRegisterAndStop
// Uses channel barrier to force concurrent execution.
func TestShutdown_C_ConcurrentRegisterAndStop(t *testing.T) {
	c := NewCore()
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}

	barrier := make(chan struct{})
	registerDone := make(chan error, 1)
	stopDone := make(chan error, 1)

	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
		Address:    "localhost:8080",
		Methods:    []string{"test"},
	}

	// Start registration (will block at barrier)
	go func() {
		<-barrier // Wait for signal to proceed
		err := c.RegisterService(info)
		registerDone <- err
	}()

	// Start stop (will block at barrier)
	go func() {
		<-barrier // Wait for signal to proceed
		err := c.Stop(context.Background())
		stopDone <- err
	}()

	// Release both simultaneously
	close(barrier)

	// Wait for both to complete
	regErr := <-registerDone
	stopErr := <-stopDone

	if stopErr != nil {
		t.Fatalf("stop failed: %v", stopErr)
	}

	// Either registration succeeded (and was cleaned up by stop) or was rejected
	// Both are acceptable outcomes
	if regErr != nil {
		// Registration was rejected — verify no state was created
		if _, ok := c.GetService("svc-a", "inst-1"); ok {
			t.Error("registration rejected but service state exists")
		}
	} else {
		// Registration succeeded — verify it was cleaned up by stop
		if _, ok := c.GetService("svc-a", "inst-1"); ok {
			t.Error("registration succeeded but not cleaned up by stop")
		}
	}
}

// TestShutdown_D_OperationsDuringStop
// Attempts operations while Stop is in progress.
func TestShutdown_D_OperationsDuringStop(t *testing.T) {
	c := NewCore()
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}

	// Register a service first
	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
		Address:    "localhost:8080",
		Methods:    []string{"test"},
	}
	if err := c.RegisterService(info); err != nil {
		t.Fatalf("registration failed: %v", err)
	}

	stopDone := make(chan error, 1)
	go func() {
		err := c.Stop(context.Background())
		stopDone <- err
	}()

	// Give Stop time to start (but not complete)
	time.Sleep(10 * time.Millisecond)

	// Try various operations — should be rejected or fail gracefully
	info2 := registry.ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "inst-2",
		Address:    "localhost:8081",
		Methods:    []string{"test"},
	}
	err := c.RegisterService(info2)
	if err == nil {
		t.Error("registration succeeded during stop")
	}

	<-stopDone
}

// TestShutdown_E_ConcurrentStop
// Multiple Stop calls concurrently.
func TestShutdown_E_ConcurrentStop(t *testing.T) {
	c := NewCore()
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 5)

	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := c.Stop(context.Background())
			errCh <- err
		}()
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			t.Errorf("concurrent stop failed: %v", err)
		}
	}

	// Verify final state is stopped
	if c.IsReady() {
		t.Error("core still ready after concurrent stops")
	}
}

// TestShutdown_F_StartStopInteraction
// Tests Start and Stop interaction.
func TestShutdown_F_StartStopInteraction(t *testing.T) {
	c := NewCore()

	// Start twice — should be idempotent
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("first start failed: %v", err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("second start failed: %v", err)
	}

	if !c.IsReady() {
		t.Error("core not ready after start")
	}

	// Stop twice — should be idempotent
	if err := c.Stop(context.Background()); err != nil {
		t.Fatalf("first stop failed: %v", err)
	}
	if err := c.Stop(context.Background()); err != nil {
		t.Fatalf("second stop failed: %v", err)
	}

	if c.IsReady() {
		t.Error("core still ready after stop")
	}
}

// TestShutdown_G_PendingRequestShutdown
// Request blocked waiting for response, then Stop is called.
func TestShutdown_G_PendingRequestShutdown(t *testing.T) {
	c := NewCore()
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}

	// Register target service
	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
		Address:    "localhost:8080",
		Methods:    []string{"test"},
	}
	if err := c.RegisterService(info); err != nil {
		t.Fatalf("registration failed: %v", err)
	}

	// Send request that will block waiting for response
	req := &messaging.MessageEnvelope{
		MessageID:   "msg-1",
		TraceID:     "trace-1",
		Source:      "client",
		Destination: "svc-a",
		Method:      "test",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	resultCh := make(chan error, 1)
	go func() {
		_, err := c.HandleIncoming(ctx, req)
		resultCh <- err
	}()

	// Wait for request to be enqueued and blocked
	time.Sleep(50 * time.Millisecond)

	// Now stop — should release the pending request
	if err := c.Stop(context.Background()); err != nil {
		t.Fatalf("stop failed: %v", err)
	}

	// Pending request should be released with shutdown error
	select {
	case err := <-resultCh:
		if err == nil {
			t.Error("pending request completed successfully after stop — expected shutdown error")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("pending request not released after stop")
	}
}

// TestShutdown_H_LongPollingShutdown
// Active poller, then Stop is called.
func TestShutdown_H_LongPollingShutdown(t *testing.T) {
	c := NewCore()
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}

	// Register service
	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
		Address:    "localhost:8080",
		Methods:    []string{"test"},
	}
	if err := c.RegisterService(info); err != nil {
		t.Fatalf("registration failed: %v", err)
	}

	// Start long polling (will block)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	pollCh := make(chan error, 1)
	go func() {
		_, err := c.PollQueue(ctx, "svc-a", "inst-1", 2*time.Second)
		pollCh <- err
	}()

	// Wait for poll to start
	time.Sleep(50 * time.Millisecond)

	// Stop — should wake up the poller
	if err := c.Stop(context.Background()); err != nil {
		t.Fatalf("stop failed: %v", err)
	}

	// Poller should be released
	select {
	case err := <-pollCh:
		// Error expected (timeout or shutdown)
		_ = err
	case <-time.After(3 * time.Second):
		t.Fatal("poller not released after stop")
	}
}

// TestShutdown_I_PostShutdownOperations
// After Stop returns, all operations should be rejected.
func TestShutdown_I_PostShutdownOperations(t *testing.T) {
	c := NewCore()
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("failed to start core: %v", err)
	}

	if err := c.Stop(context.Background()); err != nil {
		t.Fatalf("stop failed: %v", err)
	}

	// RegisterService should be rejected
	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
		Address:    "localhost:8080",
		Methods:    []string{"test"},
	}
	if err := c.RegisterService(info); err == nil {
		t.Error("RegisterService succeeded after stop")
	}

	// HandleIncoming should be rejected
	req := &messaging.MessageEnvelope{
		MessageID:   "msg-1",
		TraceID:     "trace-1",
		Source:      "client",
		Destination: "svc-a",
		Method:      "test",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
	}
	ctx := context.Background()
	if _, err := c.HandleIncoming(ctx, req); err == nil {
		t.Error("HandleIncoming succeeded after stop")
	}

	// Subscribe should be rejected
	if err := c.Subscribe("svc-a", "inst-1", "topic"); err == nil {
		t.Error("Subscribe succeeded after stop")
	}

	// Poll should be rejected
	if _, err := c.PollQueue(ctx, "svc-a", "inst-1", 100*time.Millisecond); err == nil {
		t.Error("PollQueue succeeded after stop")
	}
}
