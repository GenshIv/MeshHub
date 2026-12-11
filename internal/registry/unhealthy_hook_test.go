package registry

import (
	"testing"
	"time"
)

// forceStale moves an instance's LastHeartbeat far enough into the past that
// the next checkStaleHeartbeats pass marks it unhealthy. Register stamps
// LastHeartbeat=now, so the test manipulates the clock directly for
// determinism instead of sleeping past the timeout.
func forceStale(r *RegistryImpl, serviceID, instanceID string) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	info := r.services[serviceID][instanceID]
	info.LastHeartbeat = time.Now().Add(-time.Hour)
	return info.Generation
}

// TestCheckStaleHeartbeatsFiresUnhealthyHook verifies that marking an instance
// StateUnhealthy invokes the unhealthy hook exactly once with that instance's
// identity and current generation. This is the trigger for the silent-death
// release path: core wires the hook to messaging.HandleInstanceUnhealthy, which
// cancels the in-flight request legs pinned to a responder that stopped
// heartbeating (and may never answer again).
func TestCheckStaleHeartbeatsFiresUnhealthyHook(t *testing.T) {
	reg := NewRegistry(100 * time.Millisecond)
	// No Start(): call checkStaleHeartbeats directly so the test is deterministic
	// and does not depend on the 1s-granularity background ticker.

	var fired int
	var gotService, gotInstance string
	var gotGen uint64
	reg.SetUnhealthyHook(func(serviceID, instanceID string, generation uint64) {
		fired++
		gotService, gotInstance, gotGen = serviceID, instanceID, generation
	})

	if err := reg.Register(ServiceInfo{ServiceID: "echo", InstanceID: "echo-1", Address: "localhost:9"}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	wantGen := forceStale(reg, "echo", "echo-1")

	reg.checkStaleHeartbeats()

	if fired != 1 {
		t.Fatalf("unhealthy hook fired %d times, want 1", fired)
	}
	if gotService != "echo" || gotInstance != "echo-1" || gotGen != wantGen {
		t.Errorf("hook args = (%q,%q,%d), want (%q,%q,%d)", gotService, gotInstance, gotGen, "echo", "echo-1", wantGen)
	}
	if st, _ := reg.GetService("echo", "echo-1"); st.State != StateUnhealthy {
		t.Errorf("state after check = %s, want unhealthy", st.State)
	}

	// A second pass must not re-fire: the instance is already unhealthy, so the
	// transition guard skips it (the hook fires on the edge, not every tick).
	reg.checkStaleHeartbeats()
	if fired != 1 {
		t.Errorf("unhealthy hook fired %d times after a second pass, want still 1 (no re-fire while unhealthy)", fired)
	}
}

// TestCheckStaleHeartbeatsNilHook is a regression guard: the checker must not
// panic when no hook is configured (the default — every registry test, and any
// deployment that does not wire messaging, leaves it nil) and must still mark
// the instance unhealthy.
func TestCheckStaleHeartbeatsNilHook(t *testing.T) {
	reg := NewRegistry(50 * time.Millisecond)
	if err := reg.Register(ServiceInfo{ServiceID: "echo", InstanceID: "echo-1"}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	forceStale(reg, "echo", "echo-1")

	// No SetUnhealthyHook call.
	reg.checkStaleHeartbeats()

	if st, _ := reg.GetService("echo", "echo-1"); st.State != StateUnhealthy {
		t.Errorf("state = %s, want unhealthy", st.State)
	}
}

// TestCheckStaleHeartbeatsFiresHookOutsideLock verifies the hook is invoked
// after the registry lock is released, not under it. The hook re-enters the
// registry (GetService takes the read lock); if checkStaleHeartbeats still held
// r.mu, that re-entry would deadlock on the non-reentrant mutex. The messaging
// listener does not re-enter, but firing outside the lock keeps the hook safe
// to compose and avoids any registry↔messaging lock-order inversion.
func TestCheckStaleHeartbeatsFiresHookOutsideLock(t *testing.T) {
	reg := NewRegistry(50 * time.Millisecond)

	done := make(chan struct{})
	reg.SetUnhealthyHook(func(serviceID, instanceID string, generation uint64) {
		_, _ = reg.GetService(serviceID, instanceID) // re-enter; deadlocks if fired under r.mu
		close(done)
	})

	if err := reg.Register(ServiceInfo{ServiceID: "echo", InstanceID: "echo-1"}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	forceStale(reg, "echo", "echo-1")

	go reg.checkStaleHeartbeats()
	select {
	case <-done:
		// Hook completed and was able to re-enter — the lock was released first.
	case <-time.After(2 * time.Second):
		t.Fatal("hook did not complete: possible deadlock (fired while holding the registry lock)")
	}
}
