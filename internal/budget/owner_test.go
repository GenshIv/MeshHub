package budget

import (
	"sync"
	"testing"
)

// ---- Tracker edge cases (Stage 8.2.5.2) ----

func TestTracker_NegativeRejected(t *testing.T) {
	tracker := NewTracker(1000)
	if tracker.Reserve(-1) {
		t.Error("negative reservation must be rejected")
	}
	if tracker.Reserve(-100) {
		t.Error("negative reservation must be rejected")
	}
	if tracker.CurrentUsage() != 0 {
		t.Errorf("expected current usage 0, got %d", tracker.CurrentUsage())
	}
	if tracker.Available() != 1000 {
		t.Errorf("expected available 1000, got %d", tracker.Available())
	}
}

func TestTracker_ZeroExplicitNoOp(t *testing.T) {
	tracker := NewTracker(1000)
	if !tracker.Reserve(0) {
		t.Error("zero reservation must be accepted as an explicit no-op")
	}
	if tracker.CurrentUsage() != 0 {
		t.Errorf("expected current usage 0, got %d", tracker.CurrentUsage())
	}
	tracker.Release(0)
	if tracker.CurrentUsage() != 0 || tracker.Available() != 1000 {
		t.Errorf("zero release must be a no-op, got usage %d available %d", tracker.CurrentUsage(), tracker.Available())
	}
}

func TestTracker_ReleaseUnderflowClamps(t *testing.T) {
	tracker := NewTracker(1000)
	// Release more than was ever reserved — counters must clamp, never go negative.
	tracker.Release(500)
	if tracker.CurrentUsage() != 0 {
		t.Errorf("expected current usage clamped to 0, got %d", tracker.CurrentUsage())
	}
	if tracker.Available() != 1000 {
		t.Errorf("expected available clamped to 1000, got %d", tracker.Available())
	}
}

func TestTracker_ReleaseOverflowClamps(t *testing.T) {
	tracker := NewTracker(1000)
	tracker.Reserve(400)
	// Release more than held — must clamp at zero, available never exceeds limit.
	tracker.Release(900)
	if tracker.CurrentUsage() != 0 {
		t.Errorf("expected current usage 0 after over-release, got %d", tracker.CurrentUsage())
	}
	if tracker.Available() != 1000 {
		t.Errorf("expected available clamped to 1000 (limit), got %d", tracker.Available())
	}
}

func TestTracker_ReleaseSingleExact(t *testing.T) {
	tracker := NewTracker(1000)
	tracker.Reserve(300)
	tracker.Release(300)
	if tracker.CurrentUsage() != 0 || tracker.Available() != 1000 {
		t.Errorf("expected exact release, got usage %d available %d", tracker.CurrentUsage(), tracker.Available())
	}
}

// ---- Owner exactly-once release (Stage 8.2.5.2) ----

func TestOwner_NilTrackerIsNoop(t *testing.T) {
	o := Reserve(nil, 1000)
	if o != nil {
		t.Error("nil tracker must yield nil owner (unlimited)")
	}
	// All operations are safe no-ops on nil owner.
	o.Retain()
	o.ReleaseRef()
	o.ReleaseAll()
	if o.Refs() != 0 {
		t.Error("nil owner refs must be 0")
	}
}

func TestOwner_RejectedReservationYieldsNil(t *testing.T) {
	tracker := NewTracker(100)
	tracker.Reserve(80)
	o := Reserve(tracker, 50)
	if o != nil {
		t.Error("rejected reservation must yield nil owner")
	}
	if tracker.CurrentUsage() != 80 {
		t.Errorf("rejected reservation must not mutate accounting, got %d", tracker.CurrentUsage())
	}
}

func TestOwner_ZeroAmountIsExplicitNoop(t *testing.T) {
	tracker := NewTracker(1000)
	o := Reserve(tracker, 0)
	if o == nil {
		t.Fatal("zero amount must return an explicit owner")
	}
	o.Retain()
	o.ReleaseRef()
	if tracker.CurrentUsage() != 0 {
		t.Errorf("expected zero usage, got %d", tracker.CurrentUsage())
	}
	o.ReleaseAll() // idempotent
	if tracker.CurrentUsage() != 0 {
		t.Errorf("expected zero usage after ReleaseAll, got %d", tracker.CurrentUsage())
	}
}

func TestOwner_ExactlyOnceRelease(t *testing.T) {
	tracker := NewTracker(1000)
	o := Reserve(tracker, 400)
	if o == nil {
		t.Fatal("expected owner")
	}
	if tracker.CurrentUsage() != 400 {
		t.Fatalf("expected usage 400, got %d", tracker.CurrentUsage())
	}

	// Retain once and fully release — reservation released exactly once.
	o.Retain()
	o.ReleaseRef()
	if tracker.CurrentUsage() != 0 {
		t.Errorf("expected usage 0 after release, got %d", tracker.CurrentUsage())
	}
	if o.Refs() != 0 {
		t.Errorf("expected refs 0, got %d", o.Refs())
	}

	// Duplicate release must not release again (clamp refs back to 0).
	o.ReleaseRef()
	o.ReleaseRef()
	if tracker.CurrentUsage() != 0 {
		t.Errorf("double release must not corrupt accounting, got %d", tracker.CurrentUsage())
	}
	if tracker.Available() != 1000 {
		t.Errorf("expected available 1000, got %d", tracker.Available())
	}
	// Idempotent ReleaseAll after release must not double-release.
	o.ReleaseAll()
	if tracker.CurrentUsage() != 0 || tracker.Available() != 1000 {
		t.Errorf("ReleaseAll after release must be a no-op, got usage %d available %d", tracker.CurrentUsage(), tracker.Available())
	}
}

func TestOwner_RetainReleaseRefCounting(t *testing.T) {
	tracker := NewTracker(1000)
	o := Reserve(tracker, 400)

	// Two subscribers sharing one physical payload — one reservation, two refs.
	o.Retain()
	o.Retain()
	if o.Refs() != 2 {
		t.Errorf("expected 2 refs, got %d", o.Refs())
	}
	o.ReleaseRef()
	if o.Refs() != 1 {
		t.Errorf("expected 1 ref after first release, got %d", o.Refs())
	}
	if tracker.CurrentUsage() != 400 {
		t.Errorf("reservation must stay held while refs remain, got %d", tracker.CurrentUsage())
	}
	o.ReleaseRef()
	if o.Refs() != 0 {
		t.Errorf("expected 0 refs, got %d", o.Refs())
	}
	if tracker.CurrentUsage() != 0 {
		t.Errorf("reservation must release when last ref is gone, got %d", tracker.CurrentUsage())
	}
}

func TestOwner_ReleaseAllWithoutRetain(t *testing.T) {
	tracker := NewTracker(1000)
	o := Reserve(tracker, 300)
	o.ReleaseAll() // no refs ever held — release immediately
	if tracker.CurrentUsage() != 0 {
		t.Errorf("expected usage 0, got %d", tracker.CurrentUsage())
	}
	o.ReleaseAll() // double release — exactly once
	if tracker.Available() != 1000 {
		t.Errorf("expected available 1000, got %d", tracker.Available())
	}
}

func TestOwner_ConcurrentReleaseExactlyOnce(t *testing.T) {
	tracker := NewTracker(1000)
	o := Reserve(tracker, 500)

	const goroutines = 20
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			o.Retain()
		}()
	}
	wg.Wait()
	if o.Refs() != goroutines {
		t.Fatalf("expected %d refs, got %d", goroutines, o.Refs())
	}

	// Release the last reference twice from different goroutines — release once.
	wg = sync.WaitGroup{}
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			o.ReleaseRef()
		}()
	}
	wg.Wait()
	if tracker.CurrentUsage() != 0 {
		t.Errorf("expected usage 0 after all refs released, got %d", tracker.CurrentUsage())
	}
	if tracker.Available() != 1000 {
		t.Errorf("expected available 1000, got %d", tracker.Available())
	}
}
