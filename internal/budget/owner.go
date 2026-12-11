package budget

import "sync/atomic"

// Owner tracks a physical memory reservation against a Tracker.
//
// An Owner is the single source of truth for one physical reservation.
// It can be retained by any number of queue entries (each subscriber that
// references the same physical payload backing bytes holds one reference).
// The reservation is released exactly once, when the last reference is
// released or when the owner is rolled back before any entry retained it.
//
// Owner is safe for concurrent use. The final release uses an atomic flag so
// a reservation cannot be released more than once, even under concurrent
// dequeue and queue-removal paths.
type Owner struct {
	tracker *Tracker
	amount  int64
	refs    atomic.Int32
	once    atomic.Bool
}

// Reserve acquires a new Owner reservation from the tracker.
// Returns nil when the tracker is nil (unlimited budget) — callers must treat a
// nil owner as a no-op (no reservation to manage).
// Returns nil (without mutating accounting) when the reservation is rejected.
func Reserve(tracker *Tracker, amount int64) *Owner {
	if tracker == nil {
		return nil
	}
	if amount < 0 {
		return nil
	}
	if amount == 0 {
		// Zero amounts are an explicit no-op. Still return a non-nil owner so
		// callers can follow a uniform retain/release path without nil checks.
		return &Owner{tracker: tracker, amount: 0}
	}
	if !tracker.Reserve(amount) {
		return nil
	}
	return &Owner{tracker: tracker, amount: amount}
}

// Retain acquires one reference to the reservation.
// Must be called exactly once per enqueued queue entry that owns the payload.
// A nil owner is a no-op.
func (o *Owner) Retain() {
	if o == nil {
		return
	}
	o.refs.Add(1)
}

// ReleaseRef releases one reference. When the last reference is gone, the
// physical reservation is released from the tracker exactly once.
// A nil owner is a no-op.
func (o *Owner) ReleaseRef() {
	if o == nil {
		return
	}
	n := o.refs.Add(-1)
	if n <= 0 {
		// Last reference (or a duplicate release) — clamp the counter back to
		// zero and release the reservation exactly once.
		for {
			cur := o.refs.Load()
			if cur >= 0 {
				break
			}
			if o.refs.CompareAndSwap(cur, 0) {
				break
			}
		}
		o.releaseOnce()
	}
}

// ReleaseAll releases the reservation without holding any reference.
// Used when a reservation is acquired but no queue entry ends up retaining it
// (e.g., every fan-out attempt failed). Idempotent.
func (o *Owner) ReleaseAll() {
	if o == nil {
		return
	}
	o.releaseOnce()
}

// Refs returns the number of live references currently held.
func (o *Owner) Refs() int {
	if o == nil {
		return 0
	}
	return int(o.refs.Load())
}

func (o *Owner) releaseOnce() {
	if o.once.CompareAndSwap(false, true) {
		o.tracker.Release(o.amount)
	}
}
