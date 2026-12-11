package budget

import (
	"fmt"
	"sync/atomic"
)

// Tracker tracks aggregate resource usage against a budget limit.
// Uses atomic operations for thread-safe concurrent access.
//
// Semantics:
//   - Negative reservation amounts are rejected (no accounting mutation).
//   - Zero amounts are an explicit no-op that succeeds.
//   - Release with amount <= 0 is an explicit no-op.
//   - Release is clamped: it cannot reduce current usage below zero and
//     cannot increase available capacity beyond the configured limit.
type Tracker struct {
	limit     int64 // Budget limit in bytes
	current   atomic.Int64
	available atomic.Int64
}

// NewTracker creates a new budget tracker with the specified limit.
func NewTracker(limit int64) *Tracker {
	t := &Tracker{limit: limit}
	t.available.Store(limit)
	return t
}

// Reserve attempts to reserve the specified amount from the budget.
// Returns true if successful, false if budget would be exceeded.
// Returns true as a no-op for zero-amount requests; rejects negative amounts.
// Uses atomic compare-and-swap for lock-free thread-safe reservation.
// Failed reservations do not mutate accounting.
func (t *Tracker) Reserve(amount int64) bool {
	if amount < 0 {
		return false
	}
	if amount == 0 {
		return true
	}
	for {
		avail := t.available.Load()
		if avail < amount {
			return false
		}
		if t.available.CompareAndSwap(avail, avail-amount) {
			t.current.Add(amount)
			return true
		}
	}
}

// Release returns the specified amount back to the budget.
// Release cannot underflow accounting or exceed the configured limit.
// Zero and negative amounts are explicit no-ops.
func (t *Tracker) Release(amount int64) {
	if amount <= 0 {
		return
	}
	for {
		cur := t.current.Load()
		if cur <= 0 {
			// Nothing was reserved (or double release). Clamp: do not go below zero.
			if t.current.CompareAndSwap(cur, 0) {
				break
			}
			continue
		}
		newCur := cur - amount
		if newCur < 0 {
			newCur = 0
		}
		if t.current.CompareAndSwap(cur, newCur) {
			break
		}
	}
	for {
		avail := t.available.Load()
		if avail >= t.limit {
			// Available already at the limit; do not exceed it.
			return
		}
		newAvail := avail + amount
		if newAvail > t.limit {
			newAvail = t.limit
		}
		if t.available.CompareAndSwap(avail, newAvail) {
			return
		}
	}
}

// CurrentUsage returns the current amount reserved from the budget.
func (t *Tracker) CurrentUsage() int64 {
	return t.current.Load()
}

// Available returns the remaining available budget.
func (t *Tracker) Available() int64 {
	return t.available.Load()
}

// Limit returns the total budget limit.
func (t *Tracker) Limit() int64 {
	return t.limit
}

// Exceeded returns true if current usage exceeds the limit.
// This should never happen with correct Reserve/Release usage.
func (t *Tracker) Exceeded() bool {
	return t.current.Load() > t.limit
}

// ErrorBudgetExceeded creates a budget exceeded error message.
func (t *Tracker) ErrorBudgetExceeded() error {
	return fmt.Errorf("budget exceeded: current %d, limit %d", t.CurrentUsage(), t.Limit())
}
