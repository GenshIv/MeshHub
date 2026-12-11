package messaging

import "sync/atomic"

// Slot states of the in-flight capacity array.
const (
	slotFree     uint32 = 0
	slotInFlight uint32 = 1
)

// DefaultInflightCapacity is the structural bound on concurrent in-flight
// request exchanges when no override is configured. Every in-flight exchange
// occupies exactly one slot, so the array size is also the request path's
// memory bound (slots × the per-message body limit).
const DefaultInflightCapacity = 65536

// capacity is a fixed, pre-allocated array of CAS slots — the only in-flight
// structure of the request path. A request claims one slot (FREE→IN_FLIGHT by
// CAS) for the duration of its synchronous push and releases it on completion
// (IN_FLIGHT→FREE). The array size is a structural memory bound and the only
// backpressure signal: when every slot is occupied, new requests are rejected
// with ErrCapacityExhausted instead of being buffered, queued, or arbitrated.
//
// There are no maps, no mutexes, no channels, and no per-request allocation:
// acquisition is a lock-free cursor probe guarded by per-slot CAS, and the
// response wait is the synchronous push call itself — a slot never blocks,
// never carries a request reference, and is never addressed by an external
// token, so there is nothing to look up, validate, or clean up after use.
type capacity struct {
	slots  []atomic.Uint32
	cursor atomic.Uint64
}

// newCapacity creates the slot array with n slots (the default when n <= 0).
func newCapacity(n int) *capacity {
	if n <= 0 {
		n = DefaultInflightCapacity
	}
	return &capacity{slots: make([]atomic.Uint32, n)}
}

// Len returns the number of slots — the structural in-flight bound.
func (c *capacity) Len() int { return len(c.slots) }

// acquire claims a free slot and reports its index. It returns ok=false when
// every slot is in flight: the structural limit is reached and the caller
// must reject the request rather than buffer or wait for it.
//
// The cursor advances atomically so concurrent claimers start their probe at
// different offsets; overlapping probes are safe because each slot changes
// state through CAS exactly once. The probe is O(1) while free slots are
// common and degrades to a full scan — then to ok=false — as the array fills.
func (c *capacity) acquire() (int, bool) {
	n := len(c.slots)
	start := int((c.cursor.Add(1) - 1) % uint64(n))
	for i := 0; i < n; i++ {
		idx := (start + i) % n
		if c.slots[idx].CompareAndSwap(slotFree, slotInFlight) {
			return idx, true
		}
	}
	return 0, false
}

// release returns the slot at idx to the free pool. It is one-shot by
// construction: only the IN_FLIGHT→FREE CAS can succeed, so a duplicate
// release is a harmless no-op and a slot can never be freed twice.
func (c *capacity) release(idx int) {
	c.slots[idx].CompareAndSwap(slotInFlight, slotFree)
}
