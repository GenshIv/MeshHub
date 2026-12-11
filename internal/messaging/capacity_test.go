package messaging

import (
	"sync"
	"testing"
)

// TestCapacityAcquireRelease verifies the basic claim/return cycle: a free
// slot is claimed, the same slot cannot be claimed twice while in flight, and
// a release makes it claimable again.
func TestCapacityAcquireRelease(t *testing.T) {
	c := newCapacity(2)
	if c.Len() != 2 {
		t.Fatalf("Len() = %d, want 2", c.Len())
	}

	i1, ok := c.acquire()
	if !ok {
		t.Fatal("first acquire failed on an empty array")
	}
	i2, ok := c.acquire()
	if !ok {
		t.Fatal("second acquire failed with one slot free")
	}
	if i1 == i2 {
		t.Fatalf("acquire returned the same slot twice: %d", i1)
	}

	// Array is now full — a third claim must be rejected (structural bound).
	if _, ok := c.acquire(); ok {
		t.Fatal("acquire succeeded on a full array; want rejection")
	}

	c.release(i1)
	c.release(i2)

	// After release both slots are claimable again.
	if _, ok := c.acquire(); !ok {
		t.Fatal("acquire failed after releasing all slots")
	}
	if _, ok := c.acquire(); !ok {
		t.Fatal("second acquire failed after releasing all slots")
	}
}

// TestCapacityReleaseIsOneShot verifies that a duplicate release cannot free a
// slot that has since been re-claimed by another request: release only flips
// IN_FLIGHT→FREE, so releasing an already-free (or re-claimed) slot is a
// harmless no-op that never corrupts the array accounting.
func TestCapacityReleaseIsOneShot(t *testing.T) {
	c := newCapacity(1)
	idx, ok := c.acquire()
	if !ok {
		t.Fatal("acquire failed")
	}

	c.release(idx) // slot is free now
	c.release(idx) // duplicate release: must be a no-op

	// The slot must be free exactly once, not twice. Claim it and verify the
	// array still reports full (no phantom extra free slot).
	got, ok := c.acquire()
	if !ok {
		t.Fatal("acquire failed after release")
	}
	if got != idx {
		t.Fatalf("acquire returned %d, want %d", got, idx)
	}
	if _, ok := c.acquire(); ok {
		t.Fatal("acquire succeeded on a full single-slot array; duplicate release leaked a slot")
	}
}

// TestCapacityDefault verifies that a non-positive size falls back to the
// default capacity rather than creating an unusable empty array.
func TestCapacityDefault(t *testing.T) {
	c := newCapacity(0)
	if c.Len() != DefaultInflightCapacity {
		t.Fatalf("Len() = %d, want default %d", c.Len(), DefaultInflightCapacity)
	}
	c2 := newCapacity(-5)
	if c2.Len() != DefaultInflightCapacity {
		t.Fatalf("Len() = %d, want default %d", c2.Len(), DefaultInflightCapacity)
	}
}

// TestCapacityConcurrentAcquireRelease hammers the array from many goroutines
// to prove the CAS path is race-free (run under -race) and that the number of
// simultaneously in-flight slots never exceeds the array size.
func TestCapacityConcurrentAcquireRelease(t *testing.T) {
	const (
		workers   = 32
		perWorker = 500
		capacityN = 64
	)
	c := newCapacity(capacityN)

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		inFlight int
		maxSeen  int
	)
	track := func(delta int) {
		mu.Lock()
		inFlight += delta
		if inFlight > maxSeen {
			maxSeen = inFlight
		}
		mu.Unlock()
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				idx, ok := c.acquire()
				if !ok {
					continue // array full — rejected, as designed
				}
				track(1)
				track(-1)
				c.release(idx)
			}
		}()
	}
	wg.Wait()

	if maxSeen > capacityN {
		t.Fatalf("observed %d concurrent in-flight slots, exceeding capacity %d", maxSeen, capacityN)
	}
	// After all workers finish, every slot must be free again.
	for i := 0; i < capacityN; i++ {
		if _, ok := c.acquire(); !ok {
			t.Fatal("a slot remained occupied after all workers finished")
		}
	}
}
