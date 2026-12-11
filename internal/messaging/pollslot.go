package messaging

import (
	"strconv"
	"sync"

	"meshhub/internal/budget"
)

// requestHandoff is a request carried directly to a destination's poll slot.
// It is the request/response counterpart of a queue entry: the owner is the
// sender's memory-budget reference, retained by the handoff when it lands in
// the mailbox and released exactly once when the destination's poller takes
// the request (or when the slot is sealed before delivery).
type requestHandoff struct {
	msg   *MessageEnvelope
	owner *budget.Owner
}

// pollSlot is the request/response delivery mailbox for one
// (service, instance, generation) identity. There is deliberately NO queue
// behind it: the request path is realtime, so at most ONE request can be
// outstanding per destination generation. A sender whose handoff finds the
// mailbox occupied gets ErrDestinationBusy — backpressure instead of
// buffering. The done channel closes when the slot is sealed (instance
// deregistered or messaging shutdown) so parked pollers wake up immediately
// instead of waiting out their poll window.
//
// The mailbox also covers the responder's re-poll gap: a request handed off
// while the responder is between polls waits here (not in a queue) until the
// responder's next poll parks and takes it.
type pollSlot struct {
	mu      sync.Mutex
	mailbox chan *requestHandoff // buffered(1): at most one outstanding request
	sealed  bool
	done    chan struct{} // closed when the slot is sealed
}

func newPollSlot() *pollSlot {
	return &pollSlot{
		mailbox: make(chan *requestHandoff, 1),
		done:    make(chan struct{}),
	}
}

// put hands a request to the mailbox without ever blocking. On success the
// handoff's owner reference is retained under the same lock, so a concurrent
// seal can only ever observe a fully committed handoff. A sealed slot reports
// ErrInstanceDeregistered; an occupied mailbox reports ErrDestinationBusy.
func (s *pollSlot) put(h *requestHandoff) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.sealed {
		return ErrInstanceDeregistered
	}
	select {
	case s.mailbox <- h:
		if h.owner != nil {
			h.owner.Retain()
		}
		return nil
	default:
		return ErrDestinationBusy
	}
}

// take removes a waiting request from the mailbox without blocking. Returns
// nil when the mailbox is empty. The caller must release the handoff's owner
// reference after delivering the message.
func (s *pollSlot) take() *requestHandoff {
	select {
	case h := <-s.mailbox:
		return h
	default:
		return nil
	}
}

// seal marks the slot sealed, wakes every parked poller, and releases the
// budget reference of any request still waiting in the mailbox. Sealing is
// idempotent and never blocks.
func (s *pollSlot) seal() {
	s.mu.Lock()
	if s.sealed {
		s.mu.Unlock()
		return
	}
	s.sealed = true
	s.mu.Unlock()

	// Wake parked pollers before draining: a poller that wakes on done and
	// re-checks observes the slot as terminal.
	close(s.done)

	for {
		select {
		case h := <-s.mailbox:
			if h.owner != nil {
				h.owner.ReleaseRef()
			}
		default:
			return
		}
	}
}

// isSealed reports whether the slot has been sealed.
func (s *pollSlot) isSealed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sealed
}

// pollSlotRegistry owns the delivery mailboxes keyed by
// service:instance:generation. Sealed slots are always removed from the map
// (so the registry never holds a sealed slot), and registration generations
// are monotonic, so a key is never reused across registrations.
type pollSlotRegistry struct {
	mu    sync.Mutex
	slots map[string]*pollSlot
}

func newPollSlotRegistry() *pollSlotRegistry {
	return &pollSlotRegistry{slots: make(map[string]*pollSlot)}
}

func pollSlotKey(serviceID, instanceID string, generation uint64) string {
	return serviceID + ":" + instanceID + ":" + strconv.FormatUint(generation, 10)
}

// getOrCreate returns the live slot for the identity, creating it on first
// use. Both the sender (DeliverRequest) and the poller (parkForDelivery)
// create slots, so whichever side arrives first owns the mailbox.
func (r *pollSlotRegistry) getOrCreate(serviceID, instanceID string, generation uint64) *pollSlot {
	key := pollSlotKey(serviceID, instanceID, generation)

	r.mu.Lock()
	defer r.mu.Unlock()

	if s, ok := r.slots[key]; ok {
		return s
	}
	s := newPollSlot()
	r.slots[key] = s
	return s
}

// removeAndSeal seals the slot for the exact generation and drops it from the
// registry.
func (r *pollSlotRegistry) removeAndSeal(serviceID, instanceID string, generation uint64) {
	key := pollSlotKey(serviceID, instanceID, generation)

	r.mu.Lock()
	s, ok := r.slots[key]
	delete(r.slots, key)
	r.mu.Unlock()

	if ok {
		s.seal()
	}
}

// sealInstance seals every slot of an instance across all generations
// (wildcard deregistration).
func (r *pollSlotRegistry) sealInstance(serviceID, instanceID string) {
	prefix := serviceID + ":" + instanceID + ":"

	r.mu.Lock()
	victims := make([]*pollSlot, 0, 4)
	for key, s := range r.slots {
		if len(key) >= len(prefix) && key[:len(prefix)] == prefix {
			victims = append(victims, s)
			delete(r.slots, key)
		}
	}
	r.mu.Unlock()

	for _, s := range victims {
		s.seal()
	}
}

// sealAll seals every slot (messaging shutdown).
func (r *pollSlotRegistry) sealAll() {
	r.mu.Lock()
	victims := make([]*pollSlot, 0, len(r.slots))
	for key, s := range r.slots {
		victims = append(victims, s)
		delete(r.slots, key)
	}
	r.mu.Unlock()

	for _, s := range victims {
		s.seal()
	}
}

// SlotCount returns the number of live slots (for testing/monitoring).
func (r *pollSlotRegistry) SlotCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.slots)
}
