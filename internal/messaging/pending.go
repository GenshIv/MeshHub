package messaging

import (
	"sync"
	"sync/atomic"
)

// PendingState represents the lifecycle state of a pending request.
type PendingState int

const (
	StatePending   PendingState = iota // Waiting for response
	StateCompleted                     // Response received
	StateCancelled                     // Explicitly cancelled
	StateTimedOut                      // Timeout occurred
	StateShutdown                      // Shutdown initiated
)

// Admission carries the per-service admission reservation for one pending
// request. Release is idempotent and fires the release callback exactly once,
// guaranteeing the per-service pending slot is restored at most once for any
// lifecycle path (completion, timeout, cancellation, shutdown, deregistration).
type Admission struct {
	serviceID string
	released  atomic.Bool
	onRelease func(*Admission) // Release callback owned by MessagingImpl
}

// NewAdmission creates a new admission token bound to one pending request.
func NewAdmission(serviceID string, onRelease func(*Admission)) *Admission {
	return &Admission{serviceID: serviceID, onRelease: onRelease}
}

// ServiceID returns the per-service admission key.
func (a *Admission) ServiceID() string {
	if a == nil {
		return ""
	}
	return a.serviceID
}

// Release fires the release callback exactly once. Idempotent and safe to call
// from terminal-state paths repeatedly. A nil admission is a no-op.
func (a *Admission) Release() {
	if a == nil {
		return
	}
	if a.released.CompareAndSwap(false, true) && a.onRelease != nil {
		a.onRelease(a)
	}
}

// PendingRequest represents a request waiting for a response.
type PendingRequest struct {
	Envelope   *MessageEnvelope
	Response   chan *MessageEnvelope // Buffered channel for response delivery
	Done       chan struct{}         // Signaled when request reaches terminal state
	state      PendingState          // Current lifecycle state
	ServiceID  string                // Target service ID (for deregistration cleanup)
	InstanceID string                // Target instance ID (for deregistration cleanup)
	Generation uint64                // Target registration generation (for identity-bound operations)
	admission  *Admission            // Per-service admission token (internal ownership)
}

// NewPendingRequest creates a new pending request entry with destination identity.
func NewPendingRequest(env *MessageEnvelope, serviceID, instanceID string, generation uint64) *PendingRequest {
	return &PendingRequest{
		Envelope:   env,
		Response:   make(chan *MessageEnvelope, 1),
		Done:       make(chan struct{}),
		state:      StatePending,
		ServiceID:  serviceID,
		InstanceID: instanceID,
		Generation: generation,
	}
}

// SetAdmission binds an admission token to the pending request.
// Must be called before the pending request is registered.
func (p *PendingRequest) SetAdmission(ad *Admission) {
	p.admission = ad
}

// Admission returns the bound admission token, or nil if unbound.
func (p *PendingRequest) Admission() *Admission {
	if p == nil {
		return nil
	}
	return p.admission
}

// releaseAdmission fires the admission release exactly once (idempotent).
func (p *PendingRequest) releaseAdmission() {
	if p == nil {
		return
	}
	p.admission.Release()
}

// PendingRegistry tracks in-flight requests waiting for responses.
type PendingRegistry struct {
	mu      sync.Mutex
	pending map[string]*PendingRequest // keyed by MessageID
}

// NewPendingRegistry creates a new pending request registry.
func NewPendingRegistry() *PendingRegistry {
	return &PendingRegistry{
		pending: make(map[string]*PendingRequest),
	}
}

// Register adds a pending request to the registry.
func (pr *PendingRegistry) Register(msgID string, req *PendingRequest) {
	pr.mu.Lock()
	defer pr.mu.Unlock()

	pr.pending[msgID] = req
}

// RegisterBatch adds multiple pending requests under a single registry-lock
// acquisition — the batch-native counterpart of n Register calls. ids and
// reqs must be parallel slices. Duplicate message IDs within one call keep
// Register's last-write-wins semantics; the batch path rejects intra-batch
// duplicates during validation (finding E-4) and never relies on this.
func (pr *PendingRegistry) RegisterBatch(ids []string, reqs []*PendingRequest) {
	pr.mu.Lock()
	defer pr.mu.Unlock()

	for i := range ids {
		pr.pending[ids[i]] = reqs[i]
	}
}

// Get retrieves a pending request by MessageID.
func (pr *PendingRegistry) Get(msgID string) (*PendingRequest, bool) {
	pr.mu.Lock()
	defer pr.mu.Unlock()

	req, ok := pr.pending[msgID]
	return req, ok
}

// Remove removes a pending request from the registry.
// Returns true if the request was found and removed.
func (pr *PendingRegistry) Remove(msgID string) bool {
	pr.mu.Lock()
	defer pr.mu.Unlock()

	if _, ok := pr.pending[msgID]; !ok {
		return false
	}

	delete(pr.pending, msgID)
	return true
}

// Complete marks a pending request as completed by sending the response.
// Returns false if the request was already in a terminal state or not found.
//
// The response is committed (published into the buffered channel) BEFORE the
// terminal state is flipped and before Done is closed, so any observer of Done
// (or of the committed state) can drain the buffered response. The send is
// non-blocking and cannot drop the response: the buffer is provably empty at
// this point — there is exactly one send per pending request, the only consumer
// is the SendRequest select, and that consumer has not yet received (or has
// already returned), so no cell in the buffer is occupied.
func (pr *PendingRegistry) Complete(msgID string, response *MessageEnvelope) bool {
	pr.mu.Lock()
	req, ok := pr.pending[msgID]
	if !ok || req.state != StatePending {
		pr.mu.Unlock()
		return false
	}

	// Publish the response under the lock, before the terminal-state flip.
	select {
	case req.Response <- response:
	default:
		// Buffer cannot be full here (see above); keep the non-blocking send
		// as a safety net so Complete never blocks.
	}
	req.state = StateCompleted
	delete(pr.pending, msgID)
	pr.mu.Unlock()

	// Release the admission token outside the lock (the callback takes the
	// admission mutex, which must not nest inside the registry mutex).
	req.releaseAdmission()

	close(req.Done)

	return true
}

// Cancel marks a pending request as cancelled.
// Returns false if the request was already in a terminal state or not found.
func (pr *PendingRegistry) Cancel(msgID string) bool {
	pr.mu.Lock()
	req, ok := pr.pending[msgID]
	if !ok || req.state != StatePending {
		pr.mu.Unlock()
		return false
	}

	req.state = StateCancelled
	delete(pr.pending, msgID)
	pr.mu.Unlock()

	// Release the admission token outside the lock
	req.releaseAdmission()

	close(req.Done)

	return true
}

// Timeout marks a pending request as timed out.
// Returns false if the request was already in a terminal state or not found.
func (pr *PendingRegistry) Timeout(msgID string) bool {
	pr.mu.Lock()
	req, ok := pr.pending[msgID]
	if !ok || req.state != StatePending {
		pr.mu.Unlock()
		return false
	}

	req.state = StateTimedOut
	delete(pr.pending, msgID)
	pr.mu.Unlock()

	// Release the admission token outside the lock
	req.releaseAdmission()

	close(req.Done)

	return true
}

// ShutdownAll marks all pending requests as shutdown.
func (pr *PendingRegistry) ShutdownAll() int {
	pr.mu.Lock()
	count := 0
	var remaining []*PendingRequest
	for _, req := range pr.pending {
		if req.state == StatePending {
			req.state = StateShutdown
			close(req.Done)
			count++
			remaining = append(remaining, req)
		}
	}
	pr.pending = make(map[string]*PendingRequest)
	pr.mu.Unlock()

	// Release admission tokens outside the lock
	for _, req := range remaining {
		req.releaseAdmission()
	}

	return count
}

// Count returns the number of currently pending requests.
func (pr *PendingRegistry) Count() int {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	return len(pr.pending)
}

// CancelByInstance cancels all pending requests targeting a specific instance and generation.
// If generation is 0, cancels all pending requests for that instance (wildcard).
func (pr *PendingRegistry) CancelByInstance(serviceID, instanceID string, generation uint64) int {
	pr.mu.Lock()
	count := 0
	var remaining []*PendingRequest
	for id, req := range pr.pending {
		if req.ServiceID == serviceID && req.InstanceID == instanceID && req.state == StatePending {
			if generation == 0 || req.Generation == generation {
				req.state = StateCancelled
				delete(pr.pending, id)
				close(req.Done)
				count++
				remaining = append(remaining, req)
			}
		}
	}
	pr.mu.Unlock()

	// Release admission tokens outside the lock
	for _, req := range remaining {
		req.releaseAdmission()
	}

	return count
}
