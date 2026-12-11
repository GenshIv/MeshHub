package messaging

import (
	"context"
	"fmt"
	"sync"
	"time"

	"meshhub/internal/budget"
)

// QueueState represents the lifecycle state of an instance queue.
type QueueState int

const (
	QueueActive  QueueState = iota // Queue is accepting and delivering messages
	QueueRemoved                   // Queue has been removed (instance deregistered)
)

// queueEntry is an internal queue slot carrying the envelope plus its memory
// budget ownership. The owner is released exactly once when the entry is
// dequeued or dropped (queue removal, deregistration, shutdown).
type queueEntry struct {
	msg   *MessageEnvelope
	owner *budget.Owner
}

// InstanceQueue is a bounded, thread-safe queue for a specific service instance.
type InstanceQueue struct {
	mu       sync.Mutex
	queue    []*queueEntry
	capacity int
	state    QueueState
	done     chan struct{} // Closed when the queue is removed
	// wakeup broadcasts "a message may be available": it is closed and replaced
	// on every successful enqueue so callers blocked in DequeueWithTimeout
	// re-check the queue immediately instead of waiting out the poll window.
	// This makes the documented "answers as soon as a message is available"
	// behavior real (fixes the no-enqueue-wakeup latency and the multi-instance
	// throughput collapse). Close-and-replace (rather than a buffered signal)
	// so a single enqueue wakes every waiter — no missed wakeups with
	// concurrent pollers.
	wakeup chan struct{}
}

// NewInstanceQueue creates a new bounded queue for an instance.
func NewInstanceQueue(capacity int) *InstanceQueue {
	return &InstanceQueue{
		queue:    make([]*queueEntry, 0, capacity),
		capacity: capacity,
		state:    QueueActive,
		done:     make(chan struct{}),
		wakeup:   make(chan struct{}),
	}
}

// Enqueue adds a message to the queue without explicit memory ownership.
// Returns error if queue is full or removed.
func (q *InstanceQueue) Enqueue(msg *MessageEnvelope) error {
	return q.EnqueueWithOwner(msg, nil)
}

// EnqueueWithOwner adds a message to the queue with explicit memory ownership.
// On success the queue entry retains the owner; on failure the owner is NOT
// retained (the caller remains responsible for rolling back the reservation).
func (q *InstanceQueue) EnqueueWithOwner(msg *MessageEnvelope, owner *budget.Owner) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.state == QueueRemoved {
		return fmt.Errorf("queue removed")
	}

	if len(q.queue) >= q.capacity {
		return fmt.Errorf("queue full (capacity %d)", q.capacity)
	}

	q.queue = append(q.queue, &queueEntry{msg: msg, owner: owner})
	if owner != nil {
		owner.Retain()
	}
	// Wake any callers blocked in DequeueWithTimeout: close the current wakeup
	// channel (broadcasting to every waiter) and replace it for future waiters.
	// This runs under q.mu, so a concurrent dequeue either observes the message
	// just appended or captures the fresh wakeup channel — there is no window in
	// which an enqueue can be missed.
	close(q.wakeup)
	q.wakeup = make(chan struct{})
	return nil
}

// Dequeue removes and returns the next message from the queue.
// Returns nil if the queue is empty or has been removed. The dequeued entry's
// memory budget ownership is released exactly once here.
func (q *InstanceQueue) Dequeue() *MessageEnvelope {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.queue) == 0 || q.state == QueueRemoved {
		return nil
	}

	entry := q.queue[0]
	q.queue = q.queue[1:]
	if entry.owner != nil {
		entry.owner.ReleaseRef()
	}
	return entry.msg
}

// DequeueWithTimeout removes and returns the next message from the queue,
// blocking up to timeout if the queue is empty. Returns nil on timeout,
// if empty, or if queue is removed.
//
// A blocked caller is woken as soon as a message is enqueued (the queue's
// wakeup channel is closed on every enqueue), so delivery latency no longer
// depends on the poll window — this is the T-1 fix that makes the documented
// "answers as soon as a message is available" behavior real. timeout bounds the
// total wait across all wakeups (one lazily-created deadline for the whole call).
func (q *InstanceQueue) DequeueWithTimeout(ctx context.Context, timeout time.Duration) *MessageEnvelope {
	var deadline <-chan time.Time // created on the first empty-queue wait
	for {
		q.mu.Lock()
		if q.state == QueueRemoved {
			q.mu.Unlock()
			return nil
		}
		if len(q.queue) > 0 {
			entry := q.queue[0]
			q.queue = q.queue[1:]
			if entry.owner != nil {
				entry.owner.ReleaseRef()
			}
			msg := entry.msg
			q.mu.Unlock()
			return msg
		}
		// Queue is empty: capture the current wakeup channel under the lock,
		// then wait for a message (wakeup), removal (done), cancellation, or the
		// deadline. Capturing under the lock pairs with the enqueue-side
		// close-and-replace (also under the lock), so no wakeup is missed.
		w := q.wakeup
		q.mu.Unlock()

		if deadline == nil {
			deadline = time.After(timeout)
		}
		select {
		case <-w:
			// Signaled that a message may be available; re-check the queue.
		case <-q.done:
			// Queue was removed - try one more dequeue in case there were leftover messages
			return q.Dequeue()
		case <-ctx.Done():
			return nil
		case <-deadline:
			return nil
		}
	}
}

// DequeueOrWakeup attempts a non-blocking dequeue and, when the queue is
// empty, returns the queue's current wakeup channel so the caller can park on
// it alongside other wake sources (the poller multiplexes the request mailbox
// and the event queue). The wakeup channel is captured under the same lock as
// the empty check, pairing with EnqueueWithOwner's close-and-replace: no
// wakeup can be missed. removed reports whether the queue has been removed
// (deregistration/shutdown) — a removed queue never delivers.
func (q *InstanceQueue) DequeueOrWakeup() (*MessageEnvelope, chan struct{}, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.state == QueueRemoved {
		return nil, nil, true
	}
	if len(q.queue) > 0 {
		entry := q.queue[0]
		q.queue = q.queue[1:]
		if entry.owner != nil {
			entry.owner.ReleaseRef()
		}
		return entry.msg, nil, false
	}
	return nil, q.wakeup, false
}

// RemovalDone exposes the queue's removal channel for pollers parking on
// multiple wake sources.
func (q *InstanceQueue) RemovalDone() <-chan struct{} {
	return q.done
}

// Len returns the current number of messages in the queue.
func (q *InstanceQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.queue)
}

// Remove marks the queue as removed, releases the memory budget ownership of
// every remaining entry exactly once, and wakes up any blocked waiters.
// Committed entries are retained as shadow entries so a retained handle still
// observes the queue's final length (shutdown never undoes a committed enqueue).
// New enqueues and dequeues fail; the retained entries are no longer deliverable.
func (q *InstanceQueue) Remove() {
	q.mu.Lock()
	if q.state == QueueRemoved {
		q.mu.Unlock()
		return
	}
	q.state = QueueRemoved
	remaining := q.queue
	q.mu.Unlock()

	// Release ownership of all remaining entries (once each). After release,
	// entries are inert shadows — Len() still reports them, but Dequeue/
	// DequeueWithTimeout return nil and no re-entrant release occurs.
	for _, entry := range remaining {
		if entry.owner != nil {
			entry.owner.ReleaseRef()
		}
	}

	// Signal all waiters that queue is removed
	close(q.done)
}

// IsRemoved returns true if the queue has been removed.
func (q *InstanceQueue) IsRemoved() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.state == QueueRemoved
}

// QueueManager manages per-instance message queues with generation-based lifecycle.
// Each instance registration gets a unique generation number from Registry, allowing safe
// reuse of service_id:instance_id pairs after deregistration.
// QueueManager does NOT maintain its own generation counter — Registry is the sole authority.
type QueueManager struct {
	mu          sync.Mutex
	queues      map[string]*InstanceQueue // key: serviceID:instanceID:generation
	capacity    int
	shutdown    bool               // Set to true when RemoveAll() is called
	genProvider GenerationProvider // Registry for atomic validation
}

// GenerationProvider is the interface QueueManager uses to validate generations.
// Registry implements this interface as the sole generation authority.
type GenerationProvider interface {
	// GetGeneration returns the current generation for an instance.
	// Returns 0 if the instance has never been registered or is not currently registered.
	GetGeneration(serviceID, instanceID string) uint64

	// ValidateAndAcquire atomically validates the registration identity and executes
	// the queue acquisition function under the Registry lock.
	ValidateAndAcquire(serviceID, instanceID string, generation uint64, fn func() (interface{}, error)) (interface{}, error)

	// ValidateAndEnqueue atomically validates the registration identity and executes
	// the enqueue function under the Registry lock.
	ValidateAndEnqueue(serviceID, instanceID string, generation uint64, fn func() error) error

	// ValidatePoll atomically validates the registration identity for polling.
	ValidatePoll(serviceID, instanceID string, generation uint64) (interface{}, error)

	// ValidateAndDeliverResponse atomically validates the registration identity and
	// executes the response delivery function under the Registry lock.
	ValidateAndDeliverResponse(serviceID, instanceID string, generation uint64, fn func() bool) bool
}

// NewQueueManager creates a new QueueManager with the specified queue capacity.
// The generationProvider (Registry) is used for atomic validation during queue acquisition.
func NewQueueManager(capacity int, genProvider GenerationProvider) *QueueManager {
	return &QueueManager{
		queues:      make(map[string]*InstanceQueue),
		capacity:    capacity,
		genProvider: genProvider,
	}
}

// queueKey generates the unique key for an instance queue including generation.
func queueKey(serviceID, instanceID string, generation uint64) string {
	return fmt.Sprintf("%s:%s:%d", serviceID, instanceID, generation)
}

// instKey generates the key for tracking generations per instance.
func instKey(serviceID, instanceID string) string {
	return fmt.Sprintf("%s:%s", serviceID, instanceID)
}

// GetQueue returns the queue for an instance at a specific generation.
// Does not create a queue if one doesn't exist. Returns nil if no queue exists
// for the given generation or if the queue has been removed.
func (qm *QueueManager) GetQueue(serviceID, instanceID string, generation uint64) *InstanceQueue {
	queueKeyStr := queueKey(serviceID, instanceID, generation)

	qm.mu.Lock()
	defer qm.mu.Unlock()

	q, exists := qm.queues[queueKeyStr]
	if !exists || q.IsRemoved() {
		return nil
	}
	return q
}

// CreateQueue creates a queue for an instance at a specific generation.
// Returns error if a queue already exists for that generation or if shutting down.
// Caller must validate the generation against Registry before calling this.
func (qm *QueueManager) CreateQueue(serviceID, instanceID string, generation uint64) (*InstanceQueue, error) {
	queueKeyStr := queueKey(serviceID, instanceID, generation)

	qm.mu.Lock()
	defer qm.mu.Unlock()

	if qm.shutdown {
		return nil, fmt.Errorf("queue manager is shutting down")
	}

	// Check if queue already exists for this generation
	if q, exists := qm.queues[queueKeyStr]; exists && !q.IsRemoved() {
		return q, nil
	}

	// Clean up any removed queue at this generation
	if q, exists := qm.queues[queueKeyStr]; exists && q.IsRemoved() {
		delete(qm.queues, queueKeyStr)
	}

	// Create new queue for this generation
	q := NewInstanceQueue(qm.capacity)
	qm.queues[queueKeyStr] = q
	return q, nil
}

// RemoveQueue removes the queue for an instance at a specific generation.
// Does not affect queues for other generations of the same instance.
func (qm *QueueManager) RemoveQueue(serviceID, instanceID string, generation uint64) {
	queueKeyStr := queueKey(serviceID, instanceID, generation)

	qm.mu.Lock()
	defer qm.mu.Unlock()

	q, exists := qm.queues[queueKeyStr]
	if exists && !q.IsRemoved() {
		q.Remove()
		delete(qm.queues, queueKeyStr)
	}
}

// RemoveAllForInstance removes all queues for an instance across all generations.
// Used when deregistering without a specific generation (wildcard).
func (qm *QueueManager) RemoveAllForInstance(serviceID, instanceID string) {
	prefix := instKey(serviceID, instanceID) + ":"

	qm.mu.Lock()
	defer qm.mu.Unlock()

	for key, q := range qm.queues {
		if len(key) >= len(prefix) && key[:len(prefix)] == prefix {
			if !q.IsRemoved() {
				q.Remove()
			}
			delete(qm.queues, key)
		}
	}
}

// EnqueueMessage adds a message to the queue for an instance at a specific generation.
// Creates the queue if it doesn't exist for that generation.
func (qm *QueueManager) EnqueueMessage(serviceID, instanceID string, generation uint64, msg *MessageEnvelope) error {
	return qm.EnqueueMessageWithOwner(serviceID, instanceID, generation, msg, nil)
}

// EnqueueMessageWithOwner adds a message with explicit memory ownership.
// On success, the queue entry retains the owner; on failure the caller keeps
// the reservation and is responsible for rolling it back.
func (qm *QueueManager) EnqueueMessageWithOwner(serviceID, instanceID string, generation uint64, msg *MessageEnvelope, owner *budget.Owner) error {
	q, err := qm.CreateQueue(serviceID, instanceID, generation)
	if err != nil {
		return err
	}
	return q.EnqueueWithOwner(msg, owner)
}

// DequeueMessage removes and returns the next message for an instance at a specific generation.
func (qm *QueueManager) DequeueMessage(serviceID, instanceID string, generation uint64) *MessageEnvelope {
	q := qm.GetQueue(serviceID, instanceID, generation)
	if q == nil {
		return nil
	}
	return q.Dequeue()
}

// DequeueMessageWithTimeout removes and returns the next message for an instance at a specific generation,
// blocking up to timeout if the queue is empty. Returns nil on timeout or if empty.
func (qm *QueueManager) DequeueMessageWithTimeout(ctx context.Context, serviceID, instanceID string, generation uint64, timeout time.Duration) *MessageEnvelope {
	q := qm.GetQueue(serviceID, instanceID, generation)
	if q == nil {
		return nil
	}
	return q.DequeueWithTimeout(ctx, timeout)
}

// DequeueFromGeneration removes and returns the next message from a specific generation's queue.
// Does not create a new queue if one doesn't exist. Returns nil on timeout or if empty.
func (qm *QueueManager) DequeueFromGeneration(ctx context.Context, serviceID, instanceID string, generation uint64, timeout time.Duration) *MessageEnvelope {
	queueKeyStr := queueKey(serviceID, instanceID, generation)

	qm.mu.Lock()
	if qm.shutdown {
		qm.mu.Unlock()
		return nil
	}
	q, exists := qm.queues[queueKeyStr]
	qm.mu.Unlock()

	if !exists || q.IsRemoved() {
		return nil
	}

	return q.DequeueWithTimeout(ctx, timeout)
}

// RemoveAll removes all queues (used during shutdown).
func (qm *QueueManager) RemoveAll() {
	qm.mu.Lock()
	defer qm.mu.Unlock()

	for key, q := range qm.queues {
		q.Remove()
		delete(qm.queues, key)
	}
	qm.shutdown = true
}

// QueueCount returns the number of queue entries (for testing).
func (qm *QueueManager) QueueCount() int {
	qm.mu.Lock()
	defer qm.mu.Unlock()
	return len(qm.queues)
}

// TotalDepth returns the sum of message counts across all active queues.
// Removed queues are skipped: their entries were released on removal, so
// their retained Len() would misreport current depth.
func (qm *QueueManager) TotalDepth() int {
	qm.mu.Lock()
	defer qm.mu.Unlock()
	total := 0
	for _, q := range qm.queues {
		if q.IsRemoved() {
			continue
		}
		total += q.Len()
	}
	return total
}

// EnsureQueueForGeneration ensures a queue exists for the specified generation.
// If no queue exists for that generation, it creates one. This is used by SendRequest
// to bind delivery to the exact registration selected by the router.
// The caller must validate the generation against Registry before calling this.
func (qm *QueueManager) EnsureQueueForGeneration(serviceID, instanceID string, generation uint64) (*InstanceQueue, error) {
	q, err := qm.CreateQueue(serviceID, instanceID, generation)
	if err != nil {
		return nil, err
	}
	return q, nil
}

// AcquireQueue atomically validates the registration generation against Registry
// and acquires or creates the queue for that exact identity. This eliminates the
// validation-to-acquisition race window by performing both operations under the
// Registry lock via ValidateAndAcquire.
//
// If the supplied generation does not match the current Registry generation, returns nil
// and an error indicating the registration is stale. If a queue already exists for this
// generation, returns it. Otherwise creates a new queue bound to this identity.
func (qm *QueueManager) AcquireQueue(serviceID, instanceID string, generation uint64) (*InstanceQueue, error) {
	// If no generation provider is configured (legacy tests), skip validation
	if qm.genProvider == nil {
		return qm.acquireQueueUnchecked(serviceID, instanceID, generation)
	}

	// Use Registry's ValidateAndAcquire to perform validation and queue acquisition
	// atomically under the Registry lock. This prevents the race where an instance is
	// deregistered and re-registered between validation and queue creation.
	result, err := qm.genProvider.ValidateAndAcquire(serviceID, instanceID, generation, func() (interface{}, error) {
		return qm.acquireQueueUnchecked(serviceID, instanceID, generation)
	})
	if err != nil {
		return nil, err
	}
	return result.(*InstanceQueue), nil
}

// acquireQueueUnchecked performs queue acquisition without generation validation.
// Used internally when validation is handled externally or not required.
func (qm *QueueManager) acquireQueueUnchecked(serviceID, instanceID string, generation uint64) (*InstanceQueue, error) {
	qm.mu.Lock()
	defer qm.mu.Unlock()

	if qm.shutdown {
		return nil, fmt.Errorf("queue manager is shutting down")
	}

	// Queue acquisition: get or create queue for the validated identity.
	queueKeyStr := queueKey(serviceID, instanceID, generation)
	if q, exists := qm.queues[queueKeyStr]; exists && !q.IsRemoved() {
		return q, nil
	}

	// Clean up any removed queue at this generation
	if q, exists := qm.queues[queueKeyStr]; exists && q.IsRemoved() {
		delete(qm.queues, queueKeyStr)
	}

	// Create new queue for this validated generation
	q := NewInstanceQueue(qm.capacity)
	qm.queues[queueKeyStr] = q
	return q, nil
}

// EnqueueToGeneration enqueues a message to a specific generation's queue.
// Atomically validates the registration identity and performs enqueue under the
// Registry lock, ensuring enqueue commitment is atomic relative to deregistration.
func (qm *QueueManager) EnqueueToGeneration(serviceID, instanceID string, generation uint64, msg *MessageEnvelope) error {
	return qm.EnqueueToGenerationWithOwner(serviceID, instanceID, generation, msg, nil)
}

// EnqueueToGenerationWithOwner enqueues a message with explicit memory ownership.
// On success, the queue entry retains the owner; on failure the caller keeps the
// reservation and must roll it back.
func (qm *QueueManager) EnqueueToGenerationWithOwner(serviceID, instanceID string, generation uint64, msg *MessageEnvelope, owner *budget.Owner) error {
	// If no generation provider is configured (legacy tests), skip validation
	if qm.genProvider == nil {
		return qm.enqueueToGenerationUnchecked(serviceID, instanceID, generation, msg, owner)
	}

	// Use Registry's ValidateAndEnqueue to perform validation and enqueue atomically
	// under the Registry lock. This ensures that if deregistration happens between
	// acquisition and enqueue, the enqueue fails.
	err := qm.genProvider.ValidateAndEnqueue(serviceID, instanceID, generation, func() error {
		return qm.enqueueToGenerationUnchecked(serviceID, instanceID, generation, msg, owner)
	})
	return err
}

// enqueueToGenerationUnchecked performs enqueue without generation validation.
// Used internally when validation is handled externally or not required.
func (qm *QueueManager) enqueueToGenerationUnchecked(serviceID, instanceID string, generation uint64, msg *MessageEnvelope, owner *budget.Owner) error {
	queueKeyStr := queueKey(serviceID, instanceID, generation)

	qm.mu.Lock()
	if qm.shutdown {
		qm.mu.Unlock()
		return fmt.Errorf("queue manager is shutting down")
	}
	q, exists := qm.queues[queueKeyStr]
	qm.mu.Unlock()

	if !exists || q.IsRemoved() {
		return fmt.Errorf("queue for generation %d not found or removed", generation)
	}

	return q.EnqueueWithOwner(msg, owner)
}

// QueueExistsForGeneration checks if a queue exists for a specific generation.
func (qm *QueueManager) QueueExistsForGeneration(serviceID, instanceID string, generation uint64) bool {
	queueKeyStr := queueKey(serviceID, instanceID, generation)
	qm.mu.Lock()
	defer qm.mu.Unlock()
	_, exists := qm.queues[queueKeyStr]
	return exists
}
