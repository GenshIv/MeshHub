package messaging

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"meshhub/internal/budget"
	"meshhub/internal/pool"
	"meshhub/internal/router"
)

// DeliveryError represents a typed delivery error.
type DeliveryError struct {
	Code    string
	Message string
}

func (e *DeliveryError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

var (
	ErrQueueFull            = &DeliveryError{Code: "queue_full", Message: "instance queue is full"}
	ErrTimeout              = &DeliveryError{Code: "timeout", Message: "request timeout"}
	ErrCancelled            = &DeliveryError{Code: "cancelled", Message: "request cancelled"}
	ErrInstanceDeregistered = &DeliveryError{Code: "instance_deregistered", Message: "target instance deregistered"}
	// ErrDestinationBusy is the request path's backpressure signal: the
	// destination generation already has one request outstanding in its poll
	// slot mailbox (buffered(1), no queue), so a second concurrent request to
	// the same instance cannot be handed off. Senders must retry later or
	// spread load across instances — the hub never buffers requests.
	ErrDestinationBusy     = &DeliveryError{Code: "destination_busy", Message: "destination already has a request outstanding"}
	ErrMessagingShutdown   = &DeliveryError{Code: "messaging_shutdown", Message: "messaging component is shutting down"}
	ErrUnknownPending      = &DeliveryError{Code: "unknown_pending", Message: "no pending request for response"}
	ErrCorrelationMismatch = &DeliveryError{Code: "correlation_mismatch", Message: "response correlation mismatch"}
)

// MessagingImpl implements the Messaging interface with direct request
// handoff (poll slots), in-memory event queues (pub/sub), and pending request
// tracking.
type MessagingImpl struct {
	router             router.Router
	queues             *QueueManager     // pub/sub event queues only
	slots              *pollSlotRegistry // request/response delivery mailboxes (no queue)
	pending            *PendingRegistry
	subscriptions      *SubscriptionManager
	generationProvider GenerationProvider // Registry is the sole generation authority
	memoryTracker      *budget.Tracker    // Aggregate memory budget tracker
	mu                 sync.RWMutex
	pollers            map[string]chan *MessageEnvelope // keyed by serviceID:instanceID
	shutdown           atomic.Bool                      // Set to true when Shutdown() is called

	// Resource budget limits
	maxPendingRequests int // Maximum concurrent pending requests (0 = unlimited). Bounds
	// the GLOBAL total AND each individual service.

	// Per-service pending admission state. Admission is keyed by the validated
	// source service identity (msg.Source). admissionMu serializes admission and
	// release so capacity reservation and pending-request lifetime cannot race.
	admissionMu      sync.Mutex
	pendingByService map[string]int
	pendingTotal     int
}

// MessagingOption is a functional option for configuring the Messaging implementation.
type MessagingOption func(*MessagingImpl)

// WithMemoryBudget sets the aggregate memory budget for queued messages.
func WithMemoryBudget(limit int64) MessagingOption {
	return func(m *MessagingImpl) { m.memoryTracker = budget.NewTracker(limit) }
}

// WithMaxPendingRequests sets the maximum number of concurrent pending requests.
func WithMaxPendingRequests(n int) MessagingOption {
	return func(m *MessagingImpl) { m.maxPendingRequests = n }
}

// NewMessaging creates a new Messaging implementation.
func NewMessaging(rtr router.Router, queueCapacity int, genProvider GenerationProvider, opts ...MessagingOption) *MessagingImpl {
	m := &MessagingImpl{
		router:             rtr,
		queues:             NewQueueManager(queueCapacity, genProvider),
		slots:              newPollSlotRegistry(),
		pending:            NewPendingRegistry(),
		subscriptions:      NewSubscriptionManager(),
		generationProvider: genProvider,
		pollers:            make(map[string]chan *MessageEnvelope),
		pendingByService:   make(map[string]int),
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

// admissionRejectedError builds the per-service or global admission rejection.
// Typed as a DeliveryError so the transport layer can map it to the specific
// pending_limit_exceeded wire code instead of a generic 500.
func admissionRejectedError(serviceID string, limit int, what string) error {
	if what == "per_service" {
		return &DeliveryError{
			Code:    "pending_limit_exceeded",
			Message: fmt.Sprintf("max pending requests per service exceeded: %s (%d)", serviceID, limit),
		}
	}
	return &DeliveryError{
		Code:    "pending_limit_exceeded",
		Message: fmt.Sprintf("max pending requests exceeded: %d", limit),
	}
}

// admitPending atomically reserves capacity for one pending request keyed by the
// authenticated source identity. On success it returns an Admission token that
// must be released exactly once (directly on an inter-admission failure, or
// through the pending registry's terminal-state paths once the request is
// registered). On rejection it returns nil and the caller must not proceed.
func (m *MessagingImpl) admitPending(serviceID string) (*Admission, error) {
	m.admissionMu.Lock()
	defer m.admissionMu.Unlock()

	if m.shutdown.Load() {
		return nil, ErrMessagingShutdown
	}

	if m.maxPendingRequests > 0 {
		if m.pendingByService[serviceID] >= m.maxPendingRequests {
			return nil, admissionRejectedError(serviceID, m.maxPendingRequests, "per_service")
		}
		if m.pendingTotal >= m.maxPendingRequests {
			return nil, admissionRejectedError(serviceID, m.maxPendingRequests, "global")
		}
	}

	m.pendingByService[serviceID] = m.pendingByService[serviceID] + 1
	m.pendingTotal++
	return NewAdmission(serviceID, func(*Admission) {
		m.releasePendingSlot(serviceID)
	}), nil
}

// admitPendingBatch atomically reserves n pending slots for one source under
// a single admissionMu acquisition — the batch-native counterpart of n calls
// to admitPending. Each slot keeps its own Admission token, so the pending
// registry's terminal paths release slots exactly once, as before. Rejection
// mirrors admitPending (per-service first, then global): the whole batch is
// rejected as a unit when n slots do not fit, and nothing is reserved.
func (m *MessagingImpl) admitPendingBatch(serviceID string, n int) ([]*Admission, error) {
	if n <= 0 {
		return nil, nil
	}

	m.admissionMu.Lock()
	defer m.admissionMu.Unlock()

	if m.shutdown.Load() {
		return nil, ErrMessagingShutdown
	}

	if m.maxPendingRequests > 0 {
		if m.pendingByService[serviceID]+n > m.maxPendingRequests {
			return nil, admissionRejectedError(serviceID, m.maxPendingRequests, "per_service")
		}
		if m.pendingTotal+n > m.maxPendingRequests {
			return nil, admissionRejectedError(serviceID, m.maxPendingRequests, "global")
		}
	}

	m.pendingByService[serviceID] += n
	m.pendingTotal += n
	ads := make([]*Admission, n)
	for i := range ads {
		ads[i] = NewAdmission(serviceID, func(*Admission) {
			m.releasePendingSlot(serviceID)
		})
	}
	return ads, nil
}

// PendingTotal returns the current global pending-request count. Safe to call
// from any goroutine; snapshot is taken under admissionMu.
func (m *MessagingImpl) PendingTotal() int {
	m.admissionMu.Lock()
	defer m.admissionMu.Unlock()
	return m.pendingTotal
}

// PendingByService returns a snapshot copy of the per-service pending counts.
// Safe to call from any goroutine; the copy is taken under admissionMu.
func (m *MessagingImpl) PendingByService() map[string]int {
	m.admissionMu.Lock()
	defer m.admissionMu.Unlock()
	out := make(map[string]int, len(m.pendingByService))
	for k, v := range m.pendingByService {
		out[k] = v
	}
	return out
}

// releasePendingSlot restores one admitted pending slot. Idempotent-safe via the
// Admission token's atomic once-guard; counters are clamped to never go negative.
func (m *MessagingImpl) releasePendingSlot(serviceID string) {
	m.admissionMu.Lock()
	defer m.admissionMu.Unlock()

	if m.pendingByService[serviceID] > 0 {
		m.pendingByService[serviceID]--
		if m.pendingByService[serviceID] == 0 {
			delete(m.pendingByService, serviceID)
		}
	}
	if m.pendingTotal > 0 {
		m.pendingTotal--
	}
}

// committedResponse drains the buffered response committed by a completed
// request, or returns false if none is buffered.
//
// SendRequest calls this from the ctx.Done and pending.Done branches:
// completion publishes the response under the registry lock before Done is
// observable, so whenever Done is closed or the caller is provably past the
// terminal commit point, any committed response is buffered and drainable.
// A true return means the response was committed and the caller must not
// manufacture an error from a stale branch observation.
func committedResponse(req *PendingRequest) (*MessageEnvelope, bool) {
	if req == nil {
		return nil, false
	}
	select {
	case response := <-req.Response:
		return response, true
	default:
		return nil, false
	}
}

// SendRequest sends a request and waits for a response.
//
// Delivery is direct, never buffered: the request is handed off to the
// destination's poll slot mailbox (buffered(1), one outstanding request per
// destination generation). A destination that already has a request
// outstanding rejects the handoff with ErrDestinationBusy — backpressure
// instead of a queue.
//
// Memory ownership: the payload is reserved before admission and the handoff
// retains the reservation when it lands in the mailbox. The reservation is
// released by the poller taking the request, by the slot seal (deregistration/
// shutdown), or by the rollback paths on failure — never while the mailbox
// still owns the payload.
//
// Pending admission: capacity is reserved atomically with the pending-request
// lifetime via an Admission token. The token is released exactly once by the
// pending registry on every terminal path (completion, timeout, cancellation,
// deregistration, shutdown) or directly by the caller when the request never
// reaches registration.
func (m *MessagingImpl) SendRequest(ctx context.Context, msg *MessageEnvelope) (*MessageEnvelope, error) {
	// 1. Reserve memory budget BEFORE admission.
	amount := int64(len(msg.Payload))
	var owner *budget.Owner
	if m.memoryTracker != nil {
		owner = budget.Reserve(m.memoryTracker, amount)
		if owner == nil && amount > 0 {
			// Wrap as a typed DeliveryError at the source (the budget package
			// cannot import messaging) so the transport can surface the
			// specific budget_exceeded code instead of a generic 500.
			return nil, &DeliveryError{
				Code:    "budget_exceeded",
				Message: m.memoryTracker.ErrorBudgetExceeded().Error(),
			}
		}
	}

	// 2. Per-service pending admission, keyed by the validated source identity.
	//    Failures release the memory reservation.
	admission, err := m.admitPending(msg.Source)
	if err != nil {
		if owner != nil {
			owner.ReleaseAll()
		}
		return nil, err
	}

	// 3. Build routing request from envelope.
	routeReq := &router.RouteRequest{
		Destination: msg.Destination,
		Method:      msg.Method,
		Type:        msg.Type,
	}

	// 4. Route the message to determine target instance.
	route, err := m.router.RouteMessage(routeReq)
	if err != nil {
		admission.Release()
		if owner != nil {
			owner.ReleaseAll()
		}
		return nil, err
	}

	// 5. Create pending request entry with destination identity and generation.
	pending := NewPendingRequest(msg, route.ServiceID, route.InstanceID, route.Generation)
	pending.SetAdmission(admission)
	m.pending.Register(msg.MessageID, pending)

	// 6. Fail fast on an already-dead context before touching the mailbox:
	//    a canceled request must not orphan a handoff.
	if ctx.Err() != nil {
		m.pending.Cancel(msg.MessageID) // releases the admission exactly once
		if owner != nil {
			owner.ReleaseAll() // handoff never retained the reservation
		}
		if ctx.Err() == context.DeadlineExceeded {
			return nil, ErrTimeout
		}
		return nil, ErrCancelled
	}

	// 7. Direct handoff to the destination's poll slot — no queue. The
	//    handoff validates the routed generation against the Registry and
	//    retains the reservation when it lands in the mailbox. A destination
	//    that already has a request outstanding is busy.
	if err := m.DeliverRequest(route, msg, owner); err != nil {
		m.pending.Cancel(msg.MessageID) // releases the admission exactly once
		if owner != nil {
			owner.ReleaseAll() // handoff never retained the reservation
		}
		return nil, err
	}

	// 8. Success: the mailbox holds the request until the destination's poller
	//    takes it (or the slot is sealed); the pending registry retains the
	//    admission.
	return m.waitForResponse(ctx, msg.MessageID, pending)
}

// waitForResponse blocks until the pending request reaches a terminal outcome
// and returns the committed response or the typed error. It is the shared
// tail of SendRequest and of the batch leg path (sendPrepared), so both wait
// with identical select semantics.
//
// All three cases must be treated as branch observations, not as
// terminal-state facts: the select does not establish which terminal
// path won. A committed response always wins over a stale Done/ctx
// observation, so every non-response branch drains the response buffer
// first and returns the committed response if one exists.
func (m *MessagingImpl) waitForResponse(ctx context.Context, msgID string, pending *PendingRequest) (*MessageEnvelope, error) {
	select {
	case response := <-pending.Response:
		// Response received - check if request was completed successfully
		return response, nil
	case <-ctx.Done():
		// Timeout or cancellation. The memory reservation is NOT released here —
		// the queue entry still owns it.
		// A response may already be committed (Complete publishes before Done is
		// observable); return it rather than a stale timeout/cancellation error.
		if response, ok := committedResponse(pending); ok {
			return response, nil
		}
		if ctx.Err() == context.DeadlineExceeded {
			m.pending.Timeout(msgID) // releases the admission exactly once
			// Timeout may not have won — completion may have committed while we
			// waited for the registry lock. Re-drain before returning the error.
			if response, ok := committedResponse(pending); ok {
				return response, nil
			}
			return nil, ErrTimeout
		}
		m.pending.Cancel(msgID) // releases the admission exactly once
		// Cancel may not have won either; re-drain before returning the error.
		if response, ok := committedResponse(pending); ok {
			return response, nil
		}
		return nil, ErrCancelled
	case <-pending.Done:
		// External cancellation (e.g., instance deregistered or shutdown).
		// The admission was already released by CancelByInstance/ShutdownAll.
		// The queue entry (and its memory reservation) still exists and is owned
		// by the queue until dequeue/removal/shutdown.
		// A committed response always wins: Done is also closed by Complete.
		if response, ok := committedResponse(pending); ok {
			return response, nil
		}
		// Done without a committed response is the existing external-cancellation
		// outcome; select the existing error semantics unchanged.
		isShutdown := m.shutdown.Load()
		if isShutdown {
			return nil, ErrMessagingShutdown
		}
		return nil, ErrInstanceDeregistered
	}
}

// SendRequestBatch is the batch-native request pipeline. The caller has
// already validated the envelopes and resolved their routes (routes must be
// parallel to msgs); this path never re-routes.
//
// Prepare phase (all of it before any handoff — a rejected batch leaves the
// hub untouched): per-message budget reservation, one admissionMu acquisition
// per distinct source reserving all of that source's slots, and one registry
// lock acquisition registering every pending entry. A budget or admission
// rejection therefore rolls the whole batch back before side effects.
//
// Send phase: each leg runs in its own goroutine and does only direct
// handoff → wait. The first leg failure cancels the siblings through the
// batch context; results are returned in input order. A leg whose destination
// is busy (ErrDestinationBusy — one outstanding request per destination
// generation) fails the whole batch: batches parallelize across distinct
// destinations, not against a single destination's slot. Already handed-off
// siblings of a failed batch are bounded orphans (at most one request per
// destination mailbox), released by the slot seal on deregistration/shutdown.
func (m *MessagingImpl) SendRequestBatch(ctx context.Context, msgs []*MessageEnvelope, routes []*router.RouteResult) ([]*MessageEnvelope, error) {
	n := len(msgs)

	// 1. Reserve the memory budget for every message first, so a rejection
	//    rolls the whole batch back with nothing else reserved.
	owners := make([]*budget.Owner, n)
	for i, msg := range msgs {
		amount := int64(len(msg.Payload))
		if m.memoryTracker != nil {
			owner := budget.Reserve(m.memoryTracker, amount)
			if owner == nil && amount > 0 {
				releaseOwners(owners)
				return nil, &DeliveryError{
					Code:    "budget_exceeded",
					Message: m.memoryTracker.ErrorBudgetExceeded().Error(),
				}
			}
			owners[i] = owner
		}
	}

	// 2. One admission acquisition per distinct source (the transport only
	//    enforces principal==source when a principal exists, so sources could
	//    theoretically differ within one batch). Rejection releases the
	//    budget reservations taken above and nothing else was touched.
	sourceIdx := make(map[string][]int, 4)
	var sources []string
	for i, msg := range msgs {
		if _, ok := sourceIdx[msg.Source]; !ok {
			sources = append(sources, msg.Source)
		}
		sourceIdx[msg.Source] = append(sourceIdx[msg.Source], i)
	}
	admissions := make([]*Admission, n)
	for _, src := range sources {
		idxs := sourceIdx[src]
		ads, err := m.admitPendingBatch(src, len(idxs))
		if err != nil {
			releaseAdmissions(admissions)
			releaseOwners(owners)
			return nil, err
		}
		for k, i := range idxs {
			admissions[i] = ads[k]
		}
	}

	// 3. Register every pending entry under one registry-lock acquisition.
	pendings := make([]*PendingRequest, n)
	ids := make([]string, n)
	for i, msg := range msgs {
		p := NewPendingRequest(msg, routes[i].ServiceID, routes[i].InstanceID, routes[i].Generation)
		p.SetAdmission(admissions[i])
		pendings[i] = p
		ids[i] = msg.MessageID
	}
	m.pending.RegisterBatch(ids, pendings)

	// 4. Fan-out through the fixed worker pool: each leg owns its own
	//    acquire → enqueue → wait; results land in input-order slots. The
	//    first failure cancels the siblings. No goroutine is spawned per
	//    batch — Submit blocks while every worker is busy, which is the same
	//    backpressure this handler already applies while it waits for all
	//    legs. A leg queued behind busy workers and started after the cancel
	//    runs sendPrepared's fail-fast path and releases its pending entry
	//    exactly like an immediately-started goroutine leg would.
	batchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make([]*MessageEnvelope, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	var errOnce sync.Once
	var firstErr error
	for i := 0; i < n; i++ {
		wg.Add(1)
		pool.Default.Submit(func() {
			defer wg.Done()
			results[i], errs[i] = m.sendPrepared(batchCtx, msgs[i], routes[i], pendings[i], owners[i])
			if errs[i] != nil {
				errOnce.Do(func() {
					firstErr = errs[i]
					cancel()
				})
			}
		})
	}
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	return results, nil
}

// sendPrepared is one batch leg: the direct handoff to the destination's
// poll slot for an already-registered pending request, then the shared wait.
// Failure cleanup mirrors SendRequest exactly (cancel releases the admission;
// the owner is released here because the handoff never retained it).
func (m *MessagingImpl) sendPrepared(ctx context.Context, msg *MessageEnvelope, route *router.RouteResult, pending *PendingRequest, owner *budget.Owner) (*MessageEnvelope, error) {
	// Fail fast on an already-canceled batch context before touching the
	// mailbox: a canceled leg must not orphan a handoff.
	if ctx.Err() != nil {
		m.pending.Cancel(msg.MessageID)
		if owner != nil {
			owner.ReleaseAll()
		}
		if ctx.Err() == context.DeadlineExceeded {
			return nil, ErrTimeout
		}
		return nil, ErrCancelled
	}

	if err := m.DeliverRequest(route, msg, owner); err != nil {
		m.pending.Cancel(msg.MessageID) // releases the admission exactly once
		if owner != nil {
			owner.ReleaseAll() // handoff never retained the reservation
		}
		return nil, err
	}

	return m.waitForResponse(ctx, msg.MessageID, pending)
}

// DeliverRequest hands a request directly to the destination's poll slot —
// there is no queue. The handoff validates the routed (service, instance,
// generation) against the Registry and places the request in that generation's
// mailbox (buffered(1)), retaining the caller's budget reservation
// atomically with the mailbox insert.
//
// Errors:
//   - ErrMessagingShutdown: messaging is shutting down.
//   - ErrInstanceDeregistered: the routed generation is no longer current
//     (deregistered or replaced), or the destination's slot is sealed.
//   - ErrDestinationBusy: the destination already has one outstanding
//     request in its mailbox — backpressure; the hub never buffers requests.
//
// On success the mailbox owns the reservation reference (released when the
// poller takes the request or when the slot is sealed). On error the caller
// must roll back its own reservation (ReleaseAll).
func (m *MessagingImpl) DeliverRequest(route *router.RouteResult, msg *MessageEnvelope, owner *budget.Owner) error {
	if m.shutdown.Load() {
		return ErrMessagingShutdown
	}

	h := &requestHandoff{msg: msg, owner: owner}
	var putErr error
	handoff := func() error {
		slot := m.slots.getOrCreate(route.ServiceID, route.InstanceID, route.Generation)
		if err := slot.put(h); err != nil {
			putErr = err
		}
		return putErr
	}

	var err error
	if m.generationProvider != nil {
		err = m.generationProvider.ValidateAndEnqueue(route.ServiceID, route.InstanceID, route.Generation, handoff)
	} else {
		// Legacy: no generation authority configured — skip validation
		// (parity with QueueManager's unchecked branch).
		err = handoff()
	}

	if putErr != nil {
		// Typed handoff errors pass through raw (Registry returns fn errors
		// unwrapped).
		return putErr
	}
	if err != nil {
		// Registry validation rejected the identity (stale generation / not
		// registered / deregistered).
		return ErrInstanceDeregistered
	}
	return nil
}

func releaseOwners(owners []*budget.Owner) {
	for _, o := range owners {
		if o != nil {
			o.ReleaseAll()
		}
	}
}

func releaseAdmissions(admissions []*Admission) {
	for _, a := range admissions {
		if a != nil {
			a.Release()
		}
	}
}

// PublishEvent publishes an event to all subscribers of the topic.
// Fan-out is independent: one subscriber failure doesn't block others.
//
// Memory ownership is reference-aware: the shared payload bytes are physically
// reserved ONCE (the physical allocation is not duplicated per subscriber).
// Each enqueued queue entry retains one reference; the reservation is released
// exactly once when the last reference is gone (final dequeue, queue removal,
// deregistration, or shutdown). If no queue entry retains the reservation, it is
// rolled back atomically so failed fan-out never retains references.
func (m *MessagingImpl) PublishEvent(ctx context.Context, msg *MessageEnvelope) (*PublishResult, error) {
	// Validate event envelope
	if msg.Type != "event" {
		return nil, &DeliveryError{Code: "invalid_event", Message: "message type must be 'event'"}
	}
	if msg.Topic == "" {
		return nil, &DeliveryError{Code: "missing_topic", Message: "topic is required for events"}
	}
	if msg.Method != "" {
		return nil, &DeliveryError{Code: "invalid_event", Message: "method must be empty for events"}
	}

	result := &PublishResult{
		MessageID: msg.MessageID,
		Topic:     msg.Topic,
	}

	// Resolve subscribers for the topic
	subscribers := m.subscriptions.GetSubscribers(msg.Topic)
	result.Subscribers = len(subscribers)

	if len(subscribers) == 0 {
		return result, nil // No subscribers, nothing to deliver
	}

	// Reserve the physical payload bytes once, before fan-out. Each queue entry
	// that successfully enqueues retains one reference; the reservation is
	// released when the last reference is gone.
	amount := int64(len(msg.Payload))
	var owner *budget.Owner
	if m.memoryTracker != nil {
		owner = budget.Reserve(m.memoryTracker, amount)
		if owner == nil && amount > 0 {
			// Budget exhausted — the physical allocation cannot be reserved,
			// so no subscriber is enqueued and no path can retain references.
			return result, m.memoryTracker.ErrorBudgetExceeded()
		}
	}

	// Fan-out to all subscribers independently.
	// EnqueueToGenerationWithOwner atomically validates the subscriber's generation and performs
	// enqueue under the Registry lock, ensuring delivery is atomic relative to deregistration.
	for _, sub := range subscribers {
		// Create a copy of the envelope for each subscriber
		// (payload ownership: each subscriber gets their own release-once reference,
		// sharing the same physical bytes)
		subMsg := &MessageEnvelope{
			MessageID:   msg.MessageID,
			ParentID:    "",
			TraceID:     msg.TraceID,
			WorkflowID:  msg.WorkflowID,
			Auth:        msg.Auth, // transit token travels to subscribers like any other envelope field
			Source:      msg.Source,
			Destination: sub.ServiceID,
			Method:      "",
			// http_method is a request-only concept; events never carry one
			// (core validation rejects it earlier — this keeps the copy honest).
			HTTPMethod: "",
			Topic:      msg.Topic,
			Type:       "event",
			Timestamp:  msg.Timestamp,
			Payload:    msg.Payload, // RawMessage is a byte slice; safe to share read-only
		}

		// Atomic validation + enqueue: if the subscriber was deregistered and re-registered,
		// EnqueueToGenerationWithOwner will detect the stale generation and fail. This eliminates the
		// TOCTOU window where validation and enqueue were separate operations.
		err := m.queues.EnqueueToGenerationWithOwner(sub.ServiceID, sub.InstanceID, sub.Generation, subMsg, owner)
		if err != nil {
			result.Failed++
			result.Errors = append(result.Errors, fmt.Sprintf("failed to enqueue for %s:%s (gen %d): %v",
				sub.ServiceID, sub.InstanceID, sub.Generation, err))
		} else {
			result.Delivered++

			// Notify poller that new message is available
			m.NotifyPoller(sub.ServiceID, sub.InstanceID, subMsg)
		}
	}

	// If no queue entry retained the reservation (all enqueues failed), roll the
	// physical reservation back so the tracker is not leaked.
	if owner != nil && owner.Refs() == 0 {
		owner.ReleaseAll()
	}

	return result, nil
}

// Subscribe registers an instance subscription to a topic.
func (m *MessagingImpl) Subscribe(serviceID, instanceID, topic string) error {
	// Get current generation from Registry (sole authority)
	generation := m.generationProvider.GetGeneration(serviceID, instanceID)
	if generation == 0 {
		return &DeliveryError{Code: "instance_not_registered", Message: fmt.Sprintf("instance %s:%s is not registered", serviceID, instanceID)}
	}

	// Atomic queue acquisition: validates and acquires in one operation
	_, err := m.queues.AcquireQueue(serviceID, instanceID, generation)
	if err != nil {
		return &DeliveryError{Code: "stale_generation", Message: fmt.Sprintf("instance %s:%s was replaced during subscribe (requested gen %d): %v", serviceID, instanceID, generation, err)}
	}

	return m.subscriptions.Subscribe(serviceID, instanceID, topic, generation)
}

// Unsubscribe removes an instance subscription from a topic.
func (m *MessagingImpl) Unsubscribe(serviceID, instanceID, topic string) error {
	return m.subscriptions.Unsubscribe(serviceID, instanceID, topic)
}

// GetSubscribers returns all subscriptions for a topic.
func (m *MessagingImpl) GetSubscribers(topic string) []Subscription {
	return m.subscriptions.GetSubscribers(topic)
}

// ListSubscriptions returns all subscriptions across all topics.
func (m *MessagingImpl) ListSubscriptions() []Subscription {
	return m.subscriptions.ListSubscriptions()
}

// ListTopics returns all topics that have subscribers.
func (m *MessagingImpl) ListTopics() []string {
	return m.subscriptions.ListTopics()
}

// DeliverResponse correlates a response with its pending request.
// Returns true if the response was successfully correlated and delivered.
// Validates that the responder is still on the same registration generation as when
// the request was routed, preventing stale-generation responses after re-registration.
func (m *MessagingImpl) DeliverResponse(response *MessageEnvelope) bool {
	if response.ParentID == "" {
		return false
	}

	// Validate correlation metadata before attempting completion
	pending, ok := m.pending.Get(response.ParentID)
	if !ok {
		// Request already completed or not found
		return false
	}

	reqEnv := pending.Envelope

	// Verify TraceID matches
	if reqEnv.TraceID != response.TraceID {
		// Correlation mismatch - leave request in registry for timeout/cancel
		return false
	}

	// Verify Source/Destination are swapped correctly
	if reqEnv.Destination != response.Source || reqEnv.Source != response.Destination {
		return false
	}

	// Verify Method matches
	if reqEnv.Method != response.Method {
		return false
	}

	// Atomic generation validation and delivery: the Registry lock is held during both
	// the generation check and the PendingRequest completion, eliminating the TOCTOU race.
	return m.generationProvider.ValidateAndDeliverResponse(pending.ServiceID, pending.InstanceID, pending.Generation, func() bool {
		return m.pending.Complete(response.ParentID, response)
	})
}

// DeliverResponseWithAuth delivers a response with responder identity and generation validation.
// Validates that the authenticated principal matches the expected responder identity from the
// pending request, including the registration generation. This prevents stale-generation
// responses from being delivered after an instance is deregistered and re-registered.
//
// The generation validation and PendingRequest completion are performed atomically under
// the Registry lock via ValidateAndDeliverResponse, eliminating the TOCTOU race where a
// response could pass generation validation but be delivered after the instance was replaced.
func (m *MessagingImpl) DeliverResponseWithAuth(response *MessageEnvelope, serviceID, instanceID string) bool {
	if response.ParentID == "" {
		return false
	}

	// Validate correlation metadata before attempting completion
	pending, ok := m.pending.Get(response.ParentID)
	if !ok {
		// Request already completed or not found
		return false
	}

	// Validate that the authenticated principal matches the expected responder
	if pending.ServiceID != serviceID || pending.InstanceID != instanceID {
		return false
	}

	reqEnv := pending.Envelope

	// Verify TraceID matches
	if reqEnv.TraceID != response.TraceID {
		return false
	}

	// Verify Source/Destination are swapped correctly
	if reqEnv.Destination != response.Source || reqEnv.Source != response.Destination {
		return false
	}

	// Verify Method matches
	if reqEnv.Method != response.Method {
		return false
	}

	// Atomic generation validation and delivery: the Registry lock is held during both
	// the generation check and the PendingRequest completion, eliminating the TOCTOU race.
	// If deregistration/re-registration occurs between these operations, it will block
	// on the Registry lock until the response delivery is complete.
	return m.generationProvider.ValidateAndDeliverResponse(serviceID, instanceID, pending.Generation, func() bool {
		return m.pending.Complete(response.ParentID, response)
	})
}

// RegisterPoller registers a channel to receive messages for an instance.
func (m *MessagingImpl) RegisterPoller(serviceID, instanceID string, ch chan *MessageEnvelope) {
	key := serviceID + ":" + instanceID
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pollers[key] = ch
}

// UnregisterPoller removes a poller channel for an instance.
func (m *MessagingImpl) UnregisterPoller(serviceID, instanceID string) {
	key := serviceID + ":" + instanceID
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.pollers, key)
}

// NotifyPoller sends a message to the registered poller for an instance.
func (m *MessagingImpl) NotifyPoller(serviceID, instanceID string, msg *MessageEnvelope) {
	key := serviceID + ":" + instanceID
	m.mu.Lock()
	ch, ok := m.pollers[key]
	m.mu.Unlock()

	if ok {
		select {
		case ch <- msg:
			// Message delivered to poller
		default:
			// Poller not ready, message stays in queue
		}
	}
}

// HandleInstanceDeregistered cleans up the queue and the request poll slot for
// a specific registration generation. If generation is 0, removes all queues
// and slots for that instance (wildcard). Always cancels pending requests and
// subscriptions regardless of generation. Sealing the slot wakes parked
// request pollers immediately and releases the budget reference of any request
// still waiting in the mailbox.
func (m *MessagingImpl) HandleInstanceDeregistered(serviceID, instanceID string, generation uint64) {
	if generation == 0 {
		// Wildcard: remove all queues for this instance
		m.queues.RemoveAllForInstance(serviceID, instanceID)
		m.slots.sealInstance(serviceID, instanceID)
	} else {
		// Remove only the specific registration's queue
		m.queues.RemoveQueue(serviceID, instanceID, generation)
		m.slots.removeAndSeal(serviceID, instanceID, generation)
	}

	// Cancel all pending requests targeting this specific registration identity
	m.pending.CancelByInstance(serviceID, instanceID, generation)

	// Remove subscriptions for this specific registration identity only.
	// If generation is 0 (wildcard), remove all subscriptions for the instance.
	if generation == 0 {
		m.subscriptions.RemoveInstance(serviceID, instanceID)
	} else {
		m.subscriptions.RemoveInstance(serviceID, instanceID, generation)
	}
}

// HandleInstanceUnhealthy releases the in-flight request legs targeting an
// instance the registry has just marked unhealthy (heartbeat timeout — a
// silent death, not a graceful deregister). It cancels the pending requests
// for that registration identity, so each caller's waitForResponse unblocks on
// pending.Done and returns the external-cancellation error
// (ErrInstanceDeregistered), freeing the pool worker (or handler goroutine)
// that was pinned to a responder that may never answer. Without this, a
// silently-dead responder would pin every leg waiting on it until the caller
// itself gave up — and a caller without a client timeout would pin it forever.
//
// Unlike HandleInstanceDeregistered, this deliberately does NOT tear down the
// mailbox slot or event queue: an unhealthy instance can recover (Heartbeat /
// UpdateHeartbeat restore StateHealthy and re-admit it to routing), and keeping
// its queues preserves that recovery. A leg that already handed a message into
// the dead instance's mailbox leaves that entry to the slot's own seal/expiry
// (bounded by mailbox(1) and its budget reservation) — the same bounded edge
// the deregister path documents.
func (m *MessagingImpl) HandleInstanceUnhealthy(serviceID, instanceID string, generation uint64) {
	m.pending.CancelByInstance(serviceID, instanceID, generation)
}

// Shutdown cleans up all resources.
func (m *MessagingImpl) Shutdown() {
	m.shutdown.Store(true)

	// Mark all pending requests as shutdown. This releases every bound admission
	// token exactly once via the pending registry.
	m.pending.ShutdownAll()

	// Defensive reset: counters should already be zero after every admission was
	// released, but reset deterministically so a late or zeroed release can never
	// leave stale counters behind.
	m.admissionMu.Lock()
	m.pendingByService = make(map[string]int)
	m.pendingTotal = 0
	m.admissionMu.Unlock()

	// Remove all queues. Every remaining queue entry releases its memory ownership
	// exactly once here.
	m.queues.RemoveAll()

	// Seal every poll slot: mailboxes are drained (each waiting request
	// releases its budget reference exactly once) and parked request pollers
	// wake up immediately.
	m.slots.sealAll()

	// Close poller channels
	m.mu.Lock()
	for _, ch := range m.pollers {
		close(ch)
	}
	m.pollers = make(map[string]chan *MessageEnvelope)
	m.mu.Unlock()
}

// GetQueueLength returns the current queue length for an instance (for monitoring).
func (m *MessagingImpl) GetQueueLength(serviceID, instanceID string) int {
	generation := m.generationProvider.GetGeneration(serviceID, instanceID)
	if generation == 0 {
		return 0
	}
	q := m.queues.GetQueue(serviceID, instanceID, generation)
	if q == nil {
		return 0
	}
	return q.Len()
}

// TotalQueueDepth returns the sum of queued messages across all active instance
// queues. It is a concrete (non-interface) method — read at scrape time by the
// metrics layer. Only pub/sub event queues are counted: the request/response
// path hands requests off directly to poll slots and never buffers them.
func (m *MessagingImpl) TotalQueueDepth() int {
	return m.queues.TotalDepth()
}

// EnqueueDirect queues a message directly for an instance without routing.
// Caller must provide the generation for identity-bound delivery.
//
// The memory reservation is retained by the queue entry on success; it is
// released exactly once on dequeue/removal/shutdown. Rollback paths release
// the reservation immediately because no queue entry retains it.
func (m *MessagingImpl) EnqueueDirect(serviceID, instanceID string, generation uint64, msg *MessageEnvelope) error {
	// 1. Reserve memory budget before any fallible work.
	amount := int64(len(msg.Payload))
	var owner *budget.Owner
	if m.memoryTracker != nil {
		owner = budget.Reserve(m.memoryTracker, amount)
		if owner == nil && amount > 0 {
			return &DeliveryError{Code: "budget_exceeded", Message: fmt.Sprintf("memory budget exceeded: %v", m.memoryTracker.ErrorBudgetExceeded())}
		}
	}

	// 2. Atomic queue acquisition: validates and creates queue if needed.
	_, err := m.queues.AcquireQueue(serviceID, instanceID, generation)
	if err != nil {
		if owner != nil {
			owner.ReleaseAll()
		}
		return &DeliveryError{Code: "stale_generation", Message: fmt.Sprintf("target registration has been replaced (requested gen %d): %v", generation, err)}
	}

	// 3. Enqueue with explicit ownership transfer. The queue entry retains the
	//    reservation; it is NOT released here.
	err = m.queues.EnqueueToGenerationWithOwner(serviceID, instanceID, generation, msg, owner)
	if err != nil {
		if owner != nil {
			owner.ReleaseAll()
		}
		return &DeliveryError{Code: "stale_generation", Message: fmt.Sprintf("target registration has been replaced (requested gen %d): %v", generation, err)}
	}
	return nil
}

// PollDirect polls an instance directly for messages with timeout.
// Multiplexes the request mailbox (direct handoffs) and the event queue
// (pub/sub fan-out) of the instance's current registration generation,
// binding the poll to that identity so it never reads messages meant for a
// newer registration if the instance is deregistered and re-registered while
// the poll is in flight.
func (m *MessagingImpl) PollDirect(ctx context.Context, serviceID, instanceID string, timeout time.Duration) (*MessageEnvelope, error) {
	// Capture current generation for this instance
	generation := m.generationProvider.GetGeneration(serviceID, instanceID)
	if generation == 0 {
		return nil, &DeliveryError{Code: "instance_not_registered", Message: fmt.Sprintf("instance %s:%s is not registered", serviceID, instanceID)}
	}

	msg := m.parkForDelivery(ctx, serviceID, instanceID, generation, timeout)
	if msg == nil {
		return nil, &DeliveryError{Code: "timeout", Message: "no messages available within timeout"}
	}
	return msg, nil
}

// PollDirectWithGeneration polls a specific registration generation for
// messages. Multiplexes the request mailbox and the event queue of that
// generation; a stale generation fails fast (parity with the old queue-miss
// behavior).
func (m *MessagingImpl) PollDirectWithGeneration(ctx context.Context, serviceID, instanceID string, generation uint64, timeout time.Duration) (*MessageEnvelope, error) {
	msg := m.parkForDelivery(ctx, serviceID, instanceID, generation, timeout)
	if msg == nil {
		return nil, &DeliveryError{Code: "timeout", Message: "no messages available within timeout"}
	}
	return msg, nil
}

// parkForDelivery implements the unified poll wait for a destination
// generation. It multiplexes two wake sources:
//   - the request mailbox (direct handoffs from DeliverRequest), checked
//     first because requests are latency-sensitive;
//   - the event queue (pub/sub fan-out), which keeps the queue mechanism.
//
// Returns the next message, or nil when the timeout expires, the context is
// canceled, the generation goes stale, or the slot is sealed
// (deregistration/shutdown — the seal drains the mailbox, so nothing is
// delivered afterwards).
func (m *MessagingImpl) parkForDelivery(ctx context.Context, serviceID, instanceID string, generation uint64, timeout time.Duration) *MessageEnvelope {
	// Bind the poll to the exact registration identity: a stale or missing
	// generation fails fast (parity with the old queue-lookup miss).
	if m.generationProvider.GetGeneration(serviceID, instanceID) != generation {
		return nil
	}

	slot := m.slots.getOrCreate(serviceID, instanceID, generation)

	// Close the create-after-seal race: deregistration can seal (and drop)
	// the slot between the check above and the creation here. The slot just
	// created belongs to a generation that is no longer current — drop it.
	if m.generationProvider.GetGeneration(serviceID, instanceID) != generation {
		m.slots.removeAndSeal(serviceID, instanceID, generation)
		return nil
	}

	// The event queue (pub/sub fan-out). Nil when the instance has no queue —
	// the nil channels below simply never fire in the select.
	var queue *InstanceQueue
	var queueDone <-chan struct{}
	if m.generationProvider != nil {
		queue = m.queues.GetQueue(serviceID, instanceID, generation)
		if queue != nil {
			queueDone = queue.RemovalDone()
		}
	}

	var deadline <-chan time.Time // created on the first empty wait
	for {
		// 1. Request mailbox first — requests are latency-sensitive.
		if h := slot.take(); h != nil {
			if h.owner != nil {
				h.owner.ReleaseRef() // request delivered: reservation reference ends
			}
			return h.msg
		}

		// 2. Event queue.
		var wakeup chan struct{}
		if queue != nil {
			msg, w, removed := queue.DequeueOrWakeup()
			if removed {
				return nil
			}
			if msg != nil {
				return msg
			}
			wakeup = w
		}

		// 3. Park on every wake source. The deadline is created lazily so the
		//    timeout bounds the total wait across wakeups (parity with
		//    DequeueWithTimeout).
		if deadline == nil {
			deadline = time.After(timeout)
		}
		select {
		case h := <-slot.mailbox:
			// A handoff landed while parked.
			if h.owner != nil {
				h.owner.ReleaseRef()
			}
			return h.msg
		case <-slot.done:
			// Slot sealed (deregistration/shutdown): the seal drained the
			// mailbox and the queue was removed alongside — nothing to
			// deliver.
			return nil
		case <-wakeup:
			// An event was enqueued; re-check.
		case <-queueDone:
			// The event queue was removed; the slot seal wakes this poll too.
			return nil
		case <-ctx.Done():
			return nil
		case <-deadline:
			return nil
		}
	}
}

// GetGeneration returns the current generation for an instance from Registry.
func (m *MessagingImpl) GetGeneration(serviceID, instanceID string) uint64 {
	return m.generationProvider.GetGeneration(serviceID, instanceID)
}

// EnsureQueueAndGetGeneration ensures a queue exists for the instance and returns its generation.
// Uses atomic queue acquisition to validate and acquire in one operation.
func (m *MessagingImpl) EnsureQueueAndGetGeneration(serviceID, instanceID string) (uint64, error) {
	// Get current generation from Registry (sole authority)
	generation := m.generationProvider.GetGeneration(serviceID, instanceID)
	if generation == 0 {
		return 0, &DeliveryError{Code: "instance_not_registered", Message: fmt.Sprintf("instance %s:%s is not registered", serviceID, instanceID)}
	}

	// Atomic queue acquisition: validates and acquires in one operation
	_, err := m.queues.AcquireQueue(serviceID, instanceID, generation)
	if err != nil {
		return 0, &DeliveryError{Code: "stale_generation", Message: fmt.Sprintf("instance %s:%s was replaced during queue setup (requested gen %d): %v", serviceID, instanceID, generation, err)}
	}

	return generation, nil
}
