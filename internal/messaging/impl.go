package messaging

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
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
	ErrMessagingShutdown    = &DeliveryError{Code: "messaging_shutdown", Message: "messaging component is shutting down"}
	// ErrDeliveryFailed reports that the synchronous push to the destination
	// did not produce a usable response: the instance is unreachable, its
	// address is missing, it answered with a non-2xx status (its handler
	// failed), or its response could not be parsed. There is no retry and no
	// buffering — the exchange simply failed.
	ErrDeliveryFailed = &DeliveryError{Code: "delivery_failed", Message: "destination did not deliver a response"}
	// ErrDeliveryTimeout reports that the destination accepted the push but
	// did not complete it within the configured delivery window.
	ErrDeliveryTimeout = &DeliveryError{Code: "delivery_timeout", Message: "destination did not respond within the delivery timeout"}
	// ErrCapacityExhausted is the request path's only backpressure signal: the
	// in-flight capacity array is full, so the exchange is rejected structurally
	// instead of being queued or arbitrated. The caller should retry later or
	// the deployment should add destination instances / raise the capacity.
	ErrCapacityExhausted = &DeliveryError{Code: "capacity_exhausted", Message: "in-flight request capacity is exhausted"}
	// ErrNoAddress reports a routed destination that has no registered address
	// to push to — a request-capable instance must register its address.
	ErrNoAddress = &DeliveryError{Code: "delivery_failed", Message: "destination instance has no registered address"}
)

// PushPath is the URL path, appended to a destination instance's registered
// address, on which MeshHub delivers request pushes. The SDK server exposes
// its push handler at the same path (sdk.PushPath); the two must stay in sync.
const PushPath = "/meshhub/request"

// pushMaxResponseBytes bounds the response body read from a destination during
// a push, mirroring the request body limit: the hub never buffers an unbounded
// response on behalf of a sender.
const pushMaxResponseBytes = 10 << 20 // 10 MB

// DefaultPushDeliveryTimeout is the backstop on how long a single push waits
// for the destination to complete the exchange. The sender's own context
// always governs first (a disconnected sender cancels its push); this only
// bounds exchanges against a destination that accepts the connection but
// never answers. A non-positive configured value disables it.
const DefaultPushDeliveryTimeout = 30 * time.Second

// MessagingImpl implements the Messaging interface. The request path is a
// synchronous push: a request is routed to a destination instance and handed
// to it over a single blocking HTTP call; the destination's business response
// is the response of that same call. There is no pending registry, no mailbox,
// no queue, and no response correlation on this path — the only in-flight
// structure is the fixed CAS capacity array that bounds concurrent exchanges.
// Pub/sub keeps its per-instance event queues and pollers, unchanged.
type MessagingImpl struct {
	router             router.Router
	queues             *QueueManager // pub/sub event queues only
	subscriptions      *SubscriptionManager
	generationProvider GenerationProvider // Registry is the sole generation authority
	memoryTracker      *budget.Tracker    // pub/sub event-queue memory budget
	capacity           *capacity          // request-path in-flight bound (CAS slot array)
	pushClient         *http.Client       // shared client for destination pushes
	pushTimeout        time.Duration      // per-push delivery backstop (<=0 disables)
	mu                 sync.RWMutex
	pollers            map[string]chan *MessageEnvelope // pub/sub poller wakeups, keyed by serviceID:instanceID
	shutdown           atomic.Bool                      // Set to true when Shutdown() is called
}

// MessagingOption is a functional option for configuring the Messaging implementation.
type MessagingOption func(*MessagingImpl)

// WithMemoryBudget sets the aggregate memory budget for queued pub/sub events.
func WithMemoryBudget(limit int64) MessagingOption {
	return func(m *MessagingImpl) { m.memoryTracker = budget.NewTracker(limit) }
}

// WithMaxInflightRequests sets the size of the in-flight capacity array — the
// structural bound on concurrent request exchanges. Values <= 0 select the
// default.
func WithMaxInflightRequests(n int) MessagingOption {
	return func(m *MessagingImpl) { m.capacity = newCapacity(n) }
}

// WithPushDeliveryTimeout sets the per-push delivery backstop. A non-positive
// value disables it (the sender's context alone governs the wait).
func WithPushDeliveryTimeout(d time.Duration) MessagingOption {
	return func(m *MessagingImpl) { m.pushTimeout = d }
}

// WithPushHTTPClient overrides the HTTP client used for destination pushes.
// Intended for tests that need to control transport behavior; production uses
// the pooled default.
func WithPushHTTPClient(c *http.Client) MessagingOption {
	return func(m *MessagingImpl) {
		if c != nil {
			m.pushClient = c
		}
	}
}

// NewMessaging creates a new Messaging implementation.
func NewMessaging(rtr router.Router, queueCapacity int, genProvider GenerationProvider, opts ...MessagingOption) *MessagingImpl {
	m := &MessagingImpl{
		router:             rtr,
		queues:             NewQueueManager(queueCapacity, genProvider),
		subscriptions:      NewSubscriptionManager(),
		generationProvider: genProvider,
		capacity:           newCapacity(DefaultInflightCapacity),
		pushClient:         newPushClient(),
		pushTimeout:        DefaultPushDeliveryTimeout,
		pollers:            make(map[string]chan *MessageEnvelope),
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

// newPushClient builds the shared HTTP client for destination pushes: pooled
// connections (the hub pushes to many instance addresses), a bounded dial, and
// no hidden response-header deadline (the per-push delivery timeout and the
// sender's context govern the wait).
func newPushClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DialContext:         (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConns:        1024,
			MaxIdleConnsPerHost: 128,
			IdleConnTimeout:     90 * time.Second,
			TLSHandshakeTimeout: 10 * time.Second,
		},
	}
}

// SendRequest sends a request and returns the destination's response.
//
// The exchange is a single synchronous push: the request is routed to a healthy
// destination instance, a capacity slot is claimed, and the envelope is handed
// to that instance over one blocking HTTP call to its registered address. The
// instance processes the request and its business response is the response of
// that same call, which SendRequest returns. There is no queue, no mailbox, no
// pending entry, and no separate response leg — when the call returns, the
// exchange is complete.
//
// Failures are immediate and typed: a routing failure passes through; a
// destination with no address, an unreachable destination, a non-2xx answer, or
// an unparseable response yields ErrDeliveryFailed; an exhausted delivery
// window yields ErrDeliveryTimeout; a full capacity array yields
// ErrCapacityExhausted. None of these are retried or buffered.
func (m *MessagingImpl) SendRequest(ctx context.Context, msg *MessageEnvelope) (*MessageEnvelope, error) {
	if m.shutdown.Load() {
		return nil, ErrMessagingShutdown
	}

	// Route to a healthy destination instance. Routing errors pass through with
	// their original types so the transport maps them to wire codes.
	route, err := m.router.RouteMessage(&router.RouteRequest{
		Destination: msg.Destination,
		Method:      msg.Method,
		Type:        msg.Type,
	})
	if err != nil {
		return nil, err
	}

	// A request-capable destination must have a registered address to push to.
	// Checked before claiming a slot so a misconfigured destination does not
	// consume capacity.
	if route.Address == "" {
		return nil, ErrNoAddress
	}

	// Fail fast on an already-dead context before claiming capacity.
	if ctxErr := ctx.Err(); ctxErr != nil {
		if ctxErr == context.DeadlineExceeded {
			return nil, ErrTimeout
		}
		return nil, ErrCancelled
	}

	// Claim the in-flight capacity slot for the duration of the push. A full
	// array is the structural backpressure: reject, do not buffer.
	idx, ok := m.capacity.acquire()
	if !ok {
		return nil, ErrCapacityExhausted
	}
	defer m.capacity.release(idx)

	return m.push(ctx, msg, route)
}

// push performs the single synchronous HTTP call that delivers a request to its
// destination and returns the destination's business response. The call is
// bound by the sender's context (a disconnected sender cancels it) and, unless
// disabled, by the delivery-timeout backstop.
func (m *MessagingImpl) push(ctx context.Context, msg *MessageEnvelope, route *router.RouteResult) (*MessageEnvelope, error) {
	pushCtx := ctx
	var cancel context.CancelFunc
	if m.pushTimeout > 0 {
		pushCtx, cancel = context.WithTimeout(ctx, m.pushTimeout)
		defer cancel()
	}

	body, err := msg.MarshalEnvelope()
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(pushCtx, http.MethodPost, route.Address+PushPath, bytes.NewReader(body))
	if err != nil {
		return nil, ErrDeliveryFailed
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := m.pushClient.Do(req)
	if err != nil {
		// Classify the failure against the sender's context first: a sender that
		// gave up or timed out produced a cancellation/timeout, not a delivery
		// failure. Otherwise the delivery window expired or the destination was
		// unreachable / answered unusably.
		if ctxErr := ctx.Err(); ctxErr != nil {
			if ctxErr == context.DeadlineExceeded {
				return nil, ErrTimeout
			}
			return nil, ErrCancelled
		}
		if pushCtx.Err() == context.DeadlineExceeded {
			return nil, ErrDeliveryTimeout
		}
		return nil, ErrDeliveryFailed
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, pushMaxResponseBytes))
	if err != nil {
		return nil, ErrDeliveryFailed
	}

	// A non-2xx answer means the destination's handler failed (or it rejected
	// the push): the exchange did not produce a response. No retry, no buffering.
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, ErrDeliveryFailed
	}

	out, err := ParseEnvelope(respBody)
	if err != nil {
		return nil, ErrDeliveryFailed
	}
	return out, nil
}

// SendRequestBatch is the batch-native request pipeline. The caller has already
// validated the envelopes and resolved their routes (routes must be parallel to
// msgs); this path never re-routes.
//
// Externally synchronous, internally parallel: every leg is a full synchronous
// push (claim a capacity slot → push → release) executed in its own worker from
// the fixed pool, and the call blocks until all legs finish. Results are
// returned in input order. The first leg failure cancels the siblings through
// the batch context and the batch returns that error — legs already delivered
// to their destinations are bounded orphans whose late responses are dropped
// (the hub holds no state for them). No goroutine is spawned per batch.
func (m *MessagingImpl) SendRequestBatch(ctx context.Context, msgs []*MessageEnvelope, routes []*router.RouteResult) ([]*MessageEnvelope, error) {
	if m.shutdown.Load() {
		return nil, ErrMessagingShutdown
	}
	n := len(msgs)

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
			results[i], errs[i] = m.sendLeg(batchCtx, msgs[i], routes[i])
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

// sendLeg is one batch leg: a full synchronous push for an already-routed
// envelope. It claims its own capacity slot, pushes, and releases the slot; the
// sender's (batch) context cancels the push when a sibling fails first.
func (m *MessagingImpl) sendLeg(ctx context.Context, msg *MessageEnvelope, route *router.RouteResult) (*MessageEnvelope, error) {
	if route.Address == "" {
		return nil, ErrNoAddress
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		if ctxErr == context.DeadlineExceeded {
			return nil, ErrTimeout
		}
		return nil, ErrCancelled
	}
	idx, ok := m.capacity.acquire()
	if !ok {
		return nil, ErrCapacityExhausted
	}
	defer m.capacity.release(idx)
	return m.push(ctx, msg, route)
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

// HandleInstanceDeregistered cleans up the pub/sub state for a specific
// registration generation: the instance's event queue and its subscriptions.
// If generation is 0, all queues and subscriptions for that instance are
// removed (wildcard). The request path holds no per-instance state, so there is
// nothing else to tear down — in-flight pushes to this instance fail or time
// out on their own, and the registry has already stopped routing to it.
func (m *MessagingImpl) HandleInstanceDeregistered(serviceID, instanceID string, generation uint64) {
	if generation == 0 {
		// Wildcard: remove all queues for this instance
		m.queues.RemoveAllForInstance(serviceID, instanceID)
	} else {
		// Remove only the specific registration's queue
		m.queues.RemoveQueue(serviceID, instanceID, generation)
	}

	// Remove subscriptions for this specific registration identity only.
	// If generation is 0 (wildcard), remove all subscriptions for the instance.
	if generation == 0 {
		m.subscriptions.RemoveInstance(serviceID, instanceID)
	} else {
		m.subscriptions.RemoveInstance(serviceID, instanceID, generation)
	}
}

// Shutdown cleans up all resources. New requests are rejected immediately
// (ErrMessagingShutdown); in-flight pushes complete or fail on their own — the
// hub tracks none of them, and Core.Stop waits for the admitted handlers that
// own them. Pub/sub queues are removed (each remaining entry releases its
// memory ownership exactly once) and poller channels are closed.
func (m *MessagingImpl) Shutdown() {
	m.shutdown.Store(true)

	// Remove all queues. Every remaining queue entry releases its memory
	// ownership exactly once here.
	m.queues.RemoveAll()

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
// metrics layer. Only pub/sub event queues are counted: the request path pushes
// synchronously and never buffers.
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

// PollDirect polls an instance's event queue with a timeout. The request path
// is push-delivered and never polls; only pub/sub events are polled. Captures
// the current generation at validation time.
func (m *MessagingImpl) PollDirect(ctx context.Context, serviceID, instanceID string, timeout time.Duration) (*MessageEnvelope, error) {
	generation := m.generationProvider.GetGeneration(serviceID, instanceID)
	if generation == 0 {
		return nil, &DeliveryError{Code: "instance_not_registered", Message: fmt.Sprintf("instance %s:%s is not registered", serviceID, instanceID)}
	}
	msg := m.dequeueEvents(ctx, serviceID, instanceID, generation, timeout)
	if msg == nil {
		return nil, &DeliveryError{Code: "timeout", Message: "no messages available within timeout"}
	}
	return msg, nil
}

// PollDirectWithGeneration polls a specific registration generation's event
// queue. A stale generation fails fast (parity with the previous queue-miss
// behavior).
func (m *MessagingImpl) PollDirectWithGeneration(ctx context.Context, serviceID, instanceID string, generation uint64, timeout time.Duration) (*MessageEnvelope, error) {
	if m.generationProvider.GetGeneration(serviceID, instanceID) != generation {
		return nil, &DeliveryError{Code: "timeout", Message: "no messages available within timeout"}
	}
	msg := m.dequeueEvents(ctx, serviceID, instanceID, generation, timeout)
	if msg == nil {
		return nil, &DeliveryError{Code: "timeout", Message: "no messages available within timeout"}
	}
	return msg, nil
}

// dequeueEvents waits up to timeout for the next event of a generation's queue.
// The queue's own DequeueWithTimeout already multiplexes message arrival, queue
// removal, context cancellation, and the deadline, so no extra wake sources are
// needed now that the request mailbox is gone. Returns nil when nothing is
// delivered within the window.
func (m *MessagingImpl) dequeueEvents(ctx context.Context, serviceID, instanceID string, generation uint64, timeout time.Duration) *MessageEnvelope {
	q := m.queues.GetQueue(serviceID, instanceID, generation)
	if q == nil {
		return nil
	}
	return q.DequeueWithTimeout(ctx, timeout)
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
