package core

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"meshhub/internal/auth"
	"meshhub/internal/messaging"
	"meshhub/internal/pool"
	"meshhub/internal/registry"
	"meshhub/internal/router"
)

// CoreImpl is the implementation of the Core interface.
type CoreImpl struct {
	mu                 sync.RWMutex
	ready              bool
	stopped            bool
	inFlight           int           // Count of admitted operations that can still commit state
	doneCh             chan struct{} // Signaled when inFlight reaches 0 after shutdown begins
	shutdownCompleteCh chan struct{} // Closed when shutdown is fully complete (for concurrent Stop callers)
	registry           registry.Registry
	router             router.Router
	messaging          messaging.Messaging
	creds              *auth.CredentialStore

	// Test seams for deterministic interleaving control in shutdown admission tests.
	// When set, the corresponding method signals and waits before proceeding with
	// the component operation, allowing precise race window exploitation in tests.
	registerPauseCh       chan struct{} // Pause after IsReady in RegisterService
	publishPauseCh        chan struct{} // Pause after IsReady in PublishEvent
	subscribePauseCh      chan struct{} // Pause after IsReady in Subscribe
	handleIncomingPauseCh chan struct{} // Pause after IsReady in HandleIncoming
	afterStopCh           chan struct{} // Resume RegisterService after Stop returns
	afterStopCh2          chan struct{} // Resume PublishEvent after Stop returns
	afterStopCh3          chan struct{} // Resume Subscribe after Stop returns
	afterStopCh4          chan struct{} // Resume HandleIncoming after Stop returns
	PollStartCh           chan struct{} // Signal when PollQueueWithGeneration starts (for HTTP disconnect tests)
}

// CoreOption is a functional option for NewCore.
type CoreOption func(*coreConfig)

// coreConfig holds the tunable startup parameters of a Core.
type coreConfig struct {
	heartbeatTimeout time.Duration
}

// WithHeartbeatTimeout overrides the registry heartbeat timeout: how long an
// instance may go without a heartbeat before the registry marks it unhealthy
// and releases the request legs pinned to it. The default is 30s. It exists so
// tests can exercise the silent-death release path without waiting 30s.
func WithHeartbeatTimeout(d time.Duration) CoreOption {
	return func(c *coreConfig) { c.heartbeatTimeout = d }
}

// NewCore creates a new Core instance with an in-memory Registry, Router, and Messaging.
func NewCore(opts ...CoreOption) *CoreImpl {
	cfg := coreConfig{heartbeatTimeout: 30 * time.Second}
	for _, opt := range opts {
		opt(&cfg)
	}

	// Resource budget limits (approved defaults from Stage 8.1.6)
	reg := registry.NewRegistry(cfg.heartbeatTimeout,
		registry.WithMaxServices(1000),
		registry.WithMaxInstancesPerService(100),
		registry.WithMaxTotalInstances(10000))
	rtr := router.NewRouter(reg)
	// Pass registry as the generation provider to messaging (sole authority)
	msg := messaging.NewMessaging(rtr, 1000, reg,
		messaging.WithMemoryBudget(536870912), // 512 MB aggregate memory budget
		messaging.WithMaxPendingRequests(10000))
	// When the heartbeat checker marks a silently-dead instance unhealthy,
	// release the request legs pinned to it (MessagingImpl.HandleInstanceUnhealthy)
	// so they fail fast instead of blocking on a responder that may never answer.
	// Set before Start so the heartbeat goroutine observes the hook.
	reg.SetUnhealthyHook(msg.HandleInstanceUnhealthy)
	// Create credential store with 24-hour grace period (approved in Stage 8.1.6)
	creds := auth.NewCredentialStore(24*time.Hour, reg)
	return &CoreImpl{
		registry:  reg,
		router:    rtr,
		messaging: msg,
		creds:     creds,
	}
}

// Start initializes the Core and marks it as ready.
// After Stop() is called, Start() cannot be called again (terminal lifecycle).
func (c *CoreImpl) Start(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.ready {
		// Already started — idempotent
		return nil
	}

	if c.stopped {
		// Terminal lifecycle: cannot restart after Stop()
		return &CoreError{Code: ErrNotReady, Message: "core has been stopped; cannot restart"}
	}

	// Start registry heartbeat checker
	c.registry.Start()

	c.ready = true
	return nil
}

// Stop shuts down the Core and releases resources.
// Waits for all admitted in-flight operations to complete before tearing down
// components, ensuring no operation can commit state after Stop returns.
// Concurrent Stop callers all wait for the same shutdown completion.
func (c *CoreImpl) Stop(ctx context.Context) error {
	c.mu.Lock()

	if c.stopped {
		// Shutdown already in progress or complete — wait for completion
		var completeCh chan struct{}
		if c.shutdownCompleteCh != nil {
			completeCh = c.shutdownCompleteCh
		}
		c.mu.Unlock()

		if completeCh != nil {
			select {
			case <-completeCh:
				return nil
			case <-ctx.Done():
				return nil // Context cancelled, shutdown still proceeding
			}
		}
		return nil // Already fully stopped
	}

	c.stopped = true
	c.ready = false

	// Create channels for synchronization
	var doneCh chan struct{}
	if c.inFlight > 0 {
		doneCh = make(chan struct{})
		c.doneCh = doneCh
	}
	completeCh := make(chan struct{})
	c.shutdownCompleteCh = completeCh
	c.mu.Unlock()

	// Signal all pending operations to wake up (unblocks SendRequest waits)
	// This must happen before waiting for in-flight operations to avoid deadlock.
	c.messaging.Shutdown()

	// Wait for all admitted operations to finish their component mutations
	if doneCh != nil {
		select {
		case <-doneCh:
			// All in-flight operations completed
		case <-ctx.Done():
			// Context cancelled while waiting — proceed with shutdown anyway
		}
	}

	// Stop registry heartbeat checker
	c.registry.Stop()

	// Signal all concurrent Stop callers that shutdown is complete
	close(completeCh)

	return nil
}

// IsReady returns true if Core is initialized and accepting messages.
func (c *CoreImpl) IsReady() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.ready
}

// admit atomically checks if a state-changing operation can be admitted and,
// if so, increments the in-flight counter. Returns false if Core is not ready
// or shutdown has begun (no new operations will be admitted).
func (c *CoreImpl) admit() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.ready || c.stopped {
		return false
	}
	c.inFlight++
	return true
}

// complete decrements the in-flight counter. If shutdown has begun and no
// operations remain in-flight, signals that all admitted work is done so
// Stop() can proceed with component teardown.
func (c *CoreImpl) complete() {
	c.mu.Lock()
	c.inFlight--
	if c.stopped && c.inFlight == 0 && c.doneCh != nil {
		close(c.doneCh)
	}
	c.mu.Unlock()
}

// HandleIncoming processes an incoming message envelope.
// Returns a result envelope or an error categorized by type.
func (c *CoreImpl) HandleIncoming(ctx context.Context, msg *messaging.MessageEnvelope) (*messaging.MessageEnvelope, error) {
	if !c.admit() {
		return nil, &CoreError{
			Code:    ErrNotReady,
			Message: "core is not ready",
		}
	}
	defer c.complete()

	// Test seam: pause after admission to allow Stop() to interleave
	if c.handleIncomingPauseCh != nil {
		close(c.handleIncomingPauseCh)
		<-c.afterStopCh4
	}

	// Validate message metadata
	if err := validateMessage(msg); err != nil {
		return nil, err
	}

	// Check message type consistency with Method/Topic
	if err := validateMessageType(msg); err != nil {
		return nil, err
	}

	// Validate the optional HTTP-verb transit field (requests only)
	if err := validateHTTPMethod(msg); err != nil {
		return nil, err
	}

	// Validate the caller-supplied auth transit field (requests only)
	if err := validateAuth(msg); err != nil {
		return nil, err
	}

	// Stage 4: Route and deliver messages
	switch msg.Type {
	case "request":
		// Send request through the messaging layer. Errors are passed through
		// with their original types (*messaging.DeliveryError, *router.RoutingError)
		// so the transport layer can map them to their specific wire codes
		// (507 queue_full, 408 timeout, 404 not_found, ...). Flattening them
		// into a generic internal error would hide backpressure and routing
		// failures from clients (finding E-1 — fixed 2026-12-07).
		result, err := c.messaging.SendRequest(ctx, msg)
		if err != nil {
			return nil, err
		}
		return result, nil

	case "response":
		// Deliver response to waiting request
		if !c.messaging.DeliverResponse(msg) {
			return nil, &CoreError{
				Code:    ErrInternal,
				Message: fmt.Sprintf("failed to deliver response for parent_id=%s", msg.ParentID),
			}
		}
		// Response delivery is synchronous - no result envelope returned
		return nil, nil

	case "event":
		// Events use topic-based routing (Stage 5)
		result, err := c.messaging.PublishEvent(ctx, msg)
		if err != nil {
			return nil, &CoreError{
				Code:    ErrInternal,
				Message: fmt.Sprintf("failed to publish event: %v", err),
			}
		}
		// Return result info in envelope for HTTP layer to serialize
		resultEnv := &messaging.MessageEnvelope{
			MessageID: msg.MessageID,
			Type:      "publish_result",
			Timestamp: time.Now().Unix(),
			Payload:   []byte(fmt.Sprintf(`{"topic":"%s","subscribers":%d,"delivered":%d,"failed":%d}`, result.Topic, result.Subscribers, result.Delivered, result.Failed)),
		}
		return resultEnv, nil

	default:
		// Should not reach here due to validation above
		return nil, &CoreError{
			Code:    ErrInternal,
			Message: "unreachable code path",
		}
	}
}

// HandleIncomingBatch processes a batch of request envelopes with
// all-or-nothing admission. Phases:
//
//  1. Validate every envelope (type, required fields, http_method, auth,
//     unique message_id within the batch) — before any side effect. The
//     pending registry is keyed by message_id, so duplicates inside one
//     batch would silently corrupt correlation (finding E-4).
//  2. Route every destination exactly once (read-only) and KEEP the
//     results: a target without healthy instances fails the batch before
//     anything is enqueued, and the resolved routes are handed to the batch
//     pipeline instead of being recomputed per leg.
//  3. messaging.SendRequestBatch — the batch-native pipeline: budget,
//     admission and pending registration for the whole batch are resolved
//     with O(1) lock acquisitions before any enqueue, then each leg (queue
//     acquire → enqueue → wait) runs in its own goroutine. The first
//     failure cancels the siblings; the batch returns the first error.
//
// Edge case (documented, not rolled back): budget and admission rejections
// happen in prepare, before any enqueue, so they roll the whole batch back
// cleanly. Only acquire/enqueue-time failures can orphan already-enqueued
// siblings — their late responses are dropped by the cancelled pending
// entries. The messaging layer has no dequeue API and none is introduced.
//
// On success the response envelopes are returned in input order.
func (c *CoreImpl) HandleIncomingBatch(ctx context.Context, msgs []*messaging.MessageEnvelope) ([]*messaging.MessageEnvelope, error) {
	if len(msgs) == 0 {
		return nil, &ValidationError{Field: "batch", Message: "batch is empty"}
	}
	if !c.admit() {
		return nil, &CoreError{
			Code:    ErrNotReady,
			Message: "core is not ready",
		}
	}
	defer c.complete()

	// Phase 1: validate everything before any side effect.
	seen := make(map[string]struct{}, len(msgs))
	for i, msg := range msgs {
		if msg == nil {
			return nil, &ValidationError{Field: "batch", Message: fmt.Sprintf("nil envelope at index %d", i)}
		}
		if msg.Type != "request" {
			return nil, &ValidationError{Field: "type", Message: "batch accepts request envelopes only"}
		}
		if err := validateMessage(msg); err != nil {
			return nil, err
		}
		if err := validateMessageType(msg); err != nil {
			return nil, err
		}
		if err := validateHTTPMethod(msg); err != nil {
			return nil, err
		}
		if err := validateAuth(msg); err != nil {
			return nil, err
		}
		if _, dup := seen[msg.MessageID]; dup {
			return nil, &ValidationError{Field: "message_id", Message: "duplicate message_id in batch"}
		}
		seen[msg.MessageID] = struct{}{}
	}

	// Phase 2: resolve every route exactly once (read-only). Routing errors
	// pass through with their original types so the transport maps them to
	// wire codes. The results are kept and handed to the batch pipeline —
	// the per-leg path never re-routes.
	routes, err := c.resolveRoutes(msgs)
	if err != nil {
		return nil, err
	}

	// Phase 3: batch-native pipeline — prepare (budget/admission/pending,
	// O(1) lock acquisitions for the whole batch) then parallel fan-out;
	// the first leg failure cancels the siblings.
	return c.messaging.SendRequestBatch(ctx, msgs, routes)
}

// routeParallelThreshold and routeMaxWorkers bound the batch routing
// fan-out below. Routing is sub-microsecond per envelope, so bounded-worker
// fan-out only pays for large batches; the threshold mirrors the
// parseParallelThreshold rationale in internal/messaging (measured crossover
// on a 32-core box: sequential wins at wire-scale batch sizes).
const (
	routeParallelThreshold = 256
	routeMaxWorkers        = 8
)

// resolveRoutes routes every envelope once and returns the routes parallel
// to msgs. Below the threshold routing stays sequential (pool fan-out would
// cost more than the routing itself); above it, chunks are submitted to the
// fixed worker pool — no goroutine is spawned per batch — each worker
// writing its own slots. The reported error is always the lowest failing
// index, identical to the sequential order regardless of worker scheduling.
func (c *CoreImpl) resolveRoutes(msgs []*messaging.MessageEnvelope) ([]*router.RouteResult, error) {
	n := len(msgs)
	routeOne := func(msg *messaging.MessageEnvelope) (*router.RouteResult, error) {
		return c.router.RouteMessage(&router.RouteRequest{
			Destination: msg.Destination,
			Method:      msg.Method,
			Type:        msg.Type,
		})
	}

	routes := make([]*router.RouteResult, n)
	if n < routeParallelThreshold {
		for i, msg := range msgs {
			r, err := routeOne(msg)
			if err != nil {
				return nil, err
			}
			routes[i] = r
		}
		return routes, nil
	}

	workers := pool.Default.Workers()
	if workers > routeMaxWorkers {
		workers = routeMaxWorkers
	}
	chunk := (n + workers - 1) / workers
	routeErrs := make([]error, n)

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		lo := w * chunk
		if lo >= n {
			break
		}
		hi := lo + chunk
		if hi > n {
			hi = n
		}
		wg.Add(1)
		// go.mod pins Go ≥1.22 semantics: lo/hi are per-iteration variables,
		// safe to capture in the submitted job.
		pool.Default.Submit(func() {
			defer wg.Done()
			for i := lo; i < hi; i++ {
				// Distinct result slots per index — RouteMessage is
				// concurrency-safe (atomic round-robin index, registry
				// reads under RLock, sort on a local slice).
				r, err := routeOne(msgs[i])
				if err != nil {
					routeErrs[i] = err
					continue
				}
				routes[i] = r
			}
		})
	}
	wg.Wait()

	// Scan in index order: the lowest failing index wins, identical to the
	// sequential branch regardless of worker scheduling. Errors pass through
	// with their original types (the transport maps them to wire codes).
	for _, err := range routeErrs {
		if err != nil {
			return nil, err
		}
	}
	return routes, nil
}

// RegisterService registers a service instance.
func (c *CoreImpl) RegisterService(info registry.ServiceInfo) error {
	if !c.admit() {
		return &CoreError{Code: ErrNotReady, Message: "core is not ready"}
	}
	defer c.complete()

	// Test seam: pause after admission to allow Stop() to interleave
	if c.registerPauseCh != nil {
		close(c.registerPauseCh)
		<-c.afterStopCh
	}

	return c.registry.Register(info)
}

// DeregisterService removes a service instance.
// If generation is 0, deregisters the current registration regardless of generation.
// If generation is non-zero, only deregisters if it matches the current registration's generation.
func (c *CoreImpl) DeregisterService(serviceID, instanceID string, generation uint64) error {
	if !c.admit() {
		return &CoreError{Code: ErrNotReady, Message: "core is not ready"}
	}
	defer c.complete()

	// Remove from registry with generation check
	err := c.registry.Deregister(serviceID, instanceID, generation)
	if err != nil {
		return err
	}

	// Clean up messaging queues for this instance (pass the same generation)
	c.messaging.HandleInstanceDeregistered(serviceID, instanceID, generation)

	return nil
}

// GetService returns info about a specific service instance.
func (c *CoreImpl) GetService(serviceID, instanceID string) (*registry.ServiceInfo, bool) {
	if !c.IsReady() {
		return nil, false
	}
	return c.registry.GetService(serviceID, instanceID)
}

// GetServicesByName returns all instances of a named service.
func (c *CoreImpl) GetServicesByName(name string) []*registry.ServiceInfo {
	if !c.IsReady() {
		return nil
	}
	return c.registry.GetServicesByName(name)
}

// ListServices returns all registered service IDs.
func (c *CoreImpl) ListServices() []string {
	if !c.IsReady() {
		return nil
	}
	return c.registry.ListServices()
}

// UpdateHeartbeat updates the last heartbeat time for an instance.
// Validates that the supplied generation matches the current registration;
// stale heartbeats are rejected without updating health state.
func (c *CoreImpl) UpdateHeartbeat(serviceID, instanceID string, generation uint64) error {
	if !c.admit() {
		return &CoreError{Code: ErrNotReady, Message: "core is not ready"}
	}
	defer c.complete()

	// Atomic validation + heartbeat update under Registry lock
	return c.registry.Heartbeat(serviceID, instanceID, generation, time.Now())
}

// RouteMessage resolves the logical destination to a specific service instance.
func (c *CoreImpl) RouteMessage(req *router.RouteRequest) (*router.RouteResult, error) {
	if !c.IsReady() {
		return nil, &CoreError{Code: ErrNotReady, Message: "core is not ready"}
	}
	return c.router.RouteMessage(req)
}

// CanRoute checks if a message can be routed.
func (c *CoreImpl) CanRoute(req *router.RouteRequest) bool {
	if !c.IsReady() {
		return false
	}
	return c.router.CanRoute(req)
}

// EnqueueMessage queues a message for delivery to a specific instance.
// Caller must provide the generation for identity-bound delivery.
func (c *CoreImpl) EnqueueMessage(serviceID, instanceID string, generation uint64, msg *messaging.MessageEnvelope) error {
	if !c.admit() {
		return &CoreError{Code: ErrNotReady, Message: "core is not ready"}
	}
	defer c.complete()

	// Use messaging layer's queue management with generation validation
	return c.messaging.EnqueueDirect(serviceID, instanceID, generation, msg)
}

// PollQueue polls an instance's queue for pending messages.
func (c *CoreImpl) PollQueue(ctx context.Context, serviceID, instanceID string, timeout time.Duration) (*messaging.MessageEnvelope, error) {
	if !c.IsReady() {
		return nil, &CoreError{Code: ErrNotReady, Message: "core is not ready"}
	}
	// Use messaging layer's queue management
	return c.messaging.PollDirect(ctx, serviceID, instanceID, timeout)
}

// PollQueueWithGeneration polls a specific generation's queue for pending messages.
func (c *CoreImpl) PollQueueWithGeneration(ctx context.Context, serviceID, instanceID string, generation uint64, timeout time.Duration) (*messaging.MessageEnvelope, error) {
	if !c.IsReady() {
		return nil, &CoreError{Code: ErrNotReady, Message: "core is not ready"}
	}
	// Test seam: signal that polling has started (about to block on queue wait)
	if c.PollStartCh != nil {
		close(c.PollStartCh)
	}
	// Use messaging layer's queue management with generation isolation
	return c.messaging.PollDirectWithGeneration(ctx, serviceID, instanceID, generation, timeout)
}

// GetGeneration returns the current generation for an instance.
func (c *CoreImpl) GetGeneration(serviceID, instanceID string) uint64 {
	if !c.IsReady() {
		return 0
	}
	return c.messaging.GetGeneration(serviceID, instanceID)
}

// EnsureQueueAndGetGeneration ensures a queue exists for the instance and returns its generation.
func (c *CoreImpl) EnsureQueueAndGetGeneration(serviceID, instanceID string) (uint64, error) {
	if !c.admit() {
		return 0, &CoreError{Code: ErrNotReady, Message: "core is not ready"}
	}
	defer c.complete()

	return c.messaging.EnsureQueueAndGetGeneration(serviceID, instanceID)
}

// DeliverResponse delivers a response back to the waiting request.
// A delivered response commits state to the pending registry, so it is
// admitted like every other state-changing operation — the matching
// deferred complete() keeps inFlight balanced and lets Stop() wait for
// it before tearing down components.
func (c *CoreImpl) DeliverResponse(msg *messaging.MessageEnvelope) bool {
	if !c.admit() {
		return false
	}
	defer c.complete()

	return c.messaging.DeliverResponse(msg)
}

// DeliverResponseWithAuth delivers a response with principal validation.
// Same lifecycle as DeliverResponse: admitted before any state-changing work,
// with the matching deferred complete().
func (c *CoreImpl) DeliverResponseWithAuth(msg *messaging.MessageEnvelope, serviceID, instanceID string) bool {
	if !c.admit() {
		return false
	}
	defer c.complete()

	return c.messaging.DeliverResponseWithAuth(msg, serviceID, instanceID)
}

// TotalQueueDepth returns the sum of queued messages across all active instance
// queues. Concrete (non-interface) accessor, read at scrape time by the
// metrics layer; callers type-assert this method on the interface-typed core.
func (c *CoreImpl) TotalQueueDepth() int {
	if depth, ok := c.messaging.(interface{ TotalQueueDepth() int }); ok {
		return depth.TotalQueueDepth()
	}
	return 0
}

// Subscribe registers an instance subscription to a topic.
func (c *CoreImpl) Subscribe(serviceID, instanceID, topic string) error {
	if !c.admit() {
		return &CoreError{Code: ErrNotReady, Message: "core is not ready"}
	}
	defer c.complete()

	// Test seam: pause after admission to allow Stop() to interleave
	if c.subscribePauseCh != nil {
		close(c.subscribePauseCh)
		<-c.afterStopCh3
	}

	// Validate instance exists in registry
	if _, ok := c.registry.GetService(serviceID, instanceID); !ok {
		return &ValidationError{Field: "instance", Message: fmt.Sprintf("instance %s:%s not registered", serviceID, instanceID)}
	}
	return c.messaging.Subscribe(serviceID, instanceID, topic)
}

// Unsubscribe removes an instance subscription from a topic.
func (c *CoreImpl) Unsubscribe(serviceID, instanceID, topic string) error {
	if !c.admit() {
		return &CoreError{Code: ErrNotReady, Message: "core is not ready"}
	}
	defer c.complete()

	return c.messaging.Unsubscribe(serviceID, instanceID, topic)
}

// PublishEvent publishes an event to all subscribers of the topic.
func (c *CoreImpl) PublishEvent(ctx context.Context, msg *messaging.MessageEnvelope) (*messaging.PublishResult, error) {
	if !c.admit() {
		return nil, &CoreError{Code: ErrNotReady, Message: "core is not ready"}
	}
	defer c.complete()

	// Test seam: pause after admission to allow Stop() to interleave
	if c.publishPauseCh != nil {
		close(c.publishPauseCh)
		<-c.afterStopCh2
	}

	// Validate source service exists in registry (any instance)
	services := c.registry.GetServicesByName(msg.Source)
	if len(services) == 0 {
		return nil, &ValidationError{Field: "source", Message: fmt.Sprintf("source service %s not registered", msg.Source)}
	}
	return c.messaging.PublishEvent(ctx, msg)
}

// GetSubscribers returns all subscriptions for a topic.
func (c *CoreImpl) GetSubscribers(topic string) []messaging.Subscription {
	if !c.IsReady() {
		return nil
	}
	return c.messaging.GetSubscribers(topic)
}

// ListSubscriptions returns all subscriptions across all topics.
func (c *CoreImpl) ListSubscriptions() []messaging.Subscription {
	if !c.IsReady() {
		return nil
	}
	return c.messaging.ListSubscriptions()
}

// ListTopics returns all topics that have subscribers.
func (c *CoreImpl) ListTopics() []string {
	if !c.IsReady() {
		return nil
	}
	return c.messaging.ListTopics()
}

// IssueCredential issues a new API credential for the specified instance.
// The instance does NOT need to be registered yet — this supports the bootstrap
// lifecycle where credentials are issued before first registration (Stage 8.1.4).
func (c *CoreImpl) IssueCredential(serviceID, instanceID string) (*auth.IssuedCredential, error) {
	if !c.admit() {
		return nil, &CoreError{Code: ErrNotReady, Message: "core is not ready"}
	}
	defer c.complete()

	return c.creds.Issue(serviceID, instanceID)
}

// RotateCredential rotates the credential for the specified instance.
// The instance must have an active credential to rotate (validated by CredentialStore).
func (c *CoreImpl) RotateCredential(serviceID, instanceID string) (*auth.IssuedCredential, error) {
	if !c.admit() {
		return nil, &CoreError{Code: ErrNotReady, Message: "core is not ready"}
	}
	defer c.complete()

	return c.creds.Rotate(serviceID, instanceID)
}

// RevokeCredential revokes all credentials for the specified instance.
func (c *CoreImpl) RevokeCredential(serviceID, instanceID string) error {
	if !c.admit() {
		return &CoreError{Code: ErrNotReady, Message: "core is not ready"}
	}
	defer c.complete()

	return c.creds.Revoke(serviceID, instanceID)
}

// VerifyCredential validates a credential for the specified instance.
func (c *CoreImpl) VerifyCredential(serviceID, instanceID, credential string, generation uint64) error {
	if !c.IsReady() {
		return &CoreError{Code: ErrNotReady, Message: "core is not ready"}
	}

	return c.creds.Verify(serviceID, instanceID, credential, generation, c.registry)
}

// GetCredentialInfo returns non-secret credential metadata for an instance.
func (c *CoreImpl) GetCredentialInfo(serviceID, instanceID string) (*auth.CredentialInfo, error) {
	if !c.IsReady() {
		return nil, &CoreError{Code: ErrNotReady, Message: "core is not ready"}
	}

	return c.creds.GetInfo(serviceID, instanceID)
}

// GetCredentialStore returns the underlying credential store for middleware integration.
func (c *CoreImpl) GetCredentialStore() *auth.CredentialStore {
	return c.creds
}

// validateMessage checks required metadata fields.
func validateMessage(msg *messaging.MessageEnvelope) error {
	if msg.MessageID == "" {
		return &ValidationError{Field: "message_id", Message: "message_id is required"}
	}
	if msg.TraceID == "" {
		return &ValidationError{Field: "trace_id", Message: "trace_id is required"}
	}
	if msg.Source == "" {
		return &ValidationError{Field: "source", Message: "source is required"}
	}
	if msg.Destination == "" {
		return &ValidationError{Field: "destination", Message: "destination is required"}
	}
	if msg.Type == "" {
		return &ValidationError{Field: "type", Message: "type is required"}
	}
	if msg.Timestamp == 0 {
		return &ValidationError{Field: "timestamp", Message: "timestamp is required"}
	}
	return nil
}

// validateMessageType checks consistency between type and method/topic.
func validateMessageType(msg *messaging.MessageEnvelope) error {
	switch msg.Type {
	case "request":
		if msg.Method == "" {
			return &ValidationError{Field: "method", Message: "method is required for request messages"}
		}
	case "response":
		if msg.Method == "" {
			return &ValidationError{Field: "method", Message: "method is required for response messages"}
		}
	case "event":
		if msg.Topic == "" {
			return &ValidationError{Field: "topic", Message: "topic is required for event messages"}
		}
	default:
		return &ValidationError{Field: "type", Message: fmt.Sprintf("unknown message type: %s", msg.Type)}
	}
	return nil
}

// validHTTPMethods is the whitelist for the envelope's http_method transit
// field: the standard HTTP verbs. Non-standard methods are rejected — the
// hub validates caller-declared intent rather than forwarding it blindly.
var validHTTPMethods = map[string]bool{
	"GET":     true,
	"POST":    true,
	"PUT":     true,
	"PATCH":   true,
	"DELETE":  true,
	"HEAD":    true,
	"OPTIONS": true,
}

// validateHTTPMethod checks the optional http_method field and normalizes it
// to upper case. The field is a caller-declared HTTP verb transited to the
// destination; it is only meaningful on requests. Empty is always valid
// (standard behavior).
func validateHTTPMethod(msg *messaging.MessageEnvelope) error {
	if msg.Type != "request" {
		if msg.HTTPMethod != "" {
			return &ValidationError{Field: "http_method", Message: "http_method is only allowed on request messages"}
		}
		return nil
	}
	if msg.HTTPMethod == "" {
		return nil
	}
	upper := strings.ToUpper(msg.HTTPMethod)
	if !validHTTPMethods[upper] {
		return &ValidationError{Field: "http_method", Message: fmt.Sprintf("invalid http_method: %s", msg.HTTPMethod)}
	}
	msg.HTTPMethod = upper
	return nil
}

// mhCredentialPrefix marks hub-issued credentials (mh_<service_id>_<64hex>).
// Such credentials authenticate a caller to the hub itself and must never be
// transited to destinations — mirrors the auth package's prefix dispatch.
const mhCredentialPrefix = "mh_"

// validateAuth checks the auth transit field on request envelopes. The field
// carries one of two things: the caller's per-destination key set explicitly
// in the body (transited as-is — the hub never interprets it), or, when
// empty, the transit token stamped from the Authorization header by the
// transport layer. Hub credentials (mh_ prefix) must never be transited,
// even when supplied by the caller; the value itself is never echoed into
// the error message.
func validateAuth(msg *messaging.MessageEnvelope) error {
	if msg.Type != "request" {
		return nil
	}
	if strings.HasPrefix(msg.Auth, mhCredentialPrefix) {
		return &ValidationError{Field: "auth", Message: "hub credentials are not allowed in auth"}
	}
	return nil
}
