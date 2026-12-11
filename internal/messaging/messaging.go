package messaging

import (
	"context"
	"time"

	"meshhub/internal/router"
)

// Messaging handles message delivery between services.
// Data Plane component.
type Messaging interface {
	// SendRequest sends a synchronous request and waits for a response.
	SendRequest(ctx context.Context, msg *MessageEnvelope) (*MessageEnvelope, error)

	// SendRequestBatch sends a batch of request envelopes whose routes were
	// already resolved by the caller (routes must be parallel to msgs; the
	// batch path never re-routes). Prepare resolves budget, admission and
	// pending registration for the whole batch with O(1) lock acquisitions,
	// then each leg acquires its queue, enqueues, and waits in its own
	// goroutine. Responses are returned in input order; the first leg
	// failure cancels the siblings and the batch returns that error.
	SendRequestBatch(ctx context.Context, msgs []*MessageEnvelope, routes []*router.RouteResult) ([]*MessageEnvelope, error)

	// PublishEvent publishes an asynchronous event to all subscribers of the topic.
	PublishEvent(ctx context.Context, msg *MessageEnvelope) (*PublishResult, error)

	// Subscribe registers an instance subscription to a topic.
	Subscribe(serviceID, instanceID, topic string) error

	// Unsubscribe removes an instance subscription from a topic.
	Unsubscribe(serviceID, instanceID, topic string) error

	// GetSubscribers returns all subscriptions for a topic.
	GetSubscribers(topic string) []Subscription

	// ListSubscriptions returns all subscriptions across all topics.
	ListSubscriptions() []Subscription

	// ListTopics returns all topics that have subscribers.
	ListTopics() []string

	// DeliverResponse delivers a response back to the waiting request.
	DeliverResponse(msg *MessageEnvelope) bool

	// DeliverResponseWithAuth delivers a response with responder identity validation.
	// Validates that the authenticated principal matches the expected responder
	// stored in the pending request before delivering.
	DeliverResponseWithAuth(msg *MessageEnvelope, serviceID, instanceID string) bool

	// HandleInstanceDeregistered is called when an instance deregisters.
	// Cleans up the queue for the specific registration generation.
	// If generation is 0, cleans up all generations (wildcard).
	HandleInstanceDeregistered(serviceID, instanceID string, generation uint64)

	// HandleInstanceUnhealthy is called when the registry marks an instance
	// unhealthy (heartbeat timeout — a silent death, not a graceful deregister).
	// It releases the in-flight request legs targeting that registration so the
	// callers' waiters unblock and the pool workers / handler goroutines pinned
	// to a responder that may never answer are freed. Unlike
	// HandleInstanceDeregistered it does NOT tear down the mailbox slot or event
	// queue: an unhealthy instance can recover (a later heartbeat restores
	// StateHealthy and re-admits it to routing), so its queues are preserved.
	HandleInstanceUnhealthy(serviceID, instanceID string, generation uint64)

	// EnqueueDirect enqueues a message directly to an instance's queue without routing.
	// Caller must provide the generation for identity-bound delivery.
	EnqueueDirect(serviceID, instanceID string, generation uint64, msg *MessageEnvelope) error

	// PollDirect polls an instance's queue directly for messages with timeout.
	// Captures the current generation at validation time (atomic snapshot).
	PollDirect(ctx context.Context, serviceID, instanceID string, timeout time.Duration) (*MessageEnvelope, error)

	// PollDirectWithGeneration polls a specific generation's queue for messages.
	// Does not create a new queue if one doesn't exist for the given generation.
	PollDirectWithGeneration(ctx context.Context, serviceID, instanceID string, generation uint64, timeout time.Duration) (*MessageEnvelope, error)

	// GetGeneration returns the current generation for an instance.
	// Returns 0 if the instance has never been registered or had queue operations.
	GetGeneration(serviceID, instanceID string) uint64

	// EnsureQueueAndGetGeneration ensures a queue exists for the instance and
	// returns its generation. Creates the queue if it doesn't exist.
	EnsureQueueAndGetGeneration(serviceID, instanceID string) (uint64, error)

	// Shutdown gracefully shuts down the messaging component.
	Shutdown()
}

// PublishResult contains the result of a publish operation.
type PublishResult struct {
	MessageID   string
	Topic       string
	Subscribers int      // Total subscribers for the topic
	Delivered   int      // Successfully enqueued to subscriber queues
	Failed      int      // Failed to enqueue to subscriber queues
	Errors      []string // Error details for failed deliveries
}

// EventHandler processes an incoming event message.
type EventHandler interface {
	HandleEvent(ctx context.Context, msg *MessageEnvelope) error
}
