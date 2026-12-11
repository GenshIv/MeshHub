package messaging

import (
	"context"
	"time"

	"meshhub/internal/router"
)

// Messaging handles message delivery between services.
// Data Plane component.
type Messaging interface {
	// SendRequest sends a request and returns the destination's response. The
	// exchange is a single synchronous push: the request is routed to a healthy
	// destination instance and handed to it over one blocking HTTP call to its
	// registered address; the instance's business response is the response of
	// that same call. There is no queue, mailbox, pending entry, or separate
	// response leg. Failures (unreachable destination, non-2xx answer, exhausted
	// delivery window, full capacity array) are immediate and typed; none are
	// retried or buffered.
	SendRequest(ctx context.Context, msg *MessageEnvelope) (*MessageEnvelope, error)

	// SendRequestBatch sends a batch of request envelopes whose routes were
	// already resolved by the caller (routes must be parallel to msgs; the
	// batch path never re-routes). Externally synchronous, internally parallel:
	// every leg is a full synchronous push executed in its own pool worker, and
	// the call blocks until all legs finish. Responses are returned in input
	// order; the first leg failure cancels the siblings and the batch returns
	// that error.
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

	// HandleInstanceDeregistered is called when an instance deregisters.
	// Cleans up the pub/sub queue and subscriptions for the specific
	// registration generation. If generation is 0, cleans up all generations
	// (wildcard). The request path holds no per-instance state, so nothing else
	// is torn down.
	HandleInstanceDeregistered(serviceID, instanceID string, generation uint64)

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
