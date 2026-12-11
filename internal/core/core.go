package core

import (
	"context"
	"time"

	"meshhub/internal/auth"
	"meshhub/internal/messaging"
	"meshhub/internal/registry"
	"meshhub/internal/router"
)

// Core coordinates all MeshHub components.
type Core interface {
	// Start initializes and starts all components.
	Start(ctx context.Context) error

	// Stop gracefully shuts down all components.
	Stop(ctx context.Context) error

	// HandleIncoming processes a message received from any source.
	HandleIncoming(ctx context.Context, msg *messaging.MessageEnvelope) (*messaging.MessageEnvelope, error)

	// HandleIncomingBatch processes a batch of request envelopes. Admission
	// is all-or-nothing: every envelope is validated and route-checked
	// before the first one is enqueued, so a single invalid envelope (or a
	// destination without healthy instances) fails the whole batch without
	// side effects. On success the response envelopes are returned in the
	// same order as the input; on any failure the batch is cancelled and
	// the first error is returned.
	HandleIncomingBatch(ctx context.Context, msgs []*messaging.MessageEnvelope) ([]*messaging.MessageEnvelope, error)

	// IsReady returns true if the core is fully initialized and accepting traffic.
	IsReady() bool

	// RegisterService registers a service instance.
	RegisterService(info registry.ServiceInfo) error

	// DeregisterService removes a service instance.
	// If generation is 0, deregisters the current registration regardless of generation.
	// If generation is non-zero, only deregisters if it matches the current registration's generation.
	DeregisterService(serviceID, instanceID string, generation uint64) error

	// GetService returns info about a specific service instance.
	GetService(serviceID, instanceID string) (*registry.ServiceInfo, bool)

	// GetServicesByName returns all instances of a named service.
	GetServicesByName(name string) []*registry.ServiceInfo

	// ListServices returns all registered service IDs.
	ListServices() []string

	// UpdateHeartbeat updates the last heartbeat time for an instance.
	// The generation must match the current registration; stale heartbeats are rejected.
	UpdateHeartbeat(serviceID, instanceID string, generation uint64) error

	// RouteMessage resolves the logical destination to a specific service instance.
	RouteMessage(req *router.RouteRequest) (*router.RouteResult, error)

	// CanRoute checks if a message can be routed without determining the actual target.
	CanRoute(req *router.RouteRequest) bool

	// EnqueueMessage queues a message for delivery to a specific instance.
	// Caller must provide the generation for identity-bound delivery.
	EnqueueMessage(serviceID, instanceID string, generation uint64, msg *messaging.MessageEnvelope) error

	// PollQueue polls an instance's queue for pending messages (blocks up to timeout).
	PollQueue(ctx context.Context, serviceID, instanceID string, timeout time.Duration) (*messaging.MessageEnvelope, error)

	// PollQueueWithGeneration polls a specific generation's queue for pending messages.
	PollQueueWithGeneration(ctx context.Context, serviceID, instanceID string, generation uint64, timeout time.Duration) (*messaging.MessageEnvelope, error)

	// GetGeneration returns the current generation for an instance.
	// Returns 0 if the instance has never been registered or had queue operations.
	GetGeneration(serviceID, instanceID string) uint64

	// EnsureQueueAndGetGeneration ensures a queue exists for the instance and
	// returns its generation. Creates the queue if it doesn't exist.
	EnsureQueueAndGetGeneration(serviceID, instanceID string) (uint64, error)

	// DeliverResponse delivers a response back to the waiting request.
	DeliverResponse(msg *messaging.MessageEnvelope) bool

	// DeliverResponseWithAuth delivers a response with principal validation.
	// Validates that the authenticated principal matches the expected responder
	// stored in the pending request before delivering.
	DeliverResponseWithAuth(msg *messaging.MessageEnvelope, serviceID, instanceID string) bool

	// Subscribe registers an instance subscription to a topic.
	Subscribe(serviceID, instanceID, topic string) error

	// Unsubscribe removes an instance subscription from a topic.
	Unsubscribe(serviceID, instanceID, topic string) error

	// PublishEvent publishes an event to all subscribers of the topic.
	PublishEvent(ctx context.Context, msg *messaging.MessageEnvelope) (*messaging.PublishResult, error)

	// GetSubscribers returns all subscriptions for a topic.
	GetSubscribers(topic string) []messaging.Subscription

	// ListSubscriptions returns all subscriptions across all topics.
	ListSubscriptions() []messaging.Subscription

	// ListTopics returns all topics that have subscribers.
	ListTopics() []string

	// IssueCredential issues a new API credential for the specified instance.
	// Returns the raw credential (only once) and its metadata.
	IssueCredential(serviceID, instanceID string) (*auth.IssuedCredential, error)

	// RotateCredential rotates the credential for the specified instance.
	// Moves the previous active credential to GRACE and issues a new one.
	RotateCredential(serviceID, instanceID string) (*auth.IssuedCredential, error)

	// RevokeCredential revokes all credentials for the specified instance.
	RevokeCredential(serviceID, instanceID string) error

	// VerifyCredential validates a credential for the specified instance.
	VerifyCredential(serviceID, instanceID, credential string, generation uint64) error

	// GetCredentialInfo returns non-secret credential metadata for an instance.
	GetCredentialInfo(serviceID, instanceID string) (*auth.CredentialInfo, error)

	// GetCredentialStore returns the underlying credential store for middleware integration.
	GetCredentialStore() *auth.CredentialStore
}
