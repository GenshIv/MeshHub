package registry

import "time"

// InstanceState represents the state of a service instance.
type InstanceState string

const (
	StateRegistered InstanceState = "registered"
	StateHealthy    InstanceState = "healthy"
	StateUnhealthy  InstanceState = "unhealthy"
	StateOffline    InstanceState = "offline"
)

// ServiceInfo describes a registered service instance.
type ServiceInfo struct {
	ServiceID     string
	Name          string
	Version       string
	Address       string
	InstanceID    string
	Metadata      map[string]string
	Methods       []string
	RegisteredAt  time.Time
	LastHeartbeat time.Time
	State         InstanceState
	Generation    uint64 // Unique registration identity, allocated by Registry
}

// RouteTarget is a routing-stable snapshot of one registered instance:
// exactly the fields the router needs for a delivery decision. RoutingView
// hands out slices of these that are immutable between registry mutations
// (writers replace a service's slice wholesale), so routing reads cost no
// per-instance copying and no per-message sorting on the hot path.
type RouteTarget struct {
	ServiceID  string
	InstanceID string
	Address    string
	Methods    []string
	Generation uint64
}

// Registry manages service registration and discovery.
// Control Plane component.
type Registry interface {
	// Start begins the background heartbeat checker.
	Start()

	// Stop halts the background heartbeat checker.
	Stop()

	// Register adds a new service instance.
	Register(info ServiceInfo) error

	// Deregister removes a service instance with the given generation.
	// If generation is 0, deregisters the current registration regardless of generation.
	Deregister(serviceID, instanceID string, generation uint64) error

	// GetService returns info about a specific service instance.
	GetService(serviceID, instanceID string) (*ServiceInfo, bool)

	// GetServicesByName returns all instances of a named service.
	GetServicesByName(name string) []*ServiceInfo

	// RoutingView returns the healthy instances of a service sorted by
	// InstanceID, as a read-only snapshot for routing decisions. The bool
	// reports whether the service exists at all, letting callers tell
	// "unknown service" apart from "no healthy instances". The returned
	// slice is shared and must not be mutated; it describes the registry
	// as of the call and stays valid only until the next mutation of that
	// service.
	RoutingView(name string) ([]RouteTarget, bool)

	// ListServices returns all registered service IDs.
	ListServices() []string

	// UpdateHeartbeat updates the last heartbeat time for an instance.
	UpdateHeartbeat(serviceID, instanceID string, at time.Time) error

	// GetGeneration returns the current generation for an instance.
	// Returns 0 if the instance has never been registered or is not currently registered.
	GetGeneration(serviceID, instanceID string) uint64

	// ValidateAndAcquire atomically validates that the given registration identity
	// (serviceID, instanceID, generation) is still current and executes the provided
	// queue acquisition function under the Registry lock. This eliminates the race
	// window between validation and queue acquisition.
	// Returns the result of fn if validation succeeds, or an error if the identity
	// is stale or fn fails.
	ValidateAndAcquire(serviceID, instanceID string, generation uint64, fn func() (interface{}, error)) (interface{}, error)

	// ValidateAndEnqueue atomically validates that the given registration identity
	// is still current and executes the provided enqueue function under the Registry
	// lock. This ensures enqueue commitment is atomic relative to deregistration.
	ValidateAndEnqueue(serviceID, instanceID string, generation uint64, fn func() error) error

	// ValidatePoll atomically validates that the given registration identity is still
	// current and returns the queue reference (as interface{}) for polling under the
	// Registry lock. This binds the poll to a specific registration identity.
	ValidatePoll(serviceID, instanceID string, generation uint64) (interface{}, error)

	// Heartbeat atomically validates the registration identity and updates the
	// heartbeat timestamp under the Registry lock. Stale heartbeats are rejected.
	Heartbeat(serviceID, instanceID string, generation uint64, at time.Time) error

	// ValidateAndDeliverResponse atomically validates that the given registration
	// identity is still current and executes the provided response delivery function
	// under the Registry lock. This eliminates the TOCTOU race between generation
	// validation and PendingRequest completion. Returns true if delivery succeeded,
	// false if the identity was stale or delivery failed.
	ValidateAndDeliverResponse(serviceID, instanceID string, generation uint64, fn func() bool) bool
}
