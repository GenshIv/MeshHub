package registry

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// RegistryImpl is the in-memory implementation of the Registry interface.
type RegistryImpl struct {
	mu               sync.RWMutex
	services         map[string]map[string]*ServiceInfo // serviceID -> instanceID -> info
	generations      map[string]uint64                  // serviceID:instanceID -> current generation
	routing          map[string][]RouteTarget           // serviceID -> healthy instances sorted by InstanceID (copy-on-write routing snapshot)
	heartbeatTimeout time.Duration
	stopCh           chan struct{}
	doneCh           chan struct{}
	started          bool

	// Resource budget limits
	maxServices            int // Maximum number of distinct services (0 = unlimited)
	maxInstancesPerService int // Maximum instances per service (0 = unlimited)
	maxTotalInstances      int // Maximum total instances across all services (0 = unlimited)

	// Test hooks for deterministic concurrency testing.
	// When set, ValidateAndDeliverResponse pauses after validation but before
	// executing the delivery callback, allowing tests to force specific race outcomes.
	deliveryPauseCh  chan struct{} // Signal to pause after validation in ValidateAndDeliverResponse
	deliveryResumeCh chan struct{} // Signal to resume delivery after pause

	// unhealthyHook, when set, is invoked for every instance the background
	// heartbeat checker transitions to StateUnhealthy (a silent death — the
	// instance stopped heartbeating, it was not gracefully deregistered). The
	// listener (the messaging layer, wired in core) uses it to release request
	// legs pinned to the now-dead responder so they fail fast instead of
	// blocking forever. It is set once before Start and never mutated after,
	// so the heartbeat goroutine can read it without a lock.
	unhealthyHook func(serviceID, instanceID string, generation uint64)
}

// RegistryOption is a functional option for configuring the Registry.
type RegistryOption func(*RegistryImpl)

// WithMaxServices sets the maximum number of distinct services.
func WithMaxServices(n int) RegistryOption {
	return func(r *RegistryImpl) { r.maxServices = n }
}

// WithMaxInstancesPerService sets the maximum instances per service.
func WithMaxInstancesPerService(n int) RegistryOption {
	return func(r *RegistryImpl) { r.maxInstancesPerService = n }
}

// WithMaxTotalInstances sets the maximum total instances across all services.
func WithMaxTotalInstances(n int) RegistryOption {
	return func(r *RegistryImpl) { r.maxTotalInstances = n }
}

// NewRegistry creates a new in-memory Registry with the given heartbeat timeout.
func NewRegistry(heartbeatTimeout time.Duration, opts ...RegistryOption) *RegistryImpl {
	r := &RegistryImpl{
		services:         make(map[string]map[string]*ServiceInfo),
		generations:      make(map[string]uint64),
		routing:          make(map[string][]RouteTarget),
		heartbeatTimeout: heartbeatTimeout,
		stopCh:           make(chan struct{}),
		doneCh:           make(chan struct{}),
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// SetUnhealthyHook registers the callback invoked for every instance the
// background heartbeat checker marks StateUnhealthy. It must be called before
// Start (the heartbeat goroutine reads the hook without a lock; the `go`
// statement in Start establishes the happens-before edge that makes the hook
// visible). Passing nil clears it. The hook is invoked outside the registry
// lock, once per transition, with the instance's identity and current
// generation.
func (r *RegistryImpl) SetUnhealthyHook(fn func(serviceID, instanceID string, generation uint64)) {
	r.unhealthyHook = fn
}

// Start begins the background heartbeat checker.
func (r *RegistryImpl) Start() {
	r.started = true
	go r.checkHeartbeats()
}

// Stop halts the background heartbeat checker.
func (r *RegistryImpl) Stop() {
	close(r.stopCh)
	if r.started {
		<-r.doneCh
	}
}

// Register adds a new service instance. Each registration receives a unique
// generation that serves as its immutable identity. Re-registration with the
// same serviceID:instanceID creates a new generation.
func (r *RegistryImpl) Register(info ServiceInfo) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if info.ServiceID == "" {
		return fmt.Errorf("service_id is required")
	}
	if info.InstanceID == "" {
		return fmt.Errorf("instance_id is required")
	}

	key := info.ServiceID + ":" + info.InstanceID

	// Check entity count limits before registering new instance
	isNewInstance := true
	if instances, ok := r.services[info.ServiceID]; ok {
		if _, exists := instances[info.InstanceID]; exists {
			// Re-registration of existing instance — no limit check needed
			isNewInstance = false
		} else if r.maxInstancesPerService > 0 && len(instances) >= r.maxInstancesPerService {
			return fmt.Errorf("max instances per service exceeded: %d", r.maxInstancesPerService)
		}
	} else {
		// New service — check max services limit
		if r.maxServices > 0 && len(r.services) >= r.maxServices {
			return fmt.Errorf("max services exceeded: %d", r.maxServices)
		}
	}

	// Check total instances limit for new instances
	if isNewInstance && r.maxTotalInstances > 0 {
		total := r.countTotalInstances()
		if total >= r.maxTotalInstances {
			return fmt.Errorf("max total instances exceeded: %d", r.maxTotalInstances)
		}
	}

	// Allocate a new generation for this registration
	r.generations[key] = r.generations[key] + 1
	generation := r.generations[key]

	// Check for duplicate instance ID within the same service
	if instances, ok := r.services[info.ServiceID]; ok {
		if _, exists := instances[info.InstanceID]; exists {
			// Re-registration: replace with new generation
			info.RegisteredAt = time.Now()
			info.LastHeartbeat = time.Now()
			info.State = StateRegistered
			info.Generation = generation
			r.services[info.ServiceID][info.InstanceID] = &info
			r.rebuildRoutingLocked(info.ServiceID)
			return nil
		}
	} else {
		r.services[info.ServiceID] = make(map[string]*ServiceInfo)
	}

	// First registration for this instance ID
	info.RegisteredAt = time.Now()
	info.LastHeartbeat = time.Now()
	info.State = StateRegistered
	info.Generation = generation
	r.services[info.ServiceID][info.InstanceID] = &info
	r.rebuildRoutingLocked(info.ServiceID)
	return nil
}

// countTotalInstances counts the total number of registered instances.
// Must be called with r.mu held.
func (r *RegistryImpl) countTotalInstances() int {
	total := 0
	for _, instances := range r.services {
		total += len(instances)
	}
	return total
}

// Deregister removes a service instance with the given generation.
// If generation is 0, deregisters the current registration regardless of generation.
// If generation is non-zero and doesn't match the current registration, returns an error
// (the registration being deregistered is stale).
func (r *RegistryImpl) Deregister(serviceID, instanceID string, generation uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	instances, ok := r.services[serviceID]
	if !ok {
		// Already deregistered — idempotent
		return nil
	}

	info, ok := instances[instanceID]
	if !ok {
		return fmt.Errorf("instance %s not found in service %s", instanceID, serviceID)
	}

	// If a specific generation was provided, verify it matches
	if generation != 0 && info.Generation != generation {
		return fmt.Errorf("instance %s has generation %d, not %d (stale deregistration)",
			instanceID, info.Generation, generation)
	}

	info.State = StateOffline
	delete(instances, instanceID)

	// Remove service entry if no instances remain
	if len(instances) == 0 {
		delete(r.services, serviceID)
	}

	r.rebuildRoutingLocked(serviceID)
	return nil
}

// GetService returns info about a specific service instance.
func (r *RegistryImpl) GetService(serviceID, instanceID string) (*ServiceInfo, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	instances, ok := r.services[serviceID]
	if !ok {
		return nil, false
	}

	info, ok := instances[instanceID]
	if !ok {
		return nil, false
	}

	// Return a copy to avoid exposing internal state
	infoCopy := *info
	return &infoCopy, true
}

// GetServicesByName returns all instances of a named service.
func (r *RegistryImpl) GetServicesByName(name string) []*ServiceInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()

	instances, ok := r.services[name]
	if !ok {
		return nil
	}

	result := make([]*ServiceInfo, 0, len(instances))
	for _, info := range instances {
		infoCopy := *info
		result = append(result, &infoCopy)
	}
	return result
}

// rebuildRoutingLocked refreshes the copy-on-write routing snapshot of one
// service: the healthy instances as RouteTargets sorted by InstanceID.
// Must be called with r.mu held for writing, after any mutation that can
// change which instances are routable (add, remove, state change). The
// snapshot is replaced wholesale — readers never observe a half-built view.
func (r *RegistryImpl) rebuildRoutingLocked(serviceID string) {
	instances, ok := r.services[serviceID]
	if !ok {
		delete(r.routing, serviceID)
		return
	}

	targets := make([]RouteTarget, 0, len(instances))
	for _, info := range instances {
		if info.State != StateHealthy {
			continue
		}
		targets = append(targets, RouteTarget{
			ServiceID:  info.ServiceID,
			InstanceID: info.InstanceID,
			Address:    info.Address,
			Methods:    info.Methods,
			Generation: info.Generation,
		})
	}
	sort.Slice(targets, func(i, j int) bool {
		return targets[i].InstanceID < targets[j].InstanceID
	})
	r.routing[serviceID] = targets
}

// RoutingView returns the healthy-instance routing snapshot of a service.
// See the interface comment for the immutability contract.
func (r *RegistryImpl) RoutingView(name string) ([]RouteTarget, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	_, exists := r.services[name]
	return r.routing[name], exists
}

// ListServices returns all registered service IDs.
func (r *RegistryImpl) ListServices() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	result := make([]string, 0, len(r.services))
	for serviceID := range r.services {
		result = append(result, serviceID)
	}
	return result
}

// UpdateHeartbeat updates the last heartbeat time for an instance.
func (r *RegistryImpl) UpdateHeartbeat(serviceID, instanceID string, at time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	instances, ok := r.services[serviceID]
	if !ok {
		return fmt.Errorf("service %s not found", serviceID)
	}

	info, ok := instances[instanceID]
	if !ok {
		return fmt.Errorf("instance %s not found in service %s", instanceID, serviceID)
	}

	wasHealthy := info.State == StateHealthy
	info.LastHeartbeat = at
	info.State = StateHealthy
	if !wasHealthy {
		r.rebuildRoutingLocked(serviceID)
	}
	return nil
}

// GetGeneration returns the current generation for an instance.
// Returns 0 if the instance has never been registered or is not currently registered.
func (r *RegistryImpl) GetGeneration(serviceID, instanceID string) uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()

	instances, ok := r.services[serviceID]
	if !ok {
		return 0
	}

	info, ok := instances[instanceID]
	if !ok {
		return 0
	}

	return info.Generation
}

// ValidateAndAcquire atomically validates the registration identity and executes
// the queue acquisition function under the Registry lock. This eliminates the race
// window between generation validation and queue acquisition.
func (r *RegistryImpl) ValidateAndAcquire(serviceID, instanceID string, generation uint64, fn func() (interface{}, error)) (interface{}, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	instances, ok := r.services[serviceID]
	if !ok {
		return nil, fmt.Errorf("stale_generation: service %s not registered", serviceID)
	}

	info, ok := instances[instanceID]
	if !ok || info.Generation != generation {
		var currentGen uint64
		if ok {
			currentGen = info.Generation
		}
		return nil, fmt.Errorf("stale_generation: instance %s has generation %d, not %d", instanceID, currentGen, generation)
	}

	// Validation succeeded — execute the queue acquisition under Registry lock
	return fn()
}

// ValidateAndEnqueue atomically validates the registration identity and executes
// the enqueue function under the Registry lock. This ensures enqueue commitment is
// atomic relative to deregistration.
func (r *RegistryImpl) ValidateAndEnqueue(serviceID, instanceID string, generation uint64, fn func() error) error {
	r.mu.RLock()
	defer r.mu.RUnlock()

	instances, ok := r.services[serviceID]
	if !ok {
		return fmt.Errorf("stale_generation: service %s not registered", serviceID)
	}

	info, ok := instances[instanceID]
	if !ok || info.Generation != generation {
		var currentGen uint64
		if ok {
			currentGen = info.Generation
		}
		return fmt.Errorf("stale_generation: instance %s has generation %d, not %d", instanceID, currentGen, generation)
	}

	// Validation succeeded — execute the enqueue under Registry lock
	return fn()
}

// ValidatePoll atomically validates the registration identity and returns the queue
// reference for polling under the Registry lock. This binds the poll to a specific
// registration identity.
func (r *RegistryImpl) ValidatePoll(serviceID, instanceID string, generation uint64) (interface{}, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	instances, ok := r.services[serviceID]
	if !ok {
		return nil, fmt.Errorf("stale_generation: service %s not registered", serviceID)
	}

	info, ok := instances[instanceID]
	if !ok || info.Generation != generation {
		var currentGen uint64
		if ok {
			currentGen = info.Generation
		}
		return nil, fmt.Errorf("stale_generation: instance %s has generation %d, not %d", instanceID, currentGen, generation)
	}

	return info, nil
}

// Heartbeat atomically validates the registration identity and updates the
// heartbeat timestamp under the Registry lock. Stale heartbeats are rejected.
func (r *RegistryImpl) Heartbeat(serviceID, instanceID string, generation uint64, at time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	instances, ok := r.services[serviceID]
	if !ok {
		return fmt.Errorf("instance %s:%s not registered", serviceID, instanceID)
	}

	info, ok := instances[instanceID]
	if !ok {
		return fmt.Errorf("instance %s:%s not registered", serviceID, instanceID)
	}

	if info.Generation != generation {
		return fmt.Errorf("stale heartbeat: instance %s has generation %d, not %d",
			instanceID, info.Generation, generation)
	}

	wasHealthy := info.State == StateHealthy
	info.LastHeartbeat = at
	info.State = StateHealthy
	if !wasHealthy {
		r.rebuildRoutingLocked(serviceID)
	}
	return nil
}

// ValidateAndDeliverResponse atomically validates the registration identity and
// executes the response delivery callback under the Registry lock. This eliminates
// the TOCTOU race between generation validation and PendingRequest completion.
func (r *RegistryImpl) ValidateAndDeliverResponse(serviceID, instanceID string, generation uint64, fn func() bool) bool {
	r.mu.RLock()

	instances, ok := r.services[serviceID]
	if !ok {
		r.mu.RUnlock()
		return false
	}

	info, ok := instances[instanceID]
	if !ok || info.Generation != generation {
		r.mu.RUnlock()
		return false
	}

	// Validation succeeded — execute delivery under Registry lock.
	// Test hook: pause here to allow tests to force specific race outcomes.
	if r.deliveryPauseCh != nil {
		r.deliveryPauseCh <- struct{}{} // Signal that validation is complete
		<-r.deliveryResumeCh            // Wait for test to signal resume
	}

	result := fn()
	r.mu.RUnlock()
	return result
}

// SetDeliveryPauseHook configures a test hook that pauses ValidateAndDeliverResponse
// after generation validation but before executing the delivery callback. This allows
// tests to force specific race outcomes by performing other operations during the pause.
// Pass nil for both channels to disable the hook.
func (r *RegistryImpl) SetDeliveryPauseHook(pauseCh, resumeCh chan struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deliveryPauseCh = pauseCh
	r.deliveryResumeCh = resumeCh
}

// checkHeartbeats runs a background loop that checks for stale heartbeats.
func (r *RegistryImpl) checkHeartbeats() {
	defer close(r.doneCh)

	// Check interval is 1/4 of the heartbeat timeout, minimum 1 second
	interval := r.heartbeatTimeout / 4
	if interval < time.Second {
		interval = time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			r.checkStaleHeartbeats()
		case <-r.stopCh:
			return
		}
	}
}

// checkStaleHeartbeats marks instances with overdue heartbeats as unhealthy.
// Instances that transition to unhealthy in this pass are collected and the
// unhealthy hook is fired for each after the registry lock is released: the
// listener (messaging) takes its own locks to cancel in-flight legs, and
// calling it while holding r.mu could invert lock ordering. CancelByInstance
// only touches StatePending legs and is idempotent, so firing after the unlock
// is safe even if a leg completes or is cancelled by another path meanwhile.
func (r *RegistryImpl) checkStaleHeartbeats() {
	type transition struct {
		serviceID  string
		instanceID string
		generation uint64
	}
	var newlyUnhealthy []transition

	r.mu.Lock()
	now := time.Now()
	for serviceID, instances := range r.services {
		changed := false
		for _, info := range instances {
			if info.State != StateUnhealthy && now.Sub(info.LastHeartbeat) > r.heartbeatTimeout {
				info.State = StateUnhealthy
				changed = true
				newlyUnhealthy = append(newlyUnhealthy, transition{serviceID, info.InstanceID, info.Generation})
			}
		}
		if changed {
			r.rebuildRoutingLocked(serviceID)
		}
	}
	r.mu.Unlock()

	if r.unhealthyHook != nil {
		for _, t := range newlyUnhealthy {
			r.unhealthyHook(t.serviceID, t.instanceID, t.generation)
		}
	}
}
