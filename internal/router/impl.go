package router

import (
	"sync/atomic"

	"meshhub/internal/registry"
)

// RouterImpl is the implementation of the Router interface.
// Uses Round Robin strategy for load balancing across healthy instances.
type RouterImpl struct {
	registry registry.Registry
	rrIndex  atomic.Int64
}

// NewRouter creates a new Router with the given Registry.
func NewRouter(reg registry.Registry) *RouterImpl {
	return &RouterImpl{
		registry: reg,
	}
}

// RouteMessage resolves the logical destination to a specific service instance.
func (r *RouterImpl) RouteMessage(req *RouteRequest) (*RouteResult, error) {
	// Validate required fields
	if req.Destination == "" {
		return nil, NewInvalidRouteRequestError("destination")
	}

	switch req.Type {
	case "request", "response":
		if req.Method == "" {
			return nil, NewInvalidRouteRequestError("method")
		}
		return r.routeByMethod(req.Destination, req.Method)
	case "event":
		// Events use topic-based routing (not implemented in Stage 3)
		return nil, NewUnsupportedMessageTypeError("event")
	default:
		return nil, NewUnsupportedMessageTypeError(req.Type)
	}
}

// routeByMethod routes a message based on destination service and method.
// It reads the registry's copy-on-write routing snapshot: a pre-sorted,
// healthy-only view of the service, so the per-message cost is one slice
// header copy and one modulo — no per-instance copying, no sorting.
func (r *RouterImpl) routeByMethod(serviceID, method string) (*RouteResult, error) {
	view, exists := r.registry.RoutingView(serviceID)
	if !exists {
		return nil, NewServiceNotFoundError(serviceID)
	}
	if len(view) == 0 {
		return nil, NewNoHealthyInstancesError(serviceID)
	}

	// Verify the method is registered for this service: at least one
	// healthy instance must advertise it. (The snapshot is already sorted
	// by InstanceID, so uniform services exit on the first target.)
	methodOK := false
	for i := range view {
		if targetHasMethod(&view[i], method) {
			methodOK = true
			break
		}
	}
	if !methodOK {
		return nil, NewMethodNotFoundError(serviceID, method)
	}

	// Round Robin selection over the pre-sorted healthy snapshot
	idx := r.rrIndex.Add(1) - 1 // Convert to 0-based index
	selected := &view[idx%int64(len(view))]

	return &RouteResult{
		ServiceID:  selected.ServiceID,
		InstanceID: selected.InstanceID,
		Address:    selected.Address,
		Generation: selected.Generation,
	}, nil
}

// CanRoute checks if a message can be routed without determining the actual target.
func (r *RouterImpl) CanRoute(req *RouteRequest) bool {
	if req.Destination == "" {
		return false
	}

	switch req.Type {
	case "request", "response":
		if req.Method == "" {
			return false
		}
		view, exists := r.registry.RoutingView(req.Destination)
		if !exists || len(view) == 0 {
			return false
		}
		// Routable when at least one healthy instance advertises the method
		for i := range view {
			if targetHasMethod(&view[i], req.Method) {
				return true
			}
		}
		return false
	case "event":
		return false // Events not supported in Stage 3
	default:
		return false
	}
}

// targetHasMethod checks if a routing target advertises the given method.
func targetHasMethod(target *registry.RouteTarget, method string) bool {
	for _, m := range target.Methods {
		if m == method {
			return true
		}
	}
	return false
}
