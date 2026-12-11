package router

// RouteRequest contains the routing information needed to route a message.
type RouteRequest struct {
	Destination string
	Method      string
	Type        string
}

// RouteResult contains the routing decision for a message.
type RouteResult struct {
	ServiceID  string
	InstanceID string
	Address    string
	Generation uint64 // Registration generation of the selected instance
}

// Router determines which service instance should handle a message.
// Data Plane component.
type Router interface {
	// RouteMessage resolves the logical destination to a specific service instance.
	// Returns routing information or an error if the message cannot be routed.
	RouteMessage(req *RouteRequest) (*RouteResult, error)

	// CanRoute checks if a message can be routed without determining the actual target.
	CanRoute(req *RouteRequest) bool
}
