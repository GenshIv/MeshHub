package router

import "fmt"

// Routing error codes
const (
	ErrServiceNotFound        = "service_not_found"
	ErrMethodNotFound         = "method_not_found"
	ErrNoHealthyInstances     = "no_healthy_instances"
	ErrUnsupportedMessageType = "unsupported_message_type"
	ErrInvalidRouteRequest    = "invalid_route_request"
)

// RoutingError represents a typed routing error.
type RoutingError struct {
	Code    string
	Message string
}

func (e *RoutingError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// NewServiceNotFoundError creates an error for unknown service.
func NewServiceNotFoundError(serviceID string) *RoutingError {
	return &RoutingError{
		Code:    ErrServiceNotFound,
		Message: fmt.Sprintf("service %q not found", serviceID),
	}
}

// NewMethodNotFoundError creates an error for unregistered method.
func NewMethodNotFoundError(serviceID, method string) *RoutingError {
	return &RoutingError{
		Code:    ErrMethodNotFound,
		Message: fmt.Sprintf("method %q not registered for service %q", method, serviceID),
	}
}

// NewNoHealthyInstancesError creates an error when no instances are available.
func NewNoHealthyInstancesError(serviceID string) *RoutingError {
	return &RoutingError{
		Code:    ErrNoHealthyInstances,
		Message: fmt.Sprintf("no healthy instances available for service %q", serviceID),
	}
}

// NewUnsupportedMessageTypeError creates an error for unsupported message types.
func NewUnsupportedMessageTypeError(msgType string) *RoutingError {
	return &RoutingError{
		Code:    ErrUnsupportedMessageType,
		Message: fmt.Sprintf("message type %q not supported for routing", msgType),
	}
}

// NewInvalidRouteRequestError creates an error for invalid routing requests.
func NewInvalidRouteRequestError(field string) *RoutingError {
	return &RoutingError{
		Code:    ErrInvalidRouteRequest,
		Message: fmt.Sprintf("invalid route request: %s is required", field),
	}
}
