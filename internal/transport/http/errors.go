package http

import (
	"fmt"
	"net/http"
	"strings"

	"meshhub/internal/core"
	"meshhub/internal/logging"
	"meshhub/internal/messaging"
	"meshhub/internal/router"
)

// Error response structure: {"error": "<code>", "message": "<msg>"}
type ErrorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message,omitempty"`
	Field   string `json:"field,omitempty"`
}

// writeError writes a canonical HTTP error response.
func writeError(w http.ResponseWriter, status int, code, message string) {
	resp := ErrorResponse{Error: code, Message: message}
	writeJSONResponse(w, status, resp)
}

// writeValidationError writes a validation error with field information.
func writeValidationError(w http.ResponseWriter, field, message string) {
	resp := ErrorResponse{Error: "validation_error", Field: field, Message: message}
	writeJSONResponse(w, http.StatusBadRequest, resp)
}

// mapCoreError maps Core errors to canonical HTTP error responses.
func (s *Server) mapCoreError(w http.ResponseWriter, err error) {
	switch e := err.(type) {
	case *core.ValidationError:
		writeValidationError(w, e.Field, e.Message)
	case *core.CoreError:
		switch e.Code {
		case core.ErrNotReady:
			s.metrics.ObserveAdmissionRejection()
			writeError(w, http.StatusServiceUnavailable, "not_ready", "service not ready")
		case core.ErrValidation:
			writeError(w, http.StatusBadRequest, "validation_error", e.Message)
		case core.ErrFormat:
			writeError(w, http.StatusBadRequest, "format_error", e.Message)
		case core.ErrInternal:
			writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
		default:
			writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
		}
	case *messaging.DeliveryError:
		switch e.Code {
		case "queue_full":
			writeError(w, http.StatusInsufficientStorage, "queue_full", "instance queue is full")
		case "timeout":
			writeError(w, http.StatusRequestTimeout, "timeout", "request timeout")
		case "cancelled":
			writeError(w, 499, "cancelled", "request cancelled")
		case "instance_deregistered":
			writeError(w, http.StatusNotFound, "not_found", "target instance deregistered")
		case "messaging_shutdown":
			writeError(w, http.StatusServiceUnavailable, "messaging_shutdown", "component shutting down")
		case "unknown_pending":
			writeError(w, http.StatusNotFound, "unknown_pending", "no pending request for response")
		case "budget_exceeded":
			writeError(w, http.StatusServiceUnavailable, "budget_exceeded", "memory budget exceeded")
		case "pending_limit_exceeded":
			writeError(w, http.StatusServiceUnavailable, "pending_limit_exceeded", "pending request limit exceeded")
		case "destination_busy":
			// Transient backpressure: the destination generation already has
			// one request outstanding (mailbox(1), no buffering). 503 signals
			// the caller to retry later or spread across instances.
			writeError(w, http.StatusServiceUnavailable, "destination_busy", "destination already has a request outstanding")
		default:
			writeError(w, http.StatusInternalServerError, e.Code, e.Message)
		}
	case *router.RoutingError:
		// Routing failures carry typed codes (finding E-1): permanent
		// destination problems are 404, transient capacity problems are 503,
		// malformed requests are 400.
		switch e.Code {
		case router.ErrServiceNotFound:
			writeError(w, http.StatusNotFound, "not_found", "destination service not found")
		case router.ErrMethodNotFound:
			writeError(w, http.StatusNotFound, "not_found", "destination service does not implement the requested method")
		case router.ErrNoHealthyInstances:
			writeError(w, http.StatusServiceUnavailable, "no_healthy_instances", "no healthy instances for destination service")
		case router.ErrUnsupportedMessageType:
			writeValidationError(w, "type", "message type is not supported for routing")
		case router.ErrInvalidRouteRequest:
			writeValidationError(w, "", "invalid route request")
		default:
			writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
		}
	default:
		// Handle untyped errors from Registry and SilentJSON validation
		// Use safe public messages instead of exposing internal error strings
		errMsg := err.Error()
		if strings.Contains(errMsg, "not registered") {
			writeError(w, http.StatusNotFound, "not_found", "resource not found")
		} else if strings.Contains(errMsg, "stale heartbeat") || strings.Contains(errMsg, "stale deregistration") {
			writeError(w, http.StatusConflict, "stale_generation", "registration generation is stale")
		} else if strings.Contains(errMsg, "already registered") {
			writeError(w, http.StatusConflict, "already_registered", "instance is already registered")
		} else if strings.Contains(errMsg, "credential already issued") {
			writeError(w, http.StatusConflict, "credential_already_issued", "instance already has an active credential; rotate or revoke first")
		} else if strings.Contains(errMsg, "is required") || strings.Contains(errMsg, "required field") {
			writeValidationError(w, "", errMsg)
		} else {
			rec := logging.Record(logging.LevelError, "http.unmapped_error")
			rec.Message = fmt.Sprintf("unmapped error type: %T", err)
			rec.Error = s.logger.SanitizeError(err.Error())
			s.logger.Error(rec)
			writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
		}
	}
}

// sanitizeErrorMessage removes potentially sensitive internal details from error messages.
func sanitizeErrorMessage(msg string) string {
	// Remove stack traces (lines starting with goroutine or containing .go:line numbers)
	lines := strings.Split(msg, "\n")
	var sanitized []string
	for _, line := range lines {
		if strings.HasPrefix(line, "goroutine ") {
			break // Stop at goroutine info
		}
		// Check for Go file path with line number pattern (.go:NNN)
		if strings.Contains(line, ".go:") && strings.Contains(line, "(") {
			continue // Skip stack frame lines
		}
		sanitized = append(sanitized, line)
	}
	result := strings.Join(sanitized, "\n")

	// Remove leading/trailing whitespace
	return strings.TrimSpace(result)
}

// handleNotFound answers unknown endpoints with the canonical JSON error
// contract instead of the Go mux default plain-text "404 page not found".
func handleNotFound(w http.ResponseWriter, r *http.Request) {
	writeError(w, http.StatusNotFound, "not_found", "unknown endpoint")
}

// writeMethodNotAllowed writes a 405 with the Allow header naming the
// permitted method (RFC 9110 §15.5.6), using the canonical error format.
func writeMethodNotAllowed(w http.ResponseWriter, allowed string) {
	w.Header().Set("Allow", allowed)
	writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", allowed+" required")
}

// writeNotFoundError writes a 404 with the canonical format.
func writeNotFoundError(w http.ResponseWriter, resource, id string) {
	writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("%s %s not found", resource, id))
}
