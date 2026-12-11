package sdk

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"time"
)

// PushPath is the URL path a PushHandler must be mounted at on the service's
// own HTTP server. The MeshHub hub pushes every routed request to
// <registered address> + PushPath over a single synchronous HTTP call; the
// HTTP response of that call IS the business response handed back to the
// sender. The hub mirrors this constant internally — the two must stay in
// sync.
const PushPath = "/meshhub/request"

// maxPushBodyBytes bounds the request body the push handler reads. The hub
// only ever pushes envelopes it accepted from senders (bounded by the hub's
// own body limit), so this is a hygiene bound, not a policy knob.
const maxPushBodyBytes = 10 << 20 // 10 MB

// IncomingRequest is the decoded request envelope handed to a RequestHandler.
// The payload is passed through verbatim (never re-encoded by the SDK); it is
// owned by the handler for the duration of the call.
type IncomingRequest struct {
	// MessageID is the sender's envelope ID — echoed back as the response's
	// ParentID so the sender can correlate (informational: correlation itself
	// happens through the synchronous push call, not through this field).
	MessageID string
	// TraceID is echoed back unchanged.
	TraceID string
	// Source is the sending service's ID.
	Source string
	// Destination is this service's ID as addressed by the sender.
	Destination string
	// Method is the application-level operation name.
	Method string
	// HTTPMethod is the sender-declared HTTP verb the handler should treat
	// the request as (empty when the sender declared none).
	HTTPMethod string
	// Auth is the caller-supplied auth transit field (per-destination key or
	// the sender's bearer token as stamped by the hub). May be empty. The
	// SDK never inspects or validates it.
	Auth string
	// Payload is the opaque request body.
	Payload RawMessage
}

// RequestHandler processes one pushed request and returns the response
// payload. The ctx is the request's own context: it is cancelled when the
// sender disconnects or the hub's delivery window expires, so long-running
// handlers must watch it.
//
// Returning an error fails the exchange: the handler answers 500, the hub
// reports a delivery failure to the sender, and the error itself is never
// transmitted (it may contain sensitive material). Business-level failures
// belong in the response payload with a nil error, not here.
type RequestHandler func(ctx context.Context, req *IncomingRequest) (RawMessage, error)

// PushHandler returns an http.Handler that serves MeshHub push requests for
// the given service ID. Mount it on the service's HTTP server at PushPath
// and register the service with the same address the server is reachable at
// (RegisterRequest.Address) — that address is the push target.
//
// The handler runs the application RequestHandler synchronously inside the
// push call and writes the response envelope as that call's HTTP response:
// 200 with the envelope (Type "response", ParentID = request's MessageID,
// TraceID/Method echoed, Source = serviceID, Destination = request's Source)
// on success, or 500 with a generic error body when the handler fails.
//
// serviceID must be non-empty and handler must be non-nil; both are checked
// once at construction.
func PushHandler(serviceID string, handler RequestHandler) http.Handler {
	if serviceID == "" {
		panic("meshhub: PushHandler requires a non-empty service ID")
	}
	if handler == nil {
		panic("meshhub: PushHandler requires a non-nil handler")
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writePushError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required")
			return
		}

		r.Body = http.MaxBytesReader(w, r.Body, maxPushBodyBytes)
		body, err := io.ReadAll(r.Body)
		if err != nil {
			if isMaxBytesError(err) {
				writePushError(w, http.StatusRequestEntityTooLarge, "request_entity_too_large", "request body too large")
			} else {
				writePushError(w, http.StatusBadRequest, "read_error", "failed to read request body")
			}
			return
		}

		env, err := parseEnvelope(body)
		if err != nil {
			writePushError(w, http.StatusBadRequest, "invalid_json", "invalid envelope")
			return
		}
		if env.Type != TypeRequest {
			writePushError(w, http.StatusBadRequest, "validation_error", "pushed message must be of type request")
			return
		}

		in := &IncomingRequest{
			MessageID:   env.MessageID,
			TraceID:     env.TraceID,
			Source:      env.Source,
			Destination: env.Destination,
			Method:      env.Method,
			HTTPMethod:  env.HTTPMethod,
			Auth:        env.Auth,
			Payload:     env.Payload,
		}

		payload, err := handler(r.Context(), in)
		if err != nil {
			// The error text stays here: it may carry sensitive material, and
			// the hub maps any non-2xx to a delivery failure regardless of the
			// body. Business failures travel in the payload, not in errors.
			writePushError(w, http.StatusInternalServerError, "handler_error", "request handler failed")
			return
		}

		resp := &MessageEnvelope{
			MessageID:   newID(),
			ParentID:    env.MessageID,
			TraceID:     env.TraceID,
			Source:      serviceID,
			Destination: env.Source,
			Method:      env.Method,
			Type:        TypeResponse,
			Timestamp:   time.Now().Unix(),
			Payload:     payload,
		}
		respBody := marshalEnvelope(resp)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write(respBody)
	})
}

// writePushError writes the canonical error body shape. The hub ignores the
// body of non-2xx push answers; it exists for the service's own operators.
func writePushError(w http.ResponseWriter, status int, code, message string) {
	resp := &errorResponse{Error: code, Message: message}
	body := marshalJSON(resp, errorResponseRegistry)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	w.Write(body)
}

// isMaxBytesError reports whether err was caused by exceeding the limit set
// on the request body reader (http.MaxBytesReader).
func isMaxBytesError(err error) bool {
	var mbe *http.MaxBytesError
	return errors.As(err, &mbe)
}

// newID generates a fresh random message ID (32 hex characters). Response
// envelopes need unique IDs of their own — they are informational, but
// observability downstream (logs, traces) relies on them distinguishing
// exchanges.
func newID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand failing is a fatal environment fault; a deterministic
		// fallback would risk ID collisions across restarts.
		panic("meshhub: crypto/rand unavailable: " + err.Error())
	}
	return hex.EncodeToString(b[:])
}
