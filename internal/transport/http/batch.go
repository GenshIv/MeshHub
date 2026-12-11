package http

import (
	"fmt"
	"net/http"

	"meshhub/internal/auth"
	"meshhub/internal/messaging"
)

// isJSONArrayBody reports whether the raw request body starts with '['
// (after optional whitespace) — the batch form of /v1/messages/request.
// Anything else is the single-envelope object form.
func isJSONArrayBody(body []byte) bool {
	for _, c := range body {
		switch c {
		case ' ', '\t', '\n', '\r':
			continue
		case '[':
			return true
		default:
			return false
		}
	}
	return false
}

// handleRequestBatch processes the JSON-array form of /v1/messages/request:
// multiple request envelopes in one call. Admission is all-or-nothing — core
// validates and route-checks every envelope before enqueueing any — and the
// 200 body is a JSON array of response envelopes in request order.
//
// The returned strings feed the access-log record (the first envelope's
// trace/source/destination; a batch may span several destinations, so the
// record is best-effort).
func (s *Server) handleRequestBatch(w http.ResponseWriter, r *http.Request, body []byte) (traceID, source, destination string) {
	envs, err := messaging.ParseEnvelopeArray(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON or message format")
		return "", "", ""
	}
	if len(envs) == 0 {
		writeValidationError(w, "batch", "batch is empty")
		return "", "", ""
	}

	maxBatch := s.config.MaxBatchRequests
	if maxBatch <= 0 {
		maxBatch = DefaultMaxBatchRequests
	}
	if len(envs) > maxBatch {
		writeError(w, http.StatusBadRequest, "batch_too_large",
			fmt.Sprintf("batch of %d requests exceeds the maximum of %d", len(envs), maxBatch))
		return "", "", ""
	}

	// Per-envelope stamping and principal check mirror the single-request
	// path: an explicit "auth" in the body wins (per-destination key);
	// otherwise the transit token from the Authorization header is stamped.
	transitToken := auth.GetTransitToken(r.Context())
	principal := s.getPrincipal(r)
	for _, env := range envs {
		if env.Auth == "" {
			env.Auth = transitToken
		}
		if principal != nil && env.Source != principal.ServiceID {
			writeError(w, http.StatusForbidden, "source_mismatch",
				fmt.Sprintf("envelope source %s does not match authenticated service %s", env.Source, principal.ServiceID))
			return "", "", ""
		}
	}

	traceID = envs[0].TraceID
	source = envs[0].Source
	destination = envs[0].Destination

	results, err := s.core.HandleIncomingBatch(r.Context(), envs)
	if err != nil {
		s.mapCoreError(w, err)
		return traceID, source, destination
	}

	out, err := messaging.MarshalEnvelopeArray(results)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "serialization_error", "failed to serialize responses")
		return traceID, source, destination
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write(out)
	return traceID, source, destination
}
