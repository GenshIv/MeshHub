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
// The returned exchanges feed the access-log records: one per envelope, each
// carrying its own trace/source/destination, so every logical exchange of the
// batch keeps an individual representation in the analytics model (all
// records of the call share its status and wall duration and are marked with
// the batch size). It returns nil for a pre-admission rejection (parse error,
// empty or oversized batch, source mismatch): no exchange was admitted, and
// the caller logs the bare HTTP-level record instead.
func (s *Server) handleRequestBatch(w http.ResponseWriter, r *http.Request, body []byte) []requestLogExchange {
	envs, err := messaging.ParseEnvelopeArray(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON or message format")
		return nil
	}
	if len(envs) == 0 {
		writeValidationError(w, "batch", "batch is empty")
		return nil
	}

	maxBatch := s.config.MaxBatchRequests
	if maxBatch <= 0 {
		maxBatch = DefaultMaxBatchRequests
	}
	if len(envs) > maxBatch {
		writeError(w, http.StatusBadRequest, "batch_too_large",
			fmt.Sprintf("batch of %d requests exceeds the maximum of %d", len(envs), maxBatch))
		return nil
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
			return nil
		}
	}

	// Every admitted envelope is one logical exchange: build the access-log
	// identities now, so the records are emitted even when the batch later
	// fails (routing/delivery error, serialization error) — the same parity
	// the single path has, where a failed request still logs its envelope's
	// attributes.
	exchanges := make([]requestLogExchange, 0, len(envs))
	for _, env := range envs {
		exchanges = append(exchanges, requestLogExchange{
			traceID:     env.TraceID,
			source:      env.Source,
			destination: env.Destination,
		})
	}

	results, err := s.core.HandleIncomingBatch(r.Context(), envs)
	if err != nil {
		s.mapCoreError(w, err)
		return exchanges
	}

	out, err := messaging.MarshalEnvelopeArray(results)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "serialization_error", "failed to serialize responses")
		return exchanges
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write(out)
	return exchanges
}
