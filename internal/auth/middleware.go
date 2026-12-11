package auth

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"meshhub/internal/logging"
)

// AuthPhase represents the authentication enforcement phase.
type AuthPhase int

const (
	// PhaseObserve evaluates credentials but allows all requests.
	PhaseObserve AuthPhase = 1
	// PhaseProtected requires authentication for write operations.
	PhaseProtected AuthPhase = 2
	// PhaseFull requires authentication for all endpoints except health.
	PhaseFull AuthPhase = 3
)

// Principal represents an authenticated service instance identity.
type Principal struct {
	ServiceID  string
	InstanceID string
}

// principalKey is the context key for storing the authenticated principal.
type principalKey struct{}

// SetPrincipal stores the authenticated principal in the request context.
func SetPrincipal(ctx context.Context, p *Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// GetPrincipal retrieves the authenticated principal from the request context.
func GetPrincipal(ctx context.Context) (*Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(*Principal)
	return p, ok
}

// transitTokenKey is the context key for the transit token.
type transitTokenKey struct{}

// SetTransitToken stores the external bearer token (never an mh_ credential)
// in the request context, for forwarding to the destination service inside
// the message envelope.
func SetTransitToken(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, transitTokenKey{}, token)
}

// GetTransitToken retrieves the transit token from the request context.
// Returns "" when the request carried no external token.
func GetTransitToken(ctx context.Context) string {
	token, _ := ctx.Value(transitTokenKey{}).(string)
	return token
}

// MiddlewareConfig holds configuration for the authentication middleware.
type MiddlewareConfig struct {
	Store  *CredentialStore
	Phase  AuthPhase
	Logger *logging.Logger
	// JWT, when non-nil, enables external token validation for bearer
	// tokens that do not carry the mh_ credential prefix. Nil disables
	// external tokens entirely.
	JWT *TokenValidator
}

// AuthenticationMiddleware creates an HTTP middleware that validates API credentials.
func AuthenticationMiddleware(config MiddlewareConfig) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			path := r.URL.Path

			// Health and metrics endpoints are always anonymous: they expose
			// no credentials, payloads, or identities — only aggregate state.
			// The liveness and readiness probes are health endpoints and get
			// the same treatment.
			if path == "/health" || path == "/health/live" || path == "/health/ready" || path == "/metrics" {
				next.ServeHTTP(w, r)
				return
			}

			// Admin endpoints use separate authentication (X-Admin-Secret)
			if strings.HasPrefix(path, "/v1/auth/") {
				next.ServeHTTP(w, r)
				return
			}

			// Determine if this endpoint requires authentication based on phase
			requiresAuth := config.requiresAuthForPath(path)

			if !requiresAuth {
				// No auth required on this path (observe phase, or protected
				// phase discovery endpoints). Still extract the transit token
				// from the Authorization header so external tokens ride along
				// to the destination — pure transit, zero evaluation.
				if token, ok := extractTransitToken(r); ok {
					ctx := SetTransitToken(r.Context(), token)
					next.ServeHTTP(w, r.WithContext(ctx))
					return
				}
				next.ServeHTTP(w, r)
				return
			}

			// Extract and validate credential
			principal, transitToken, err := config.authenticateRequest(r)
			if err != nil {
				if config.Phase == PhaseObserve {
					// Observe mode: log but allow
					rec := logging.Record(logging.LevelWarn, "auth.observe")
					rec.Method = r.Method
					rec.Path = path
					rec.RemoteAddr = r.RemoteAddr
					rec.Error = config.Logger.SanitizeError(err.Error())
					config.Logger.Warn(rec)
					next.ServeHTTP(w, r)
					return
				}

				// Enforcement mode: reject with 401
				http.Error(w, fmt.Sprintf(`{"error":"unauthorized","message":"%s"}`, err.Error()), http.StatusUnauthorized)
				return
			}

			// Store principal and transit token in context for downstream handlers
			ctx := r.Context()
			if principal != nil {
				ctx = SetPrincipal(ctx, principal)
			}
			if transitToken != "" {
				ctx = SetTransitToken(ctx, transitToken)
			}
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// requiresAuthForPath determines if a path requires authentication based on the current phase.
func (c MiddlewareConfig) requiresAuthForPath(path string) bool {
	switch c.Phase {
	case PhaseObserve:
		// Observe mode: no endpoints require auth (all are observed)
		return false
	case PhaseProtected:
		// Protected operations: require auth for write operations and long poll
		return isProtectedOperation(path)
	case PhaseFull:
		// Full enforcement: all endpoints except health and admin
		return true
	default:
		return true
	}
}

// extractTransitToken parses the Authorization header and returns the bearer
// token when it is an external (non-mh_) token. It performs no validation —
// used for pure transit in the observe phase. Returns ok=false when there is
// no header, the format is wrong, or the token is an mh_ hub credential
// (hub credentials are never transited downstream).
func extractTransitToken(r *http.Request) (string, bool) {
	authHeader := r.Header.Get("Authorization")
	if authHeader == "" {
		return "", false
	}
	token := strings.TrimPrefix(authHeader, "Bearer ")
	if token == authHeader || token == "" {
		return "", false
	}
	if strings.HasPrefix(token, "mh_") {
		return "", false
	}
	return token, true
}

// authenticateRequest extracts and validates the bearer credential from the
// request. Dispatch is by prefix: an mh_-prefixed token is a hub credential
// verified against the store (and never transited); any other token is an
// external (JWT) token verified by the configured TokenValidator, when one
// exists.
//
// On success it returns the principal (nil when the external token carries no
// identity claims and the phase tolerates that — observe only) and the transit
// token to stamp onto the message envelope ("" for mh_ credentials).
func (c MiddlewareConfig) authenticateRequest(r *http.Request) (*Principal, string, error) {
	authHeader := r.Header.Get("Authorization")
	if authHeader == "" {
		return nil, "", fmt.Errorf("missing authorization header")
	}

	// Parse Bearer token
	token := strings.TrimPrefix(authHeader, "Bearer ")
	if token == authHeader {
		return nil, "", fmt.Errorf("invalid authorization header format")
	}

	// Hub credential path: mh_<service_id>_<64hex>. Hub credentials are
	// never transited downstream — the returned transit token is "".
	if strings.HasPrefix(token, "mh_") {
		// Note: The CredentialStore.Verify method requires serviceID,
		// instanceID, and generation. Since we're authenticating from the
		// HTTP header, we only have the credential, so the store looks up
		// which instance it belongs to (linear scan — open finding S-4).
		principal, err := c.Store.LookupByCredential(token)
		if err != nil {
			return nil, "", err
		}
		return principal, "", nil
	}

	// External token path: JWT (HS256) validated against the shared secret.
	if c.JWT == nil {
		return nil, "", fmt.Errorf("invalid credential format")
	}

	claims, err := c.JWT.Validate(token)
	if err != nil {
		return nil, "", err
	}

	// Full principal requires BOTH identity claims. Without them the request
	// cannot be tied to a registered identity — in observe this is tolerated
	// as pure transit, in protected/full it is rejected (otherwise a JWT
	// holder could declare any envelope source, bypassing source_mismatch).
	if claims.ServiceID == "" || claims.InstanceID == "" {
		if c.Phase == PhaseObserve {
			return nil, token, nil
		}
		return nil, "", fmt.Errorf("token missing identity claims")
	}

	principal := &Principal{ServiceID: claims.ServiceID, InstanceID: claims.InstanceID}
	return principal, token, nil
}

// isProtectedOperation returns true if the path corresponds to a protected operation
// that requires authentication in Phase 2.
func isProtectedOperation(path string) bool {
	// Protected operations (Phase 2):
	// - POST /v1/messages/request
	// - POST /v1/messages/response
	// - GET /v1/messages/poll
	// - POST /v1/messages/publish
	// - POST /v1/services/register
	// - POST /v1/services/heartbeat
	// - POST /v1/services/unregister
	// - POST /v1/topics/subscribe
	// - POST /v1/topics/unsubscribe

	switch path {
	case "/v1/messages/request",
		"/v1/messages/response",
		"/v1/messages/poll",
		"/v1/messages/publish",
		"/v1/services/register",
		"/v1/services/heartbeat",
		"/v1/services/unregister",
		"/v1/topics/subscribe",
		"/v1/topics/unsubscribe":
		return true
	default:
		return false
	}
}
