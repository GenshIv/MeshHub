package http

import (
	"context"
	"crypto/subtle"
	"fmt"
	"io"
	"net"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unsafe"

	sj "github.com/GenshIv/silentjson/v2"
	"meshhub/internal/auth"
	"meshhub/internal/core"
	"meshhub/internal/logging"
	"meshhub/internal/messaging"
	"meshhub/internal/metrics"
	"meshhub/internal/observability"
	"meshhub/internal/registry"
)

// Registries for request parsing
var registerReqRegistry = buildRegistry(registerRequest{})
var heartbeatReqRegistry = buildRegistry(heartbeatRequest{})
var unregisterReqRegistry = buildRegistry(unregisterRequest{})
var subscribeReqRegistry = buildRegistry(subscribeRequest{})
var unsubscribeReqRegistry = buildRegistry(unsubscribeRequest{})
var registerClientReqRegistry = buildRegistry(registerClientRequest{})

// Registries for response serialization
var statusResponseRegistry = buildRegistry(StatusResponse{})
var healthResponseRegistry = buildRegistry(HealthResponse{})
var registrationResponseRegistry = buildRegistry(RegistrationResponse{})
var credentialResponseRegistry = buildRegistry(CredentialResponse{})
var publishResponseRegistry = buildRegistry(PublishResponse{})
var messageResponseRegistry = buildRegistry(MessageResponse{})
var errorResponseRegistry = buildRegistry(ErrorResponse{})
var servicesListRegistry = buildRegistry(ServicesListResponse{})
var instancesListRegistry = buildRegistry(InstancesListResponse{})
var serviceInstancesRegistry = buildRegistry(ServiceInstancesResponse{})
var serviceInfoRegistry = buildRegistry(ServiceInfoResponse{})
var subscriptionRegistry = buildRegistry(SubscriptionResponse{})
var subscriptionsListRegistry = buildRegistry(SubscriptionsListResponse{})
var topicsListRegistry = buildRegistry(TopicsListResponse{})
var topicSubscribersRegistry = buildRegistry(TopicSubscribersResponse{})

func buildRegistry(obj interface{}) *sj.Registry {
	reg := sj.BuildRegistry(reflect.TypeOf(obj))
	if reg.Err() != nil {
		panic("registry build error: " + reg.Err().Error())
	}
	return reg
}

func reqPtr[T any](obj *T) unsafe.Pointer {
	return unsafe.Pointer(obj)
}

// AdminConfig holds administrative authentication configuration.
type AdminConfig struct {
	Secret string // Administrative secret (loaded from environment or file)
}

// Response structs for SilentJSON serialization

// StatusResponse is a simple status-only response.
type StatusResponse struct {
	Status string `json:"status"`
}

// HealthResponse is the health check response.
type HealthResponse struct {
	Status string `json:"status"`
}

// RegistrationResponse is returned after service registration.
type RegistrationResponse struct {
	Status     string `json:"status"`
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
	Generation int64  `json:"generation,omitempty"`
}

// CredentialResponse is returned after credential issuance or revocation.
type CredentialResponse struct {
	Status     string `json:"status"`
	APIKey     string `json:"api_key,omitempty"`
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
	Version    int64  `json:"version,omitempty"`
}

// PublishResponse is returned after event publication.
type PublishResponse struct {
	Status      string   `json:"status"`
	MessageID   string   `json:"message_id"`
	Topic       string   `json:"topic,omitempty"`
	Subscribers int      `json:"subscribers"`
	Delivered   int      `json:"delivered"`
	Failed      int      `json:"failed"`
	Errors      []string `json:"errors,omitempty"`
}

// MessageResponse wraps a message for delivery.
type MessageResponse struct {
	Message *messaging.MessageEnvelope `json:"message"`
}

// ServicesListResponse lists all services.
type ServicesListResponse struct {
	Services []string `json:"services"`
}

// SubscriptionResponse is returned after subscribing or unsubscribing.
type SubscriptionResponse struct {
	Status     string `json:"status"`
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
	Topic      string `json:"topic,omitempty"`
}

// SubscriptionsListResponse lists all subscriptions.
type SubscriptionsListResponse struct {
	Subscriptions []subscriptionWire `json:"subscriptions"`
}

// TopicsListResponse lists all topics.
type TopicsListResponse struct {
	Topics []string `json:"topics"`
}

// TopicSubscribersResponse lists subscribers for a topic.
type TopicSubscribersResponse struct {
	Topic       string             `json:"topic"`
	Subscribers []subscriptionWire `json:"subscribers"`
}

// ServiceInfoResponse returns info about a specific service instance.
type ServiceInfoResponse struct {
	ServiceInfo instanceWire `json:"service_info"`
}

// ServiceInstancesResponse lists instances of a specific service.
type ServiceInstancesResponse struct {
	ServiceID string         `json:"service_id"`
	Instances []instanceWire `json:"instances"`
}

// InstancesListResponse lists instances of a service.
type InstancesListResponse struct {
	Instances []instanceWire `json:"instances"`
}

// instanceWire is the wire projection of registry.ServiceInfo. The domain
// type has no JSON tags and contains kinds SilentJSON cannot serialize
// (map[string]string metadata, time.Time), which made instance-level
// discovery responses serialize as empty objects or panic on nil field
// marshalers. This DTO projects the domain type onto tagged value types;
// metadata is deliberately not projected (maps are unsupported on the wire),
// timestamps become RFC3339 strings, and InstanceState is flattened to string.
type instanceWire struct {
	ServiceID     string   `json:"service_id"`
	InstanceID    string   `json:"instance_id"`
	Name          string   `json:"name"`
	Version       string   `json:"version"`
	Address       string   `json:"address"`
	State         string   `json:"state"`
	Generation    int64    `json:"generation"`
	Methods       []string `json:"methods"`
	RegisteredAt  string   `json:"registered_at"`
	LastHeartbeat string   `json:"last_heartbeat"`
}

func toInstanceWire(info *registry.ServiceInfo) instanceWire {
	if info == nil {
		return instanceWire{}
	}
	return instanceWire{
		ServiceID:     info.ServiceID,
		InstanceID:    info.InstanceID,
		Name:          info.Name,
		Version:       info.Version,
		Address:       info.Address,
		State:         string(info.State),
		Generation:    int64(info.Generation),
		Methods:       info.Methods,
		RegisteredAt:  info.RegisteredAt.UTC().Format(time.RFC3339),
		LastHeartbeat: info.LastHeartbeat.UTC().Format(time.RFC3339),
	}
}

func toInstanceWireSlice(infos []*registry.ServiceInfo) []instanceWire {
	out := make([]instanceWire, 0, len(infos))
	for _, info := range infos {
		out = append(out, toInstanceWire(info))
	}
	return out
}

// subscriptionWire is the wire projection of messaging.Subscription, for the
// same reasons as instanceWire (untagged domain type with time.Time).
type subscriptionWire struct {
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
	Topic      string `json:"topic"`
	CreatedAt  string `json:"created_at"`
	Generation int64  `json:"generation"`
}

func toSubscriptionWireSlice(subs []messaging.Subscription) []subscriptionWire {
	out := make([]subscriptionWire, 0, len(subs))
	for _, sub := range subs {
		out = append(out, subscriptionWire{
			ServiceID:  sub.ServiceID,
			InstanceID: sub.InstanceID,
			Topic:      sub.Topic,
			CreatedAt:  sub.CreatedAt.UTC().Format(time.RFC3339),
			Generation: int64(sub.Generation),
		})
	}
	return out
}

// ServerConfig holds HTTP server configuration.
type ServerConfig struct {
	Address          string        // Listen address (e.g., ":8080")
	ReadTimeout      time.Duration // Read timeout for requests
	WriteTimeout     time.Duration // Write timeout for responses
	IdleTimeout      time.Duration // Idle timeout for keep-alive connections
	ShutdownTimeout  time.Duration // Timeout for graceful shutdown
	MaxBodySizeBytes int64         // Maximum request body size in bytes
	// MaxBatchRequests bounds the number of envelopes accepted in one
	// batch request (JSON array body on /v1/messages/request). Values
	// <= 0 fall back to DefaultMaxBatchRequests.
	MaxBatchRequests int                  // Maximum envelopes per batch request
	Admin            *AdminConfig         // Administrative authentication config (nil = no admin endpoints)
	AuthPhase        auth.AuthPhase       // Authentication enforcement phase (default: PhaseObserve)
	JWT              *auth.TokenValidator // External token (JWT HS256) validator (nil = external tokens disabled)

	// Processor is the observability processor backing the read-only Transport
	// Activity view (Stage 9.7). Nil disables the view: no observability
	// endpoints are registered. The transport never mutates the processor — it
	// only serves its existing read surface.
	Processor *observability.Processor
}

// DefaultMaxBatchRequests is the fallback batch-size bound when the
// configuration leaves MaxBatchRequests unset.
const DefaultMaxBatchRequests = 100

// DefaultServerConfig returns safe default configuration.
func DefaultServerConfig() ServerConfig {
	return ServerConfig{
		Address:          ":8080",
		ReadTimeout:      30 * time.Second,
		WriteTimeout:     30 * time.Second,
		IdleTimeout:      120 * time.Second,
		ShutdownTimeout:  15 * time.Second,
		MaxBodySizeBytes: 10 * 1024 * 1024, // 10 MB
		MaxBatchRequests: DefaultMaxBatchRequests,
		AuthPhase:        auth.PhaseObserve, // Default to observe mode for safe rollout
	}
}

// Server is the HTTP transport layer.
type Server struct {
	config ServerConfig
	core   core.Core
	server *http.Server
	logger *logging.Logger

	// Rate limiters for admin endpoints
	issuanceRateLimiter *RateLimiter // 10 requests/minute per IP for credential issuance
	adminRateLimiter    *RateLimiter // 30 requests/minute per IP for admin operations

	// Authentication middleware
	authMiddleware func(http.Handler) http.Handler

	// Operational metrics (Prometheus-style observers + /metrics endpoint)
	metrics *metrics.Metrics
}

// NewServer creates a new HTTP server with the given Core, configuration, and
// a shared structured logger. The logger is created once during application
// initialization and injected here — this package does not create loggers.
func NewServer(coreInstance core.Core, config ServerConfig, logger *logging.Logger) *Server {
	if logger == nil {
		panic("NewServer requires a shared *logging.Logger injected by the caller")
	}
	s := &Server{
		config: config,
		core:   coreInstance,
		logger: logger,

		// Rate limiters per Stage 8.1.6 security baseline
		issuanceRateLimiter: NewRateLimiter(1*time.Minute, 10), // 10/min for credential issuance
		adminRateLimiter:    NewRateLimiter(1*time.Minute, 30), // 30/min for admin operations
	}

	// Initialize authentication middleware if Core has a credential store
	if authCore, ok := coreInstance.(interface{ GetCredentialStore() *auth.CredentialStore }); ok {
		store := authCore.GetCredentialStore()
		s.authMiddleware = auth.AuthenticationMiddleware(auth.MiddlewareConfig{
			Store:  store,
			Phase:  config.AuthPhase,
			Logger: s.logger,
			JWT:    config.JWT,
		})
	}

	// Initialize operational metrics. The queue-depth provider is scrape-time;
	// cores without the concrete accessor report 0 (tests with minimal mock
	// cores). Production cores (core.CoreImpl) always implement it.
	s.metrics = metrics.New(func() float64 {
		if depth, ok := coreInstance.(interface{ TotalQueueDepth() int }); ok {
			return float64(depth.TotalQueueDepth())
		}
		return 0
	})

	return s
}

// Start begins listening on the configured address.
func (s *Server) Start() error {
	mux := http.NewServeMux()

	// Register endpoints
	mux.HandleFunc("/v1/messages/request", s.handleMessageRequest)
	mux.HandleFunc("/v1/messages/response", s.handleMessageResponse)
	mux.HandleFunc("/v1/messages/poll", s.handlePollQueue)
	mux.HandleFunc("/v1/messages/publish", s.handlePublishEvent)
	mux.HandleFunc("/v1/services/register", s.handleRegister)
	mux.HandleFunc("/v1/services/heartbeat", s.handleHeartbeat)
	mux.HandleFunc("/v1/services/unregister", s.handleUnregister)
	mux.HandleFunc("/v1/services/", s.handleServiceGet)
	mux.HandleFunc("/v1/services", s.handleServiceGet)
	mux.HandleFunc("/v1/topics/subscribe", s.handleSubscribe)
	mux.HandleFunc("/v1/topics/unsubscribe", s.handleUnsubscribe)
	mux.HandleFunc("/v1/topics/subscriptions", s.handleListSubscriptions)
	mux.HandleFunc("/v1/topics/", s.handleTopicGet)
	mux.HandleFunc("/v1/topics", s.handleTopicGet)
	mux.HandleFunc("/health", s.handleHealth)
	mux.HandleFunc("/health/live", s.handleLive)
	mux.HandleFunc("/health/ready", s.handleReady)

	// Catch-all: ServeMux matches by pattern specificity, so "/" only receives
	// paths no other pattern matches. Unknown endpoints answer with the
	// canonical JSON error contract instead of the Go mux default plain-text
	// "404 page not found".
	mux.HandleFunc("/", handleNotFound)

	// Admin endpoints (require admin secret)
	if s.config.Admin != nil {
		mux.HandleFunc("/v1/auth/register-client", s.handleRegisterClient)
		mux.HandleFunc("/v1/auth/credentials/", s.handleRevokeCredential)
	}

	// Operational metrics endpoint. Exempt from auth like /health: it exposes
	// only aggregate, bounded operational state (request rates, latency, queue
	// depth, long-poll activity) — never credentials, payloads, or identifiers.
	mux.Handle("/metrics", s.metrics.Handler())

	// Transport Activity view (Stage 9.7): read-only observability endpoints
	// over the wired processor. No-op when no processor is configured. The
	// data endpoints additionally require the admin secret (see observability.go).
	s.registerObservabilityRoutes(mux)

	// Apply authentication middleware if configured
	var handler http.Handler = mux
	if s.authMiddleware != nil {
		rec := logging.Record(logging.LevelInfo, "http.middleware")
		rec.Message = fmt.Sprintf("applying authentication middleware (phase: %d)", s.config.AuthPhase)
		s.logger.Info(rec)
		handler = s.authMiddleware(mux)
	}

	// Apply metrics middleware outermost so every request — including pre-auth
	// rejections and direct-write success paths — is observed. The middleware
	// skips /metrics itself so collection is never recursively instrumented.
	handler = s.metricsMiddleware(handler)

	s.server = &http.Server{
		Addr:         s.config.Address,
		Handler:      handler,
		ReadTimeout:  s.config.ReadTimeout,
		WriteTimeout: s.config.WriteTimeout,
		IdleTimeout:  s.config.IdleTimeout,
	}

	startRec := logging.Record(logging.LevelInfo, "http.lifecycle")
	startRec.Message = fmt.Sprintf("starting HTTP server on %s", s.config.Address)
	s.logger.Info(startRec)
	return s.server.ListenAndServe()
}

// Stop gracefully shuts down the HTTP server.
func (s *Server) Stop(ctx context.Context) error {
	if s.server == nil {
		return nil
	}

	stopRec := logging.Record(logging.LevelInfo, "http.lifecycle")
	stopRec.Message = "stopping HTTP server"
	s.logger.Info(stopRec)
	return s.server.Shutdown(ctx)
}

// getPrincipal extracts the authenticated principal from the request context.
// Returns nil if not authenticated (observe mode or missing/invalid credential).
func (s *Server) getPrincipal(r *http.Request) *auth.Principal {
	p, _ := auth.GetPrincipal(r.Context())
	return p
}

// validateIdentity checks that the authenticated principal matches the requested identity.
// Returns an error message if there's a mismatch, or empty string if valid.
// If principal is nil (observe mode), allows the request without validation.
func (s *Server) validateIdentity(principal *auth.Principal, serviceID, instanceID string) string {
	if principal == nil {
		// Observe mode: no principal set, allow request
		return ""
	}
	if principal.ServiceID != serviceID || principal.InstanceID != instanceID {
		return fmt.Sprintf("identity mismatch: authenticated as %s:%s, requested %s:%s",
			principal.ServiceID, principal.InstanceID, serviceID, instanceID)
	}
	return ""
}

// handleMessageRequest handles POST /v1/messages/request.
func (s *Server) handleMessageRequest(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	traceID := ""
	var source, destination string

	defer func() {
		duration := time.Since(start)
		rec := logging.Record(logging.LevelInfo, "http.request")
		rec.Method = r.Method
		rec.Path = r.URL.Path
		rec.TraceID = traceID
		rec.Source = source
		rec.Destination = destination
		rec.Status = parseHTTPStatusHeader(w)
		rec.DurationMs = duration.Milliseconds()
		s.logger.Info(rec)
	}()

	// Validate HTTP method
	if r.Method != http.MethodPost {
		writeMethodNotAllowed(w, http.MethodPost)
		return
	}

	// Validate Content-Type
	contentType := r.Header.Get("Content-Type")
	if !isJSONContentType(contentType) {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", fmt.Sprintf("unsupported content-type: %s", contentType))
		return
	}

	// Limit body size
	r.Body = http.MaxBytesReader(w, r.Body, s.config.MaxBodySizeBytes)

	// Read body
	body, err := io.ReadAll(r.Body)
	if err != nil {
		if isMaxBytesError(err) {
			writeError(w, http.StatusRequestEntityTooLarge, "request_entity_too_large", "request body too large")
		} else {
			writeError(w, http.StatusBadRequest, "read_error", "failed to read request body")
		}
		return
	}

	// Batch form: a JSON array body carries multiple request envelopes in
	// one call (all-or-nothing admission; responses returned in request
	// order). The single-envelope object form continues below unchanged.
	if isJSONArrayBody(body) {
		traceID, source, destination = s.handleRequestBatch(w, r, body)
		return
	}

	// Parse envelope using SilentJSON
	env, err := messaging.ParseEnvelope(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON or message format")
		return
	}

	traceID = env.TraceID
	source = env.Source
	destination = env.Destination

	// Single auth field, two schemes: an explicit "auth" in the request body
	// is the caller's per-destination key and is transited as-is (mh_ values
	// are rejected by core validation); when empty, the hub stamps the
	// transit token from the authenticated context (pass-through: one token
	// for everything).
	if env.Auth == "" {
		env.Auth = auth.GetTransitToken(r.Context())
	}

	// Validate envelope source matches authenticated principal (if present)
	principal := s.getPrincipal(r)
	if principal != nil && env.Source != principal.ServiceID {
		writeError(w, http.StatusForbidden, "source_mismatch", fmt.Sprintf("envelope source %s does not match authenticated service %s", env.Source, principal.ServiceID))
		return
	}

	// Pass to Core for processing
	resultEnv, err := s.core.HandleIncoming(r.Context(), env)
	if err != nil {
		s.mapCoreError(w, err)
		return
	}

	// Stage 1: Core returns error for not-yet-implemented delivery
	// If we get here with a result envelope, serialize it back
	if resultEnv != nil {
		resultBytes, err := resultEnv.MarshalEnvelope()
		if err != nil {
			writeError(w, http.StatusInternalServerError, "serialization_error", "failed to serialize response")
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write(resultBytes)
		return
	}

	// Fallback: should not reach here in Stage 1
	writeError(w, http.StatusInternalServerError, "internal_error", "unexpected internal state")
}

// handleHealth is a simple health check endpoint. It preserves the historical
// behavior: it reports the readiness state of the Core (200 when ready, 503
// otherwise). It is kept for backward compatibility and is documented as
// equivalent to /health/ready. See handleLive and handleReady for the
// dedicated probes.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if s.core.IsReady() {
		writeJSONResponse(w, http.StatusOK, &HealthResponse{Status: "ready"})
	} else {
		writeError(w, http.StatusServiceUnavailable, "not_ready", "service not ready")
	}
}

// handleLive is the liveness probe. It reports whether the process is alive
// and this HTTP server can respond to requests. It never consults the Core,
// never checks application readiness or external dependencies, and never
// mutates lifecycle state — it succeeds as long as the handler runs, so it
// stays successful during graceful shutdown while the HTTP server is still
// able to respond.
func (s *Server) handleLive(w http.ResponseWriter, r *http.Request) {
	writeJSONResponse(w, http.StatusOK, &HealthResponse{Status: "alive"})
}

// handleReady is the readiness probe. It reports whether MeshHub is ready to
// accept new application traffic. It reflects the actual Core lifecycle
// state and must not mutate it or trigger recovery actions: 200 when the
// Core reports ready, 503 otherwise (before startup completes and after
// shutdown admission has closed).
func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	if s.core.IsReady() {
		writeJSONResponse(w, http.StatusOK, &HealthResponse{Status: "ready"})
	} else {
		writeError(w, http.StatusServiceUnavailable, "not_ready", "service not ready")
	}
}

// handlePollQueue handles GET /v1/messages/poll?service_id=X&instance_id=Y&timeout=30.
func (s *Server) handlePollQueue(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	var deliveredSource, deliveredDestination, deliveredTraceID string

	defer func() {
		duration := time.Since(start)
		rec := logging.Record(logging.LevelInfo, "http.poll")
		rec.Method = r.Method
		rec.Path = r.URL.Path
		rec.ServiceID = r.URL.Query().Get("service_id")
		rec.InstanceID = r.URL.Query().Get("instance_id")
		// Communication endpoints from the delivered message, when one was
		// delivered. The poll HTTP operation itself is not an inter-service
		// communication; the delivered envelope is.
		rec.Source = deliveredSource
		rec.Destination = deliveredDestination
		rec.TraceID = deliveredTraceID
		rec.DurationMs = duration.Milliseconds()
		s.logger.Info(rec)
	}()

	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}

	// Extract authenticated principal — queue identity comes from principal if present
	principal := s.getPrincipal(r)
	var serviceID, instanceID string
	if principal != nil {
		serviceID = principal.ServiceID
		instanceID = principal.InstanceID
	} else {
		// Observe mode: fall back to query parameters
		serviceID = r.URL.Query().Get("service_id")
		instanceID = r.URL.Query().Get("instance_id")
		if serviceID == "" || instanceID == "" {
			writeError(w, http.StatusBadRequest, "missing_required_field", "service_id and instance_id query parameters are required")
			return
		}
	}

	// Validate instance exists in registry
	info, ok := s.core.GetService(serviceID, instanceID)
	if !ok {
		writeNotFoundError(w, "instance", fmt.Sprintf("%s in service %s", instanceID, serviceID))
		return
	}

	// Check if instance is healthy (can receive new messages)
	if info.State != registry.StateHealthy {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("instance %s is not healthy (state: %s)", instanceID, info.State))
		return
	}

	// Ensure queue exists and capture the generation for this exact registration
	// at validation time. This binds the poll to the specific registration lifecycle,
	// preventing it from reading messages from a newer registration if the instance
	// is deregistered and re-registered while the poll is in flight.
	generation, err := s.core.EnsureQueueAndGetGeneration(serviceID, instanceID)
	if err != nil {
		s.mapCoreError(w, err)
		return
	}

	// Parse timeout (default 30s)
	timeoutStr := r.URL.Query().Get("timeout")
	timeout := 30 * time.Second
	if timeoutStr != "" {
		var err error
		timeout, err = time.ParseDuration(timeoutStr)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_timeout", fmt.Sprintf("invalid timeout format: %s", timeoutStr))
			return
		}
	}

	// Audit finding T-2: the poll window must leave headroom under the
	// server's WriteTimeout. If the window is >= WriteTimeout, the connection's
	// write deadline expires before the handler can write its 408 (or 200):
	// the client sees a transport error instead of the 408, and net/http
	// idempotently retries the GET, doubling server load (benchmark-report
	// §5.9). Clamp the effective window to WriteTimeout - WriteTimeout/6
	// (~17% headroom; 25s at the default 30s WriteTimeout). WriteTimeout <= 0
	// means "no write deadline" and is left unclamped.
	if wt := s.config.WriteTimeout; wt > 0 {
		if maxWindow := wt - wt/6; timeout > maxWindow {
			timeout = maxWindow
		}
	}

	// Create context with timeout
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()

	// Poll the queue bound to the captured generation
	msg, err := s.core.PollQueueWithGeneration(ctx, serviceID, instanceID, generation, timeout)
	if err != nil {
		s.mapCoreError(w, err)
		return
	}

	deliveredSource = msg.Source
	deliveredDestination = msg.Destination
	deliveredTraceID = msg.TraceID

	// Serialize and return the message
	msgBytes, err := msg.MarshalEnvelope()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "serialization_error", "failed to serialize message")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write(msgBytes)
}

// handleMessageResponse handles POST /v1/messages/response.
func (s *Server) handleMessageResponse(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	traceID := ""
	var source, destination string

	defer func() {
		duration := time.Since(start)
		rec := logging.Record(logging.LevelInfo, "http.response")
		rec.Method = r.Method
		rec.Path = r.URL.Path
		rec.TraceID = traceID
		rec.Source = source
		rec.Destination = destination
		rec.DurationMs = duration.Milliseconds()
		s.logger.Info(rec)
	}()

	if r.Method != http.MethodPost {
		writeMethodNotAllowed(w, http.MethodPost)
		return
	}

	// Validate Content-Type
	contentType := r.Header.Get("Content-Type")
	if !isJSONContentType(contentType) {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", fmt.Sprintf("unsupported content-type: %s", contentType))
		return
	}

	// Read body
	r.Body = http.MaxBytesReader(w, r.Body, s.config.MaxBodySizeBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "read_error", "failed to read body")
		return
	}

	// Parse envelope
	env, err := messaging.ParseEnvelope(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON or message format")
		return
	}

	// The response path carries no auth: clear any client-supplied value so
	// a responder can never inject a token into the requester's view.
	env.Auth = ""

	traceID = env.TraceID
	source = env.Source
	destination = env.Destination

	// Validate authenticated principal matches expected responder (if present)
	principal := s.getPrincipal(r)
	var delivered bool
	if principal != nil {
		delivered = s.core.DeliverResponseWithAuth(env, principal.ServiceID, principal.InstanceID)
	} else {
		// Observe mode: use unauthenticated delivery
		delivered = s.core.DeliverResponse(env)
	}

	if !delivered {
		writeError(w, http.StatusNotFound, "unknown_pending", "no pending request found for this response")
		return
	}

	writeJSONResponse(w, http.StatusOK, &StatusResponse{Status: "delivered"})
}

// handleRegister handles POST /v1/services/register.
func (s *Server) handleRegister(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeMethodNotAllowed(w, http.MethodPost)
		return
	}

	// Bound the request body: these endpoints are unauthenticated in the
	// default observe phase, so an unlimited read is a DoS vector (M-3/H-1).
	r.Body = http.MaxBytesReader(w, r.Body, s.config.MaxBodySizeBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		if isMaxBytesError(err) {
			writeError(w, http.StatusRequestEntityTooLarge, "request_entity_too_large", "request body too large")
		} else {
			writeError(w, http.StatusBadRequest, "read_error", "failed to read request body")
		}
		return
	}

	req := registerRequest{}
	err = sj.ParseObject(body, registerReqRegistry, reqPtr(&req))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON")
		return
	}

	// Validate authenticated principal matches requested identity
	principal := s.getPrincipal(r)
	if mismatch := s.validateIdentity(principal, req.ServiceID, req.InstanceID); mismatch != "" {
		writeError(w, http.StatusForbidden, "identity_mismatch", mismatch)
		return
	}

	info := registry.ServiceInfo{
		ServiceID:  req.ServiceID,
		Name:       req.Name,
		Version:    req.Version,
		Address:    req.Address,
		InstanceID: req.InstanceID,
		Methods:    req.Methods,
	}

	err = s.core.RegisterService(info)
	if err != nil {
		s.mapCoreError(w, err)
		return
	}

	// Query registry to get the assigned generation for this registration
	serviceInfo, ok := s.core.GetService(req.ServiceID, req.InstanceID)
	if !ok {
		writeError(w, http.StatusInternalServerError, "internal_error", "registration succeeded but service info not found")
		return
	}

	writeJSONResponse(w, http.StatusOK, &RegistrationResponse{
		Status:     "registered",
		ServiceID:  req.ServiceID,
		InstanceID: req.InstanceID,
		Generation: int64(serviceInfo.Generation),
	})
}

// handleHeartbeat handles POST /v1/services/heartbeat.
func (s *Server) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeMethodNotAllowed(w, http.MethodPost)
		return
	}

	// Bound the request body: these endpoints are unauthenticated in the
	// default observe phase, so an unlimited read is a DoS vector (M-3/H-1).
	r.Body = http.MaxBytesReader(w, r.Body, s.config.MaxBodySizeBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		if isMaxBytesError(err) {
			writeError(w, http.StatusRequestEntityTooLarge, "request_entity_too_large", "request body too large")
		} else {
			writeError(w, http.StatusBadRequest, "read_error", "failed to read request body")
		}
		return
	}

	req := heartbeatRequest{}
	err = sj.ParseObject(body, heartbeatReqRegistry, reqPtr(&req))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON")
		return
	}

	// Validate authenticated principal matches requested identity
	principal := s.getPrincipal(r)
	if mismatch := s.validateIdentity(principal, req.ServiceID, req.InstanceID); mismatch != "" {
		writeError(w, http.StatusForbidden, "identity_mismatch", mismatch)
		return
	}

	// Validate generation is present (non-zero)
	if req.Generation == 0 {
		writeValidationError(w, "generation", "heartbeat must include the registration generation")
		return
	}

	err = s.core.UpdateHeartbeat(req.ServiceID, req.InstanceID, uint64(req.Generation))
	if err != nil {
		s.mapCoreError(w, err)
		return
	}

	writeJSONResponse(w, http.StatusOK, &StatusResponse{Status: "ok"})
}

// handleUnregister handles POST /v1/services/unregister.
func (s *Server) handleUnregister(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeMethodNotAllowed(w, http.MethodPost)
		return
	}

	// Bound the request body: these endpoints are unauthenticated in the
	// default observe phase, so an unlimited read is a DoS vector (M-3/H-1).
	r.Body = http.MaxBytesReader(w, r.Body, s.config.MaxBodySizeBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		if isMaxBytesError(err) {
			writeError(w, http.StatusRequestEntityTooLarge, "request_entity_too_large", "request body too large")
		} else {
			writeError(w, http.StatusBadRequest, "read_error", "failed to read request body")
		}
		return
	}

	req := unregisterRequest{}
	err = sj.ParseObject(body, unregisterReqRegistry, reqPtr(&req))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON")
		return
	}

	// Validate authenticated principal matches requested identity
	principal := s.getPrincipal(r)
	if mismatch := s.validateIdentity(principal, req.ServiceID, req.InstanceID); mismatch != "" {
		writeError(w, http.StatusForbidden, "identity_mismatch", mismatch)
		return
	}

	// Validate generation is present (non-zero)
	if req.Generation == 0 {
		writeValidationError(w, "generation", "unregister must include the registration generation")
		return
	}

	err = s.core.DeregisterService(req.ServiceID, req.InstanceID, uint64(req.Generation))
	if err != nil {
		s.mapCoreError(w, err)
		return
	}

	writeJSONResponse(w, http.StatusOK, &RegistrationResponse{
		Status:     "unregistered",
		ServiceID:  req.ServiceID,
		InstanceID: req.InstanceID,
	})
}

// handleServiceGet handles GET /v1/services/{service_id}/{instance_id} and GET /v1/services/{service_id}.
func (s *Server) handleServiceGet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}

	path := strings.TrimPrefix(r.URL.Path, "/v1/services")
	path = strings.TrimPrefix(path, "/") // Remove leading slash if present

	parts := strings.Split(path, "/")
	if path == "" {
		parts = []string{} // Empty path means list all services
	}

	switch len(parts) {
	case 0:
		// List all services
		services := s.core.ListServices()
		writeJSONResponse(w, http.StatusOK, &ServicesListResponse{Services: services})
	case 1:
		// Get instances of a service
		serviceID := parts[0]
		instances := s.core.GetServicesByName(serviceID)
		if instances == nil {
			writeNotFoundError(w, "service", serviceID)
			return
		}
		writeJSONResponse(w, http.StatusOK, &ServiceInstancesResponse{
			ServiceID: serviceID,
			Instances: toInstanceWireSlice(instances),
		})
	case 2:
		// Get specific instance
		serviceID := parts[0]
		instanceID := parts[1]
		info, ok := s.core.GetService(serviceID, instanceID)
		if !ok {
			writeNotFoundError(w, "instance", fmt.Sprintf("%s in service %s", instanceID, serviceID))
			return
		}
		writeJSONResponse(w, http.StatusOK, &ServiceInfoResponse{ServiceInfo: toInstanceWire(info)})
	default:
		writeError(w, http.StatusBadRequest, "invalid_path", "invalid path")
	}
}

// Request/response types for registry operations
type registerRequest struct {
	ServiceID  string   `json:"service_id"`
	Name       string   `json:"name,omitempty"`
	Version    string   `json:"version,omitempty"`
	Address    string   `json:"address,omitempty"`
	InstanceID string   `json:"instance_id"`
	Methods    []string `json:"methods,omitempty"`
}

type heartbeatRequest struct {
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
	Generation int64  `json:"generation"`
}

type unregisterRequest struct {
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
	Generation int64  `json:"generation"`
}

type subscribeRequest struct {
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
	Topic      string `json:"topic"`
}

type unsubscribeRequest struct {
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
	Topic      string `json:"topic"`
}

type registerClientRequest struct {
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
}

// handleRegisterClient handles POST /v1/auth/register-client.
// Issues a new API credential for the specified instance.
func (s *Server) handleRegisterClient(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() {
		duration := time.Since(start)
		rec := logging.Record(logging.LevelInfo, "http.register_client")
		rec.Method = r.Method
		rec.Path = r.URL.Path
		rec.Status = parseHTTPStatusHeader(w)
		rec.DurationMs = duration.Milliseconds()
		s.logger.Info(rec)
	}()

	if r.Method != http.MethodPost {
		writeMethodNotAllowed(w, http.MethodPost)
		return
	}

	// Authenticate admin
	if !s.verifyAdminSecret(r) {
		writeError(w, http.StatusUnauthorized, "unauthorized", "invalid or missing X-Admin-Secret header")
		return
	}

	// Rate limit: 10 requests/minute per IP for credential issuance
	clientIP := getClientIP(r)
	if !s.issuanceRateLimiter.Allow(clientIP, start) {
		writeError(w, http.StatusTooManyRequests, "rate_limited", "too many credential issuance requests")
		return
	}

	// Validate Content-Type
	contentType := r.Header.Get("Content-Type")
	if !isJSONContentType(contentType) {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", fmt.Sprintf("unsupported content-type: %s", contentType))
		return
	}

	// Limit body size (admin requests use smaller limit)
	adminBodyLimit := int64(1024) // 1 KB for admin requests
	r.Body = http.MaxBytesReader(w, r.Body, adminBodyLimit)

	// Read and parse body
	body, err := io.ReadAll(r.Body)
	if err != nil {
		if isMaxBytesError(err) {
			writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", fmt.Sprintf("request body exceeds %d bytes", adminBodyLimit))
		} else {
			writeError(w, http.StatusBadRequest, "read_error", "failed to read body")
		}
		return
	}

	var req registerClientRequest
	if err := sj.ParseObject(body, registerClientReqRegistry, reqPtr(&req)); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON or missing required fields")
		return
	}

	// Validate identifiers
	if req.ServiceID == "" || req.InstanceID == "" {
		writeError(w, http.StatusBadRequest, "missing_fields", "service_id and instance_id are required")
		return
	}

	// Issue credential through Core
	issued, err := s.core.IssueCredential(req.ServiceID, req.InstanceID)
	if err != nil {
		s.mapCoreError(w, err)
		return
	}

	// Return the raw credential exactly once
	writeJSONResponse(w, http.StatusOK, &CredentialResponse{
		Status:     "issued",
		APIKey:     issued.Credential,
		ServiceID:  issued.ServiceID,
		InstanceID: issued.InstanceID,
		Version:    int64(issued.Version),
	})
}

// handleRevokeCredential handles DELETE /v1/auth/credentials/{service-id}/{instance-id}.
// Revokes all credentials for the specified instance.
func (s *Server) handleRevokeCredential(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() {
		duration := time.Since(start)
		rec := logging.Record(logging.LevelInfo, "http.revoke")
		rec.Method = r.Method
		rec.Path = r.URL.Path
		rec.Status = parseHTTPStatusHeader(w)
		rec.DurationMs = duration.Milliseconds()
		s.logger.Info(rec)
	}()

	if r.Method != http.MethodDelete {
		writeMethodNotAllowed(w, http.MethodDelete)
		return
	}

	// Authenticate admin
	if !s.verifyAdminSecret(r) {
		writeError(w, http.StatusUnauthorized, "unauthorized", "invalid or missing X-Admin-Secret header")
		return
	}

	// Rate limit: 30 requests/minute per IP for admin operations
	clientIP := getClientIP(r)
	if !s.adminRateLimiter.Allow(clientIP, start) {
		writeError(w, http.StatusTooManyRequests, "rate_limited", "too many admin requests")
		return
	}

	// Parse path: /v1/auth/credentials/{service-id}/{instance-id}
	path := strings.TrimPrefix(r.URL.Path, "/v1/auth/credentials/")
	parts := strings.Split(path, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		writeError(w, http.StatusBadRequest, "invalid_path", "expected /v1/auth/credentials/{service_id}/{instance_id}")
		return
	}

	serviceID := parts[0]
	instanceID := parts[1]

	// Revoke credential through Core
	err := s.core.RevokeCredential(serviceID, instanceID)
	if err != nil {
		s.mapCoreError(w, err)
		return
	}

	writeJSONResponse(w, http.StatusOK, &CredentialResponse{
		Status:     "revoked",
		ServiceID:  serviceID,
		InstanceID: instanceID,
	})
}

// verifyAdminSecret validates the X-Admin-Secret header against the configured secret.
func (s *Server) verifyAdminSecret(r *http.Request) bool {
	if s.config.Admin == nil || s.config.Admin.Secret == "" {
		return false
	}

	supplied := r.Header.Get("X-Admin-Secret")
	if supplied == "" {
		return false
	}

	// Constant-time comparison to prevent timing attacks
	// Validate length first to avoid allocation issues
	if len(supplied) != len(s.config.Admin.Secret) {
		return false
	}

	return subtle.ConstantTimeCompare([]byte(supplied), []byte(s.config.Admin.Secret)) == 1
}

// getClientIP extracts the client IP address from the request.
// Uses RemoteAddr directly (does not trust X-Forwarded-For headers).
func getClientIP(r *http.Request) string {
	// RemoteAddr is in the form "IP:port"
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// handleSubscribe handles POST /v1/topics/subscribe.
func (s *Server) handleSubscribe(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeMethodNotAllowed(w, http.MethodPost)
		return
	}

	// Bound the request body: these endpoints are unauthenticated in the
	// default observe phase, so an unlimited read is a DoS vector (M-3/H-1).
	r.Body = http.MaxBytesReader(w, r.Body, s.config.MaxBodySizeBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		if isMaxBytesError(err) {
			writeError(w, http.StatusRequestEntityTooLarge, "request_entity_too_large", "request body too large")
		} else {
			writeError(w, http.StatusBadRequest, "read_error", "failed to read request body")
		}
		return
	}

	req := subscribeRequest{}
	err = sj.ParseObject(body, subscribeReqRegistry, reqPtr(&req))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON")
		return
	}

	// Validate authenticated principal matches requested identity
	principal := s.getPrincipal(r)
	if mismatch := s.validateIdentity(principal, req.ServiceID, req.InstanceID); mismatch != "" {
		writeError(w, http.StatusForbidden, "identity_mismatch", mismatch)
		return
	}

	err = s.core.Subscribe(req.ServiceID, req.InstanceID, req.Topic)
	if err != nil {
		s.mapCoreError(w, err)
		return
	}

	writeJSONResponse(w, http.StatusOK, &SubscriptionResponse{
		Status:     "subscribed",
		ServiceID:  req.ServiceID,
		InstanceID: req.InstanceID,
		Topic:      req.Topic,
	})
}

// handleUnsubscribe handles POST /v1/topics/unsubscribe.
func (s *Server) handleUnsubscribe(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeMethodNotAllowed(w, http.MethodPost)
		return
	}

	// Bound the request body: these endpoints are unauthenticated in the
	// default observe phase, so an unlimited read is a DoS vector (M-3/H-1).
	r.Body = http.MaxBytesReader(w, r.Body, s.config.MaxBodySizeBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		if isMaxBytesError(err) {
			writeError(w, http.StatusRequestEntityTooLarge, "request_entity_too_large", "request body too large")
		} else {
			writeError(w, http.StatusBadRequest, "read_error", "failed to read request body")
		}
		return
	}

	req := unsubscribeRequest{}
	err = sj.ParseObject(body, unsubscribeReqRegistry, reqPtr(&req))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON")
		return
	}

	// Validate authenticated principal matches requested identity
	principal := s.getPrincipal(r)
	if mismatch := s.validateIdentity(principal, req.ServiceID, req.InstanceID); mismatch != "" {
		writeError(w, http.StatusForbidden, "identity_mismatch", mismatch)
		return
	}

	err = s.core.Unsubscribe(req.ServiceID, req.InstanceID, req.Topic)
	if err != nil {
		s.mapCoreError(w, err)
		return
	}

	writeJSONResponse(w, http.StatusOK, &SubscriptionResponse{
		Status:     "unsubscribed",
		ServiceID:  req.ServiceID,
		InstanceID: req.InstanceID,
		Topic:      req.Topic,
	})
}

// handleListSubscriptions handles GET /v1/topics/subscriptions.
func (s *Server) handleListSubscriptions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}

	subscriptions := s.core.ListSubscriptions()
	writeJSONResponse(w, http.StatusOK, &SubscriptionsListResponse{Subscriptions: toSubscriptionWireSlice(subscriptions)})
}

// handleTopicGet handles GET /v1/topics (list all) and GET /v1/topics/{topic}.
func (s *Server) handleTopicGet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}

	path := strings.TrimPrefix(r.URL.Path, "/v1/topics")
	path = strings.TrimPrefix(path, "/")

	if path == "" {
		// List all topics
		topics := s.core.ListTopics()
		writeJSONResponse(w, http.StatusOK, &TopicsListResponse{Topics: topics})
	} else {
		// Get subscribers for a specific topic
		subscribers := s.core.GetSubscribers(path)
		writeJSONResponse(w, http.StatusOK, &TopicSubscribersResponse{
			Topic:       path,
			Subscribers: toSubscriptionWireSlice(subscribers),
		})
	}
}

// handlePublishEvent handles POST /v1/messages/publish.
func (s *Server) handlePublishEvent(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	traceID := ""
	var source, destination string

	defer func() {
		duration := time.Since(start)
		rec := logging.Record(logging.LevelInfo, "http.publish")
		rec.Method = r.Method
		rec.Path = r.URL.Path
		rec.TraceID = traceID
		rec.Source = source
		rec.Destination = destination
		rec.DurationMs = duration.Milliseconds()
		s.logger.Info(rec)
	}()

	if r.Method != http.MethodPost {
		writeMethodNotAllowed(w, http.MethodPost)
		return
	}

	// Validate Content-Type
	contentType := r.Header.Get("Content-Type")
	if !isJSONContentType(contentType) {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", fmt.Sprintf("unsupported content-type: %s", contentType))
		return
	}

	// Limit body size
	r.Body = http.MaxBytesReader(w, r.Body, s.config.MaxBodySizeBytes)

	// Read body
	body, err := io.ReadAll(r.Body)
	if err != nil {
		if isMaxBytesError(err) {
			writeError(w, http.StatusRequestEntityTooLarge, "request_entity_too_large", "request body too large")
		} else {
			writeError(w, http.StatusBadRequest, "read_error", "failed to read request body")
		}
		return
	}

	// Parse envelope using SilentJSON
	env, err := messaging.ParseEnvelope(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON or message format")
		return
	}

	traceID = env.TraceID
	source = env.Source
	destination = env.Destination

	// Stamp the transit token from the authenticated context — unconditional,
	// same anti-spoof rule as the request path (see handleMessageRequest).
	env.Auth = auth.GetTransitToken(r.Context())

	// Validate envelope source matches authenticated principal (if present)
	principal := s.getPrincipal(r)
	if principal != nil && env.Source != principal.ServiceID {
		writeError(w, http.StatusForbidden, "source_mismatch", fmt.Sprintf("envelope source %s does not match authenticated service %s", env.Source, principal.ServiceID))
		return
	}

	// Publish event through Core
	result, err := s.core.PublishEvent(r.Context(), env)
	if err != nil {
		s.mapCoreError(w, err)
		return
	}

	// Record the fan-out outcome. delivered/failed are per-subscriber enqueue
	// results — not delivery guarantees.
	s.metrics.ObservePublishOutcomes(result.Delivered, result.Failed)

	// Determine status based on delivery results
	statusCode := http.StatusOK
	statusText := "published"
	if result.Failed > 0 && result.Delivered > 0 {
		// Partial failure - some subscribers received, some didn't
		statusCode = http.StatusPartialContent
		statusText = "partially_published"
	} else if result.Failed > 0 && result.Delivered == 0 {
		// Complete failure - no subscribers received the event
		statusCode = http.StatusInternalServerError
		statusText = "publish_failed"
	}

	// Return publish result
	writeJSONResponse(w, statusCode, &PublishResponse{
		Status:      statusText,
		MessageID:   result.MessageID,
		Topic:       result.Topic,
		Subscribers: result.Subscribers,
		Delivered:   result.Delivered,
		Failed:      result.Failed,
		Errors:      result.Errors,
	})
}

// parseHTTPStatusHeader reads the status code recorded by writeJSONResponse.
// It returns 0 when the header is absent (the success paths that write
// directly, e.g. POST /v1/messages/request and GET /v1/messages/poll, never
// set it) — callers emit status 0, which is omitted from the record.
func parseHTTPStatusHeader(w http.ResponseWriter) int {
	raw := w.Header().Get("X-HTTP-Status")
	if raw == "" {
		return 0
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0
	}
	return v
}

// isJSONContentType checks if the Content-Type header indicates JSON.
func isJSONContentType(contentType string) bool {
	return contentType == "application/json" ||
		contentType == "application/json; charset=utf-8" ||
		len(contentType) > 16 && contentType[:16] == "application/json"
}

// isMaxBytesError checks if the error is due to exceeding max bytes.
func isMaxBytesError(err error) bool {
	_, ok := err.(*http.MaxBytesError)
	return ok
}

// writeJSONResponse writes a JSON response with the given status code and body.
func writeJSONResponse(w http.ResponseWriter, status int, body interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	w.Header().Set("X-HTTP-Status", fmt.Sprintf("%d", status))

	// Use SilentJSON for all JSON serialization
	// Marshal appends to the provided buffer; use an empty slice so the result
	// contains only the serialized data.
	var buf []byte
	switch b := body.(type) {
	case *StatusResponse:
		buf = sj.Marshal(b, statusResponseRegistry, buf)
	case StatusResponse:
		buf = sj.Marshal(&b, statusResponseRegistry, buf)
	case *HealthResponse:
		buf = sj.Marshal(b, healthResponseRegistry, buf)
	case HealthResponse:
		buf = sj.Marshal(&b, healthResponseRegistry, buf)
	case *RegistrationResponse:
		buf = sj.Marshal(b, registrationResponseRegistry, buf)
	case RegistrationResponse:
		buf = sj.Marshal(&b, registrationResponseRegistry, buf)
	case *CredentialResponse:
		buf = sj.Marshal(b, credentialResponseRegistry, buf)
	case CredentialResponse:
		buf = sj.Marshal(&b, credentialResponseRegistry, buf)
	case *PublishResponse:
		buf = sj.Marshal(b, publishResponseRegistry, buf)
	case PublishResponse:
		buf = sj.Marshal(&b, publishResponseRegistry, buf)
	case *MessageResponse:
		buf = sj.Marshal(b, messageResponseRegistry, buf)
	case MessageResponse:
		buf = sj.Marshal(&b, messageResponseRegistry, buf)
	case ErrorResponse:
		buf = sj.Marshal(&b, errorResponseRegistry, buf)
	case *ServicesListResponse:
		buf = sj.Marshal(b, servicesListRegistry, buf)
	case ServicesListResponse:
		buf = sj.Marshal(&b, servicesListRegistry, buf)
	case *InstancesListResponse:
		buf = sj.Marshal(b, instancesListRegistry, buf)
	case InstancesListResponse:
		buf = sj.Marshal(&b, instancesListRegistry, buf)
	case *ServiceInstancesResponse:
		buf = sj.Marshal(b, serviceInstancesRegistry, buf)
	case ServiceInstancesResponse:
		buf = sj.Marshal(&b, serviceInstancesRegistry, buf)
	case *ServiceInfoResponse:
		buf = sj.Marshal(b, serviceInfoRegistry, buf)
	case ServiceInfoResponse:
		buf = sj.Marshal(&b, serviceInfoRegistry, buf)
	case *SubscriptionResponse:
		buf = sj.Marshal(b, subscriptionRegistry, buf)
	case SubscriptionResponse:
		buf = sj.Marshal(&b, subscriptionRegistry, buf)
	case *SubscriptionsListResponse:
		buf = sj.Marshal(b, subscriptionsListRegistry, buf)
	case SubscriptionsListResponse:
		buf = sj.Marshal(&b, subscriptionsListRegistry, buf)
	case *TopicsListResponse:
		buf = sj.Marshal(b, topicsListRegistry, buf)
	case TopicsListResponse:
		buf = sj.Marshal(&b, topicsListRegistry, buf)
	case *TopicSubscribersResponse:
		buf = sj.Marshal(b, topicSubscribersRegistry, buf)
	case TopicSubscribersResponse:
		buf = sj.Marshal(&b, topicSubscribersRegistry, buf)
	default:
		// Fallback for unexpected types (should not happen in production)
		buf = []byte(`{}`)
	}
	w.Write(buf)
}
