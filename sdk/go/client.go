package sdk

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unsafe"

	sj "github.com/GenshIv/silentjson/v2"
)

// Client is a typed, transport-faithful client for the MeshHub HTTP API.
//
// A Client is immutable after construction and safe for concurrent use by
// multiple goroutines. The underlying http.Client is the caller's standard
// HTTP client, so connection reuse follows the standard library's rules.
type Client struct {
	baseURL string
	// credential is the Bearer token issued by the MeshHub server. When
	// empty, no Authorization header is sent.
	credential string
	// httpClient performs the actual HTTP exchanges. Defaults to a plain
	// &http.Client{} (no timeout — deadlines are governed by ctx, never a
	// hidden per-request timeout).
	httpClient *http.Client
}

// Option configures a Client at construction time.
type Option func(*Client)

// WithHTTPClient sets the HTTP client used for every exchange. The default
// is a plain &http.Client{} with the standard library's defaults; supply
// your own client to raise or tune pooling limits, add a custom Transport,
// or apply instrumentation. Returned clients are immutable, so passing a
// custom client is the supported way to customize HTTP behavior — there is
// no other per-call override.
func WithHTTPClient(h *http.Client) Option {
	return func(c *Client) {
		if h != nil {
			c.httpClient = h
		}
	}
}

// WithCredential sets the Bearer token used for authenticated requests. The
// token is issued by the MeshHub server (see the admin/credential surface)
// and is sent verbatim as `Authorization: Bearer <token>` on every request.
// Pass an empty string to send no credentials at all — useful against a
// server in observe mode.
//
// Credentials are never generated or validated by the SDK; the server is the
// source of truth for what a valid credential is.
func WithCredential(token string) Option {
	return func(c *Client) {
		c.credential = token
	}
}

// NewClient creates a Client for the given baseURL. The URL must include a
// scheme and host (e.g. "http://localhost:8080"); the scheme must be http or
// https. A malformed URL returns an error rather than a broken client.
func NewClient(baseURL string, opts ...Option) (*Client, error) {
	if baseURL == "" {
		return nil, fmt.Errorf("meshhub: base URL is required")
	}
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("meshhub: invalid base URL %q: %v", baseURL, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("meshhub: invalid base URL %q: scheme must be http or https", baseURL)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("meshhub: invalid base URL %q: host is required", baseURL)
	}

	c := &Client{
		baseURL:    strings.TrimRight(baseURL, "/"),
		httpClient: &http.Client{},
	}
	for _, opt := range opts {
		opt(c)
	}
	if c.httpClient == nil {
		c.httpClient = &http.Client{}
	}
	return c, nil
}

// BaseURL returns the normalized base URL the client was initialized with
// (trailing slashes trimmed).
func (c *Client) BaseURL() string { return c.baseURL }

// wireResponse is a raw HTTP exchange, body and status.
type wireResponse struct {
	statusCode int
	body       []byte
}

// do performs the HTTP exchange. A failure to complete the exchange (no
// response received, or the response body unreadable) is wrapped in a
// *TransportError; a reached-but-unexpected transport state is reported as
// such rather than as a server error.
func (c *Client) do(ctx context.Context, method, path string, body []byte) (*wireResponse, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bytes.NewReader(body))
	if err != nil {
		// The base URL was validated at construction and paths are
		// constructed internally, so this should never happen; report it as a
		// plain error rather than a TransportError (it is not a network
		// failure).
		return nil, fmt.Errorf("meshhub: malformed request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	if c.credential != "" {
		req.Header.Set("Authorization", "Bearer "+c.credential)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, &TransportError{Err: err}
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, &TransportError{Err: err}
	}
	return &wireResponse{statusCode: resp.StatusCode, body: respBody}, nil
}

// apiErrorFromResponse builds the typed error for a non-2xx response. It
// parses the structured error body the server writes; when the body does not
// carry that shape (or does not parse), it falls back to the raw body so no
// information the server produced is silently lost. It is intentionally NOT
// applied to 2xx responses, where the body is a success payload.
func apiErrorFromResponse(resp *wireResponse) error {
	apiErr := &APIError{StatusCode: resp.statusCode}

	errBody := new(errorResponse)
	if err := sj.ParseObject(resp.body, errorResponseRegistry, unsafe.Pointer(errBody)); err == nil && errBody.Error != "" {
		apiErr.Code = errBody.Error
		apiErr.Message = errBody.Message
		apiErr.Field = errBody.Field
		return apiErr
	}

	// No structured error shape. Preserve the raw body (truncated).
	apiErr.Message = truncateBody(strings.TrimSpace(string(resp.body)), 512)
	return apiErr
}

// isSuccess reports whether the status code is an HTTP success (200–299).
// Note: the publish endpoint returns 206 (partial content) for partial
// fan-out failure — that is a successful processed response carrying a
// structured result, handled by Publish rather than treated as an error.
func isSuccess(status int) bool {
	return status >= 200 && status < 300
}

// parseBody decodes a 2xx response body into out via reg. On failure — for
// example a malformed success body — it reports an APIError with the status
// code the server actually sent, so the caller can distinguish a broken
// server from a network failure.
func parseBody[T any](resp *wireResponse, reg *sj.Registry, out *T) error {
	if err := sj.ParseObject(resp.body, reg, unsafe.Pointer(out)); err != nil {
		return &APIError{
			StatusCode: resp.statusCode,
			Code:       "invalid_response",
			Message:    truncateBody(strings.TrimSpace(string(resp.body)), 512),
		}
	}
	return nil
}

// --- operations ---

// Register registers a service instance with MeshHub. On success it returns
// the server-assigned registration details, including the numeric
// generation that should be passed to Heartbeat and Deregister.
//
// NOTE: the server assigns the generation, so registration is not pure to the
// caller — the generation is the only handle a subsequent heartbeat or
// deregistration needs.
func (c *Client) Register(ctx context.Context, req RegisterRequest) (*RegistrationResponse, error) {
	if req.ServiceID == "" {
		return nil, fmt.Errorf("meshhub: service_id is required")
	}
	if req.InstanceID == "" {
		return nil, fmt.Errorf("meshhub: instance_id is required")
	}
	out := new(RegistrationResponse)
	body := marshalJSON(&req, registerRequestRegistry)
	resp, err := c.do(ctx, http.MethodPost, "/v1/services/register", body)
	if err != nil {
		return nil, err
	}
	if !isSuccess(resp.statusCode) {
		return nil, apiErrorFromResponse(resp)
	}
	if err := parseBody(resp, registrationResponseRegistry, out); err != nil {
		return nil, err
	}
	return out, nil
}

// Deregister removes a previously registered service instance. The generation
// comes from the RegistrationResponse of a prior Register call; it must match
// the current registration generation, otherwise the server rejects the
// request with a conflict error.
func (c *Client) Deregister(ctx context.Context, serviceID, instanceID string, generation int64) (*RegistrationResponse, error) {
	if serviceID == "" {
		return nil, fmt.Errorf("meshhub: service_id is required")
	}
	if instanceID == "" {
		return nil, fmt.Errorf("meshhub: instance_id is required")
	}
	if generation == 0 {
		return nil, fmt.Errorf("meshhub: generation is required")
	}
	out := new(RegistrationResponse)
	body := marshalJSON(&unregisterRequest{ServiceID: serviceID, InstanceID: instanceID, Generation: generation}, unregisterRequestRegistry)
	resp, err := c.do(ctx, http.MethodPost, "/v1/services/unregister", body)
	if err != nil {
		return nil, err
	}
	if !isSuccess(resp.statusCode) {
		return nil, apiErrorFromResponse(resp)
	}
	if err := parseBody(resp, registrationResponseRegistry, out); err != nil {
		return nil, err
	}
	return out, nil
}

// Heartbeat refreshes the health of a registered instance. Generation is the
// registration generation from a prior Register call — the same value
// required by Deregister.
func (c *Client) Heartbeat(ctx context.Context, serviceID, instanceID string, generation int64) (*StatusResponse, error) {
	if serviceID == "" {
		return nil, fmt.Errorf("meshhub: service_id is required")
	}
	if instanceID == "" {
		return nil, fmt.Errorf("meshhub: instance_id is required")
	}
	if generation == 0 {
		return nil, fmt.Errorf("meshhub: generation is required")
	}
	out := new(StatusResponse)
	body := marshalJSON(&heartbeatRequest{ServiceID: serviceID, InstanceID: instanceID, Generation: generation}, heartbeatRequestRegistry)
	resp, err := c.do(ctx, http.MethodPost, "/v1/services/heartbeat", body)
	if err != nil {
		return nil, err
	}
	if !isSuccess(resp.statusCode) {
		return nil, apiErrorFromResponse(resp)
	}
	if err := parseBody(resp, statusResponseRegistry, out); err != nil {
		return nil, err
	}
	return out, nil
}

// SendRequest sends a request envelope to a destination instance and waits
// for its response through MeshHub. The returned envelope is the response
// produced by the destination — its Type is "response", its ParentID matches
// the request's MessageID, and its Destination/Source are swapped relative to
// the request.
//
// The ctx deadline governs how long the call will wait for the response;
// when the deadline expires, the returned error is a *TransportError whose
// cause is context.DeadlineExceeded (the server may still complete the
// response internally, and the SDK does not retry it).
//
// The envelope must have Type TypeRequest, a non-empty Destination, Method
// and Timestamp; Source must match the authenticated principal (when one is
// configured). Payload is written verbatim and not retained after the call.
func (c *Client) SendRequest(ctx context.Context, env *MessageEnvelope) (*MessageEnvelope, error) {
	if err := validateEnvelopeForRequest(env); err != nil {
		return nil, err
	}
	body := marshalEnvelope(env)
	resp, err := c.do(ctx, http.MethodPost, "/v1/messages/request", body)
	if err != nil {
		return nil, err
	}
	if !isSuccess(resp.statusCode) {
		return nil, apiErrorFromResponse(resp)
	}
	out, err := parseEnvelope(resp.body)
	if err != nil {
		return nil, &APIError{
			StatusCode: resp.statusCode,
			Code:       "invalid_response",
			Message:    truncateBody(strings.TrimSpace(string(resp.body)), 512),
		}
	}
	return out, nil
}

// SendRequestBatch sends multiple request envelopes in one call and waits
// for ALL their responses through MeshHub. The returned envelopes are in the
// same order as the input; each one correlates to its request via ParentID
// == the request's MessageID.
//
// Admission is all-or-nothing server-side: if any envelope is invalid, or
// any destination has no healthy instances, the whole batch fails and
// nothing is enqueued. The ctx deadline governs the wait for the full batch
// (the server may still complete individual exchanges internally; the SDK
// does not retry).
//
// Every envelope is pre-validated locally exactly like SendRequest (plus
// unique MessageIDs within the batch — the pending registry keys on
// MessageID, so duplicates would corrupt correlation). An empty batch is a
// local error. The server additionally bounds the batch size
// (max_batch_requests / MESHUB_BATCH_MAX_REQUESTS); exceeding it yields an
// *APIError with code "batch_too_large".
func (c *Client) SendRequestBatch(ctx context.Context, envs []*MessageEnvelope) ([]*MessageEnvelope, error) {
	if len(envs) == 0 {
		return nil, fmt.Errorf("meshhub: batch is empty")
	}
	seen := make(map[string]struct{}, len(envs))
	for i, env := range envs {
		if err := validateEnvelopeForRequest(env); err != nil {
			return nil, fmt.Errorf("meshhub: envelope at index %d: %w", i, err)
		}
		if _, dup := seen[env.MessageID]; dup {
			return nil, fmt.Errorf("meshhub: envelope at index %d: duplicate message_id in batch", i)
		}
		seen[env.MessageID] = struct{}{}
	}

	body := marshalEnvelopeArray(envs)
	resp, err := c.do(ctx, http.MethodPost, "/v1/messages/request", body)
	if err != nil {
		return nil, err
	}
	if !isSuccess(resp.statusCode) {
		return nil, apiErrorFromResponse(resp)
	}
	out, err := parseEnvelopeArray(resp.body)
	if err != nil {
		return nil, &APIError{
			StatusCode: resp.statusCode,
			Code:       "invalid_response",
			Message:    truncateBody(strings.TrimSpace(string(resp.body)), 512),
		}
	}
	return out, nil
}

// DeliverResponse delivers a response envelope back to a waiting request.
// The envelope must carry Type TypeResponse, a non-empty ParentID, exactly
// the same TraceID, Method and timestamps-ish metadata as the original
// request — with Source/Destination swapped relative to it (i.e. Source is
// the destination instance that produced the response, and Destination is the
// service that sent the request).
//
// The server validates correlation (ParentID, TraceID, swapped identity,
// Method) and returns 404 unknown_pending when the response does not match a
// pending request — this is reported as an APIError, never swallowed.
func (c *Client) DeliverResponse(ctx context.Context, env *MessageEnvelope) (*StatusResponse, error) {
	if env == nil {
		return nil, fmt.Errorf("meshhub: envelope is required")
	}
	if env.Type != TypeResponse {
		return nil, fmt.Errorf("meshhub: type must be %q for response delivery", TypeResponse)
	}
	if env.ParentID == "" {
		return nil, fmt.Errorf("meshhub: parent_id is required for response delivery")
	}
	if env.Source == "" {
		return nil, fmt.Errorf("meshhub: source is required")
	}
	if env.Destination == "" {
		return nil, fmt.Errorf("meshhub: destination is required")
	}
	if env.TraceID == "" {
		return nil, fmt.Errorf("meshhub: trace_id is required")
	}
	if env.Method == "" {
		return nil, fmt.Errorf("meshhub: method is required for response delivery")
	}
	if env.Timestamp == 0 {
		return nil, fmt.Errorf("meshhub: timestamp is required")
	}
	if env.MessageID == "" {
		return nil, fmt.Errorf("meshhub: message_id is required")
	}

	body := marshalEnvelope(env)
	resp, err := c.do(ctx, http.MethodPost, "/v1/messages/response", body)
	if err != nil {
		return nil, err
	}
	if !isSuccess(resp.statusCode) {
		return nil, apiErrorFromResponse(resp)
	}
	out := new(StatusResponse)
	if err := parseBody(resp, statusResponseRegistry, out); err != nil {
		return nil, err
	}
	return out, nil
}

// Publish fans an event out to every subscriber of the envelope's topic.
// The event must have Type TypeEvent, a non-empty Topic, and an empty Method
// — validation mirrors the server's own checks, so a malformed envelope is
// reported before any network exchange happens.
//
// The returned PublishResponse describes the fan-out outcome: on 200 the
// event was published to all subscribers; on 206 it was published to only a
// subset (the partial outcome is reported in the response, not as an error);
// on 500 no subscriber received it (reported as an APIError).
func (c *Client) Publish(ctx context.Context, env *MessageEnvelope) (*PublishResponse, error) {
	if err := validateEnvelopeForPublish(env); err != nil {
		return nil, err
	}
	body := marshalEnvelope(env)
	resp, err := c.do(ctx, http.MethodPost, "/v1/messages/publish", body)
	if err != nil {
		return nil, err
	}
	if !isSuccess(resp.statusCode) {
		return nil, apiErrorFromResponse(resp)
	}
	out := new(PublishResponse)
	if err := parseBody(resp, publishResponseRegistry, out); err != nil {
		return nil, err
	}
	return out, nil
}

// Subscribe registers an instance for topic events. The instance must be
// registered with MeshHub first (Register) — the server validates this and
// returns a not-found error otherwise.
func (c *Client) Subscribe(ctx context.Context, serviceID, instanceID, topic string) (*SubscriptionResponse, error) {
	if serviceID == "" {
		return nil, fmt.Errorf("meshhub: service_id is required")
	}
	if instanceID == "" {
		return nil, fmt.Errorf("meshhub: instance_id is required")
	}
	if topic == "" {
		return nil, fmt.Errorf("meshhub: topic is required")
	}
	out := new(SubscriptionResponse)
	body := marshalJSON(&subscribeRequest{ServiceID: serviceID, InstanceID: instanceID, Topic: topic}, subscribeRequestRegistry)
	resp, err := c.do(ctx, http.MethodPost, "/v1/topics/subscribe", body)
	if err != nil {
		return nil, err
	}
	if !isSuccess(resp.statusCode) {
		return nil, apiErrorFromResponse(resp)
	}
	if err := parseBody(resp, subscriptionResponseRegistry, out); err != nil {
		return nil, err
	}
	return out, nil
}

// Unsubscribe removes an instance's subscription. It is idempotent from the
// server's point of view — removing a subscription that does not exist is a
// successful no-op.
func (c *Client) Unsubscribe(ctx context.Context, serviceID, instanceID, topic string) (*SubscriptionResponse, error) {
	if serviceID == "" {
		return nil, fmt.Errorf("meshhub: service_id is required")
	}
	if instanceID == "" {
		return nil, fmt.Errorf("meshhub: instance_id is required")
	}
	if topic == "" {
		return nil, fmt.Errorf("meshhub: topic is required")
	}
	out := new(SubscriptionResponse)
	body := marshalJSON(&unsubscribeRequest{ServiceID: serviceID, InstanceID: instanceID, Topic: topic}, unsubscribeRequestRegistry)
	resp, err := c.do(ctx, http.MethodPost, "/v1/topics/unsubscribe", body)
	if err != nil {
		return nil, err
	}
	if !isSuccess(resp.statusCode) {
		return nil, apiErrorFromResponse(resp)
	}
	if err := parseBody(resp, subscriptionResponseRegistry, out); err != nil {
		return nil, err
	}
	return out, nil
}

// Poll waits for the next message addressed to the given instance and
// returns it. It is the long-poll primitive for both request/response
// traffic and event delivery.
//
// The timeout is the server-side long-poll window (the same bound the server
// uses): the server answers after `timeout` elapses even if no message has
// arrived, returning a 408 error. Pass 0 to use the server default (30s).
//
// The ctx must outlive the poll window — if the ctx deadline is reached
// first the exchange is cancelled. To observe a steady stream of messages,
// call Poll in a loop. Payload is freshly allocated in the returned envelope
// and owned by the caller.
func (c *Client) Poll(ctx context.Context, serviceID, instanceID string, timeout time.Duration) (*MessageEnvelope, error) {
	if serviceID == "" {
		return nil, fmt.Errorf("meshhub: service_id is required")
	}
	if instanceID == "" {
		return nil, fmt.Errorf("meshhub: instance_id is required")
	}
	if timeout < 0 {
		return nil, fmt.Errorf("meshhub: timeout must not be negative")
	}

	q := url.Values{}
	q.Set("service_id", serviceID)
	q.Set("instance_id", instanceID)
	if timeout > 0 {
		q.Set("timeout", timeout.String())
	}
	p := "/v1/messages/poll?" + q.Encode()
	resp, err := c.do(ctx, http.MethodGet, p, nil)
	if err != nil {
		return nil, err
	}
	if !isSuccess(resp.statusCode) {
		return nil, apiErrorFromResponse(resp)
	}
	out, err := parseEnvelope(resp.body)
	if err != nil {
		return nil, &APIError{
			StatusCode: resp.statusCode,
			Code:       "invalid_response",
			Message:    truncateBody(strings.TrimSpace(string(resp.body)), 512),
		}
	}
	return out, nil
}

// ListServices returns the identifiers of the services registered with
// MeshHub. The result is the server's current view, not a snapshot or a
// delta.
func (c *Client) ListServices(ctx context.Context) ([]string, error) {
	resp, err := c.do(ctx, http.MethodGet, "/v1/services", nil)
	if err != nil {
		return nil, err
	}
	if !isSuccess(resp.statusCode) {
		return nil, apiErrorFromResponse(resp)
	}
	out := new(servicesListResponse)
	if err := parseBody(resp, servicesListRegistry, out); err != nil {
		return nil, err
	}
	if out.Services == nil {
		out.Services = []string{}
	}
	return out.Services, nil
}

// ListTopics returns the identifiers of the topics that currently have
// subscribers.
func (c *Client) ListTopics(ctx context.Context) ([]string, error) {
	resp, err := c.do(ctx, http.MethodGet, "/v1/topics", nil)
	if err != nil {
		return nil, err
	}
	if !isSuccess(resp.statusCode) {
		return nil, apiErrorFromResponse(resp)
	}
	out := new(topicsListResponse)
	if err := parseBody(resp, topicsListRegistry, out); err != nil {
		return nil, err
	}
	if out.Topics == nil {
		out.Topics = []string{}
	}
	return out.Topics, nil
}

// validateEnvelopeForRequest sanity-checks a request envelope before it is
// sent. It mirrors the server's own required-field checks (message_id,
// trace_id, source, destination, type, timestamp, plus method for requests)
// so callers get an immediate, local error instead of a wire round trip.
func validateEnvelopeForRequest(env *MessageEnvelope) error {
	if env == nil {
		return fmt.Errorf("meshhub: envelope is required")
	}
	if env.MessageID == "" {
		return fmt.Errorf("meshhub: message_id is required")
	}
	if env.TraceID == "" {
		return fmt.Errorf("meshhub: trace_id is required")
	}
	if env.Source == "" {
		return fmt.Errorf("meshhub: source is required")
	}
	if env.Destination == "" {
		return fmt.Errorf("meshhub: destination is required")
	}
	if env.Type != TypeRequest {
		return fmt.Errorf("meshhub: type must be %q for request/response traffic", TypeRequest)
	}
	if env.Method == "" {
		return fmt.Errorf("meshhub: method is required for request messages")
	}
	if err := validateHTTPMethodField(env.HTTPMethod); err != nil {
		return err
	}
	if strings.HasPrefix(env.Auth, mhCredentialPrefix) {
		// Mirror the server rule: hub credentials are never transited, even
		// when set explicitly as a per-destination key. The value itself is
		// not echoed — it is credential material.
		return fmt.Errorf("meshhub: auth must not contain a hub (mh_) credential")
	}
	if env.Timestamp == 0 {
		return fmt.Errorf("meshhub: timestamp is required")
	}
	return nil
}

// mhCredentialPrefix marks hub-issued credentials (mh_<service_id>_<64hex>),
// mirroring the server-side prefix dispatch.
const mhCredentialPrefix = "mh_"

// validateEnvelopeForPublish sanity-checks an event envelope before it is
// sent. It mirrors the server's own checks for the publish endpoint — type
// must be "event", topic is required, and method must be empty — so callers
// get an immediate, local error instead of a wire round trip. Destination is
// not required: the server fans the event out per subscriber and overwrites
// it with each subscriber's service ID.
func validateEnvelopeForPublish(env *MessageEnvelope) error {
	if env == nil {
		return fmt.Errorf("meshhub: envelope is required")
	}
	if env.MessageID == "" {
		return fmt.Errorf("meshhub: message_id is required")
	}
	if env.TraceID == "" {
		return fmt.Errorf("meshhub: trace_id is required")
	}
	if env.Source == "" {
		return fmt.Errorf("meshhub: source is required")
	}
	if env.Type != TypeEvent {
		return fmt.Errorf("meshhub: type must be %q for pub/sub events", TypeEvent)
	}
	if env.Topic == "" {
		return fmt.Errorf("meshhub: topic is required for event messages")
	}
	if env.Method != "" {
		return fmt.Errorf("meshhub: method must be empty for event messages")
	}
	if env.HTTPMethod != "" {
		return fmt.Errorf("meshhub: http_method must be empty for event messages")
	}
	if env.Timestamp == 0 {
		return fmt.Errorf("meshhub: timestamp is required")
	}
	return nil
}

// validHTTPMethods mirrors the server's whitelist for the envelope's
// http_method field: the standard HTTP verbs (case-insensitive).
var validHTTPMethods = map[string]bool{
	"GET":     true,
	"POST":    true,
	"PUT":     true,
	"PATCH":   true,
	"DELETE":  true,
	"HEAD":    true,
	"OPTIONS": true,
}

// validateHTTPMethodField rejects a non-standard http_method value locally,
// before any wire traffic. The server normalizes case and transits the
// value; this check only mirrors its whitelist.
func validateHTTPMethodField(m string) error {
	if m == "" {
		return nil
	}
	if !validHTTPMethods[strings.ToUpper(m)] {
		return fmt.Errorf("meshhub: invalid http_method %q: must be one of GET, POST, PUT, PATCH, DELETE, HEAD, OPTIONS", m)
	}
	return nil
}
