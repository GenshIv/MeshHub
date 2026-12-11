package sdk

import (
	"reflect"
	"sync"
	"unsafe"

	sj "github.com/GenshIv/silentjson/v2"
)

// RawMessage is the envelope payload type used on the wire, mirroring the
// server's own payload representation. The payload is an opaque byte slice
// that is preserved byte-for-byte: it is never interpreted, reordered,
// or re-encoded by the client.
//
// Ownership:
//   - On the send path, the caller owns the payload. It is written verbatim
//     into the request body; do not mutate it while the operation is in
//     flight.
//   - On the receive path, the payload is freshly allocated for the returned
//     envelope and is owned by the caller.
type RawMessage = sj.RawMessage

// MessageEnvelope is the outer envelope of a MeshHub message. The payload is
// stored as RawMessage so it can be passed through the client without
// deserialization.
type MessageEnvelope struct {
	MessageID  string `json:"message_id"`
	ParentID   string `json:"parent_id,omitempty"`
	TraceID    string `json:"trace_id"`
	WorkflowID string `json:"workflow_id,omitempty"`
	// Auth is the single authentication field, mapped per hop: the HTTP
	// Authorization header toward the hub, this envelope field toward the
	// destination. On SendRequest the caller may set it explicitly to a
	// per-destination key, which the hub transits as-is (mh_ hub credentials
	// are rejected locally and server-side); when empty, the hub stamps the
	// caller's bearer token from the header. On Poll the received envelope
	// carries whatever the sender/hub placed here.
	Auth        string `json:"auth,omitempty"`
	Source      string `json:"source"`
	Destination string `json:"destination"`
	Method      string `json:"method,omitempty"`
	// HTTPMethod declares the HTTP verb the destination should treat this
	// message as (e.g. "POST", "DELETE"). Optional: empty means standard
	// behavior. Requests only — the server validates it against the standard
	// HTTP verb list and transits it unchanged to the destination's push
	// handler; events must leave it empty. Distinct from Method, the
	// application-level operation.
	HTTPMethod string     `json:"http_method,omitempty"`
	Topic      string     `json:"topic,omitempty"`
	Type       string     `json:"type"`
	Timestamp  int64      `json:"timestamp"`
	Payload    RawMessage `json:"payload"`
}

// Message types used on the wire. These are the exact values the MeshHub
// server validates and dispatches on.
const (
	// TypeRequest marks a request/response message. Method is required.
	TypeRequest = "request"
	// TypeResponse marks a business response envelope. PushHandler builds
	// these and returns them inline as the HTTP response of the push call —
	// there is no separate response leg on the wire. ParentID is set to the
	// request's MessageID (informational correlation).
	TypeResponse = "response"
	// TypeEvent marks a pub/sub event. Topic is required; Method must be
	// empty.
	TypeEvent = "event"
)

// RegisterRequest is the payload for service registration.
type RegisterRequest struct {
	ServiceID string `json:"service_id"`
	Name      string `json:"name,omitempty"`
	Version   string `json:"version,omitempty"`
	// Address is the base URL (scheme + host[:port]) the MeshHub hub pushes
	// requests to — <address> + sdk.PushPath. Required for any service that
	// receives request traffic; the hub has no other way to reach it.
	Address    string   `json:"address,omitempty"`
	InstanceID string   `json:"instance_id"`
	Methods    []string `json:"methods,omitempty"`
}

// RegistrationResponse is returned after a successful registration or
// deregistration. Generation is the registration generation assigned by the
// server on registration; it is omitted on deregistration.
type RegistrationResponse struct {
	Status     string `json:"status"`
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
	Generation int64  `json:"generation,omitempty"`
}

// StatusResponse is a generic status-only response.
type StatusResponse struct {
	Status string `json:"status"`
}

// SubscriptionResponse is returned after a successful subscribe or
// unsubscribe.
type SubscriptionResponse struct {
	Status     string `json:"status"`
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
	Topic      string `json:"topic,omitempty"`
}

// PublishResponse is the structured outcome of an event publication. Status
// is one of "published" (all subscribers received), "partially_published"
// (some subscribers received), or "publish_failed" (none received).
type PublishResponse struct {
	Status      string   `json:"status"`
	MessageID   string   `json:"message_id"`
	Topic       string   `json:"topic,omitempty"`
	Subscribers int      `json:"subscribers"`
	Delivered   int      `json:"delivered"`
	Failed      int      `json:"failed"`
	Errors      []string `json:"errors,omitempty"`
}

// servicesListResponse is the wire shape of GET /v1/services.
type servicesListResponse struct {
	Services []string `json:"services"`
}

// topicsListResponse is the wire shape of GET /v1/topics.
type topicsListResponse struct {
	Topics []string `json:"topics"`
}

// errorResponse is the wire shape of a MeshHub error body:
// {"error":"<code>","message":"<msg>","field":"<field>"?}.
type errorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message,omitempty"`
	Field   string `json:"field,omitempty"`
}

// heartbeatRequest is the wire shape of a heartbeat request.
type heartbeatRequest struct {
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
	Generation int64  `json:"generation"`
}

// unregisterRequest is the wire shape of a deregistration request.
type unregisterRequest struct {
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
	Generation int64  `json:"generation"`
}

// subscribeRequest is the wire shape of a subscribe request.
type subscribeRequest struct {
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
	Topic      string `json:"topic"`
}

// unsubscribeRequest is the wire shape of an unsubscribe request.
type unsubscribeRequest struct {
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
	Topic      string `json:"topic"`
}

// Registries. Every struct used on the wire is built once at package init;
// none of these objects is ever mutated after construction.

var (
	envelopeRegistry             = buildRegistry(MessageEnvelope{})
	registerRequestRegistry      = buildRegistry(RegisterRequest{})
	heartbeatRequestRegistry     = buildRegistry(heartbeatRequest{})
	unregisterRequestRegistry    = buildRegistry(unregisterRequest{})
	subscribeRequestRegistry     = buildRegistry(subscribeRequest{})
	unsubscribeRequestRegistry   = buildRegistry(unsubscribeRequest{})
	registrationResponseRegistry = buildRegistry(RegistrationResponse{})
	statusResponseRegistry       = buildRegistry(StatusResponse{})
	subscriptionResponseRegistry = buildRegistry(SubscriptionResponse{})
	publishResponseRegistry      = buildRegistry(PublishResponse{})
	servicesListRegistry         = buildRegistry(servicesListResponse{})
	topicsListRegistry           = buildRegistry(topicsListResponse{})
	errorResponseRegistry        = buildRegistry(errorResponse{})
)

func buildRegistry(obj interface{}) *sj.Registry {
	reg := sj.BuildRegistry(reflect.TypeOf(obj))
	if reg.Err() != nil {
		panic("failed to build SDK registry: " + reg.Err().Error())
	}
	return reg
}

// marshalEnvelope serializes the envelope. The text returned is a fresh
// buffer per call and is owned by the caller.
func marshalEnvelope(env *MessageEnvelope) []byte {
	return marshalJSON(env, envelopeRegistry)
}

// marshalBufPool recycles the scratch buffers used by marshalJSON. Client-side
// envelope serialization is ~15% of all allocated bytes at saturation
// (benchmark-report §7.4: audit finding M-1); the dominant per-call cost was
// the fresh 4 KiB buffer below. sj.Marshal appends into the given buffer and
// the result may alias it, so the result is copied out for the caller (the
// documented "fresh buffer owned by the caller" contract is preserved) and
// the scratch buffer goes back to the pool.
var marshalBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4096)
		return &b
	},
}

// marshalJSON serializes v through reg into a freshly allocated buffer that
// is owned by the caller.
func marshalJSON[T any](v *T, reg *sj.Registry) []byte {
	p := marshalBufPool.Get().(*[]byte)
	buf := (*p)[:0]
	result := sj.Marshal(v, reg, buf)
	out := make([]byte, len(result))
	copy(out, result)
	marshalBufPool.Put(p)
	return out
}

// parseEnvelope decodes a response body into a new envelope. The returned
// envelope is free of any shared state: Payload is freshly allocated for it.
func parseEnvelope(body []byte) (*MessageEnvelope, error) {
	env := new(MessageEnvelope)
	if err := sj.ParseObject(body, envelopeRegistry, unsafe.Pointer(env)); err != nil {
		return nil, err
	}
	return env, nil
}
