package messaging

import (
	"reflect"
	"sync"
	"unsafe"

	sj "github.com/GenshIv/silentjson/v2"
)

// MessageEnvelope represents the outer envelope of a MeshHub message.
// The payload is stored as RawMessage to avoid deserialization overhead.
type MessageEnvelope struct {
	MessageID  string `json:"message_id"`
	ParentID   string `json:"parent_id,omitempty"`
	TraceID    string `json:"trace_id"`
	WorkflowID string `json:"workflow_id,omitempty"`
	// Auth is the single authentication field, mapped per hop: the HTTP
	// Authorization header toward the hub, this envelope field toward the
	// destination service. On requests the caller may set it explicitly to a
	// per-destination key, which the hub transits as-is (mh_ hub credentials
	// are rejected); when empty on requests, the hub stamps the caller's
	// external bearer token from the header (pass-through). Events and
	// responses never carry a caller-supplied value: the hub overwrites it on
	// publish and clears it on responses.
	Auth        string `json:"auth,omitempty"`
	Source      string `json:"source"`
	Destination string `json:"destination"`
	Method      string `json:"method,omitempty"`
	// HttpMethod declares the HTTP verb the caller wants the destination to
	// treat this message as (e.g. "POST", "DELETE"). Optional: empty means
	// standard behavior. The hub validates it against the standard HTTP verb
	// list, normalizes it to upper case, and transits it unchanged; it is
	// distinct from Method, the application-level operation name. Only valid
	// on requests — responses and events must leave it empty.
	HTTPMethod string        `json:"http_method,omitempty"`
	Topic      string        `json:"topic,omitempty"`
	Type       string        `json:"type"`
	Timestamp  int64         `json:"timestamp"`
	Payload    sj.RawMessage `json:"payload"`
}

// envelopeRegistry is the SilentJSON registry for MessageEnvelope.
var envelopeRegistry = buildEnvelopeRegistry()

func buildEnvelopeRegistry() *sj.Registry {
	reg := sj.BuildRegistry(reflect.TypeOf(MessageEnvelope{}))
	if reg.Err() != nil {
		panic("failed to build envelope registry: " + reg.Err().Error())
	}
	return reg
}

// ParseEnvelope extracts the envelope from raw JSON without deserializing payload.
// The payload field is kept as RawMessage for downstream processing.
func ParseEnvelope(raw []byte) (*MessageEnvelope, error) {
	env := new(MessageEnvelope)
	ptr := unsafe.Pointer(env)

	err := sj.ParseObject(raw, envelopeRegistry, ptr)
	if err != nil {
		return nil, err
	}

	return env, nil
}

// marshalBufPool recycles the scratch buffers used by MarshalEnvelope.
// Envelope serialization is ~30% of all allocated bytes at saturation
// (benchmark-report §7.4: audit finding M-1); the dominant per-call cost was
// the fresh 4 KiB buffer below. sj.Marshal appends into the given buffer and
// the result may alias it, so the result is copied out for the caller (same
// "fresh buffer owned by the caller" contract as before) and the scratch
// buffer goes back to the pool.
var marshalBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4096)
		return &b
	},
}

// MarshalEnvelope serializes the envelope to JSON.
func (e *MessageEnvelope) MarshalEnvelope() ([]byte, error) {
	p := marshalBufPool.Get().(*[]byte)
	buf := (*p)[:0]
	result := sj.Marshal(e, envelopeRegistry, buf)
	out := make([]byte, len(result))
	copy(out, result)
	marshalBufPool.Put(p)
	return out, nil
}
