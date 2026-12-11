package messaging

import (
	"strings"
	"testing"
)

func TestParseEnvelope_Basic(t *testing.T) {
	raw := `{
		"message_id": "msg-001",
		"parent_id": "",
		"trace_id": "trace-abc",
		"workflow_id": "",
		"source": "service-a",
		"destination": "service-b",
		"method": "calculate",
		"topic": "",
		"type": "request",
		"timestamp": 1700000000,
		"payload": {"x": 10, "y": 20}
	}`

	env, err := ParseEnvelope([]byte(raw))
	if err != nil {
		t.Fatalf("ParseEnvelope failed: %v", err)
	}

	if env.MessageID != "msg-001" {
		t.Errorf("MessageID = %q, want %q", env.MessageID, "msg-001")
	}
	if env.TraceID != "trace-abc" {
		t.Errorf("TraceID = %q, want %q", env.TraceID, "trace-abc")
	}
	if env.Source != "service-a" {
		t.Errorf("Source = %q, want %q", env.Source, "service-a")
	}
	if env.Destination != "service-b" {
		t.Errorf("Destination = %q, want %q", env.Destination, "service-b")
	}
	if env.Method != "calculate" {
		t.Errorf("Method = %q, want %q", env.Method, "calculate")
	}
	if env.Type != "request" {
		t.Errorf("Type = %q, want %q", env.Type, "request")
	}

	if env.Timestamp != 1700000000 {
		t.Errorf("Timestamp = %d, want %d", env.Timestamp, 1700000000)
	}
}

func TestParseEnvelope_RawMessagePayload(t *testing.T) {
	raw := `{
		"message_id": "msg-002",
		"trace_id": "trace-def",
		"source": "service-x",
		"destination": "service-y",
		"type": "event",
		"timestamp": 1700000100,
		"payload": {"order_id": "ORD-123", "items": [{"sku": "A"}, {"sku": "B"}], "total": 99.95}
	}`

	env, err := ParseEnvelope([]byte(raw))
	if err != nil {
		t.Fatalf("ParseEnvelope failed: %v", err)
	}

	// Payload should be preserved as raw JSON bytes
	if len(env.Payload) == 0 {
		t.Fatal("Payload is empty")
	}

	payloadStr := string(env.Payload)
	if !strings.Contains(payloadStr, "ORD-123") {
		t.Errorf("Payload does not contain order_id: %s", payloadStr)
	}
	if !strings.Contains(payloadStr, "99.95") {
		t.Errorf("Payload does not contain total: %s", payloadStr)
	}

	// Verify payload is valid JSON by checking it starts with { and ends with }
	if payloadStr[0] != '{' || payloadStr[len(payloadStr)-1] != '}' {
		t.Errorf("Payload is not a JSON object: %s", payloadStr)
	}
}

func TestParseEnvelope_OptionalFields(t *testing.T) {
	raw := `{
		"message_id": "msg-003",
		"trace_id": "trace-ghi",
		"source": "svc1",
		"destination": "svc2",
		"type": "request",
		"timestamp": 1700000200,
		"payload": {}
	}`

	env, err := ParseEnvelope([]byte(raw))
	if err != nil {
		t.Fatalf("ParseEnvelope failed: %v", err)
	}

	// Optional fields should be empty strings
	if env.ParentID != "" {
		t.Errorf("ParentID = %q, want empty", env.ParentID)
	}
	if env.WorkflowID != "" {
		t.Errorf("WorkflowID = %q, want empty", env.WorkflowID)
	}
	if env.Method != "" {
		t.Errorf("Method = %q, want empty", env.Method)
	}
	if env.Topic != "" {
		t.Errorf("Topic = %q, want empty", env.Topic)
	}
}

func TestParseEnvelope_WithWorkflowAndParent(t *testing.T) {
	raw := `{
		"message_id": "msg-004",
		"parent_id": "msg-003",
		"trace_id": "trace-full",
		"workflow_id": "wf-123",
		"source": "orchestrator",
		"destination": "worker-1",
		"method": "process",
		"type": "request",
		"timestamp": 1700000300,
		"payload": {"task_id": "T-456"}
	}`

	env, err := ParseEnvelope([]byte(raw))
	if err != nil {
		t.Fatalf("ParseEnvelope failed: %v", err)
	}

	if env.ParentID != "msg-003" {
		t.Errorf("ParentID = %q, want %q", env.ParentID, "msg-003")
	}
	if env.WorkflowID != "wf-123" {
		t.Errorf("WorkflowID = %q, want %q", env.WorkflowID, "wf-123")
	}
}

func TestMarshalEnvelope_RoundTrip(t *testing.T) {
	raw := `{
		"message_id": "msg-005",
		"trace_id": "trace-roundtrip",
		"source": "svc-a",
		"destination": "svc-b",
		"type": "request",
		"timestamp": 1700000400,
		"payload": {"data": "test"}
	}`

	env, err := ParseEnvelope([]byte(raw))
	if err != nil {
		t.Fatalf("ParseEnvelope failed: %v", err)
	}

	marshaled, err := env.MarshalEnvelope()
	if err != nil {
		t.Fatalf("MarshalEnvelope failed: %v", err)
	}

	// Parse back
	env2, err := ParseEnvelope(marshaled)
	if err != nil {
		t.Fatalf("ParseEnvelope of marshaled data failed: %v", err)
	}

	if env2.MessageID != env.MessageID {
		t.Errorf("Round-trip MessageID mismatch: %q vs %q", env2.MessageID, env.MessageID)
	}
	if env2.Source != env.Source {
		t.Errorf("Round-trip Source mismatch: %q vs %q", env2.Source, env.Source)
	}
}

func TestParseEnvelope_EmptyPayload(t *testing.T) {
	raw := `{
		"message_id": "msg-empty-payload",
		"trace_id": "trace-empty",
		"source": "svc-a",
		"destination": "svc-b",
		"type": "request",
		"timestamp": 1700000500,
		"payload": {}
	}`

	env, err := ParseEnvelope([]byte(raw))
	if err != nil {
		t.Fatalf("ParseEnvelope failed: %v", err)
	}

	// Empty object payload should be preserved as "{}"
	if string(env.Payload) != "{}" {
		t.Errorf("Empty payload = %q, want %q", string(env.Payload), "{}")
	}
}

func TestParseEnvelope_InvalidJSON(t *testing.T) {
	raw := `{
		"message_id": "msg-invalid",
		"trace_id": "trace-invalid"
		// missing closing brace and other fields
	}`

	_, err := ParseEnvelope([]byte(raw))
	if err == nil {
		t.Error("ParseEnvelope should fail on invalid JSON")
	}
}

func TestParseEnvelope_MissingRequiredFields(t *testing.T) {
	raw := `{
		"payload": {"data": "test"}
	}`

	env, err := ParseEnvelope([]byte(raw))
	if err != nil {
		t.Fatalf("ParseEnvelope failed: %v", err)
	}

	// Required fields should be empty strings when missing
	if env.MessageID != "" {
		t.Errorf("MessageID = %q, want empty for missing field", env.MessageID)
	}
	if env.TraceID != "" {
		t.Errorf("TraceID = %q, want empty for missing field", env.TraceID)
	}
	if env.Source != "" {
		t.Errorf("Source = %q, want empty for missing field", env.Source)
	}
	if env.Destination != "" {
		t.Errorf("Destination = %q, want empty for missing field", env.Destination)
	}
	if env.Type != "" {
		t.Errorf("Type = %q, want empty for missing field", env.Type)
	}
}

func TestParseEnvelope_MethodAndTopic(t *testing.T) {
	// Both Method and Topic can be present (different message types use different fields)
	raw := `{
		"message_id": "msg-both",
		"trace_id": "trace-both",
		"source": "svc-a",
		"destination": "svc-b",
		"type": "request",
		"method": "calculate",
		"topic": "orders.created",
		"timestamp": 1700000600,
		"payload": {}
	}`

	env, err := ParseEnvelope([]byte(raw))
	if err != nil {
		t.Fatalf("ParseEnvelope failed: %v", err)
	}

	if env.Method != "calculate" {
		t.Errorf("Method = %q, want %q", env.Method, "calculate")
	}
	if env.Topic != "orders.created" {
		t.Errorf("Topic = %q, want %q", env.Topic, "orders.created")
	}
}

func TestParseEnvelope_PayloadContentPreserved(t *testing.T) {
	raw := `{
		"message_id": "msg-payload-check",
		"trace_id": "trace-payload",
		"source": "svc-a",
		"destination": "svc-b",
		"type": "request",
		"timestamp": 1700000700,
		"payload": {"key1": "value1", "key2": 42, "key3": true, "key4": null}
	}`

	env, err := ParseEnvelope([]byte(raw))
	if err != nil {
		t.Fatalf("ParseEnvelope failed: %v", err)
	}

	payloadStr := string(env.Payload)

	// Verify specific content is preserved (not just length)
	// SilentJSON preserves original formatting, so check for key presence
	if !strings.Contains(payloadStr, `"key1"`) || !strings.Contains(payloadStr, `"value1"`) {
		t.Errorf("Payload missing key1/value1: %s", payloadStr)
	}
	if !strings.Contains(payloadStr, `"key2"`) || !strings.Contains(payloadStr, "42") {
		t.Errorf("Payload missing key2/42: %s", payloadStr)
	}
	if !strings.Contains(payloadStr, `"key3"`) || !strings.Contains(payloadStr, "true") {
		t.Errorf("Payload missing key3/true: %s", payloadStr)
	}
	if !strings.Contains(payloadStr, `"key4"`) || !strings.Contains(payloadStr, "null") {
		t.Errorf("Payload missing key4/null: %s", payloadStr)
	}
}

func TestParseEnvelope_HTTPMethod(t *testing.T) {
	// http_method is the optional HTTP-verb transit field, distinct from the
	// application-level method.
	raw := `{
		"message_id": "msg-http-method",
		"trace_id": "trace-http-method",
		"source": "svc-a",
		"destination": "svc-b",
		"type": "request",
		"method": "charge",
		"http_method": "DELETE",
		"timestamp": 1700000900,
		"payload": {}
	}`

	env, err := ParseEnvelope([]byte(raw))
	if err != nil {
		t.Fatalf("ParseEnvelope failed: %v", err)
	}

	if env.HTTPMethod != "DELETE" {
		t.Errorf("HTTPMethod = %q, want %q", env.HTTPMethod, "DELETE")
	}
	// The application-level method must not be confused with it.
	if env.Method != "charge" {
		t.Errorf("Method = %q, want %q", env.Method, "charge")
	}

	// Round trip: the field survives marshal → parse.
	marshaled, err := env.MarshalEnvelope()
	if err != nil {
		t.Fatalf("MarshalEnvelope failed: %v", err)
	}
	env2, err := ParseEnvelope(marshaled)
	if err != nil {
		t.Fatalf("ParseEnvelope of marshaled data failed: %v", err)
	}
	if env2.HTTPMethod != "DELETE" {
		t.Errorf("Round-trip HTTPMethod = %q, want %q", env2.HTTPMethod, "DELETE")
	}

	// Absent field stays empty and is omitted on marshal (omitempty).
	empty, err := ParseEnvelope([]byte(`{
		"message_id": "msg-no-http-method",
		"trace_id": "trace-no-http-method",
		"source": "svc-a",
		"destination": "svc-b",
		"type": "request",
		"method": "charge",
		"timestamp": 1700000901,
		"payload": {}
	}`))
	if err != nil {
		t.Fatalf("ParseEnvelope failed: %v", err)
	}
	if empty.HTTPMethod != "" {
		t.Errorf("HTTPMethod = %q, want empty", empty.HTTPMethod)
	}
	marshaledEmpty, err := empty.MarshalEnvelope()
	if err != nil {
		t.Fatalf("MarshalEnvelope failed: %v", err)
	}
	if strings.Contains(string(marshaledEmpty), "http_method") {
		t.Errorf("empty HTTPMethod must be omitted, got: %s", marshaledEmpty)
	}
}

func TestParseEnvelope_NestedArrayInPayload(t *testing.T) {
	raw := `{
		"message_id": "msg-nested-array",
		"trace_id": "trace-nested",
		"source": "svc-a",
		"destination": "svc-b",
		"type": "request",
		"timestamp": 1700000800,
		"payload": {"items": [1, 2, 3, {"nested": true}]}
	}`

	env, err := ParseEnvelope([]byte(raw))
	if err != nil {
		t.Fatalf("ParseEnvelope failed: %v", err)
	}

	payloadStr := string(env.Payload)
	if !strings.Contains(payloadStr, `[1,2,3,{"nested":true}]`) &&
		!strings.Contains(payloadStr, `[1, 2, 3, {"nested": true}]`) {
		t.Errorf("Payload array not preserved correctly: %s", payloadStr)
	}
}
