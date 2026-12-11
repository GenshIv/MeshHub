package messaging

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

func TestSplitTopLevelArray_EmptyArray(t *testing.T) {
	for _, raw := range []string{`[]`, `[ ]`, " [\t\n] "} {
		elements, err := SplitTopLevelArray([]byte(raw))
		if err != nil {
			t.Fatalf("SplitTopLevelArray(%q) failed: %v", raw, err)
		}
		if len(elements) != 0 {
			t.Errorf("SplitTopLevelArray(%q) = %d elements, want 0", raw, len(elements))
		}
	}
}

func TestSplitTopLevelArray_Scalars(t *testing.T) {
	elements, err := SplitTopLevelArray([]byte(`[1, 2 ,3]`))
	if err != nil {
		t.Fatalf("SplitTopLevelArray failed: %v", err)
	}
	want := []string{"1", "2", "3"}
	if len(elements) != len(want) {
		t.Fatalf("got %d elements, want %d", len(elements), len(want))
	}
	for i, elem := range elements {
		if string(elem) != want[i] {
			t.Errorf("element %d = %q, want %q", i, elem, want[i])
		}
	}
}

func TestSplitTopLevelArray_Strings(t *testing.T) {
	elements, err := SplitTopLevelArray([]byte(`["a","b","c"]`))
	if err != nil {
		t.Fatalf("SplitTopLevelArray failed: %v", err)
	}
	if len(elements) != 3 || string(elements[0]) != `"a"` || string(elements[2]) != `"c"` {
		t.Fatalf("unexpected elements: %q", elements)
	}
}

func TestSplitTopLevelArray_NestedStructures(t *testing.T) {
	raw := `[{"a":[1,2,{"b":3}]},{"c":"}"}]`
	elements, err := SplitTopLevelArray([]byte(raw))
	if err != nil {
		t.Fatalf("SplitTopLevelArray failed: %v", err)
	}
	if len(elements) != 2 {
		t.Fatalf("got %d elements, want 2", len(elements))
	}
	if string(elements[0]) != `{"a":[1,2,{"b":3}]}` {
		t.Errorf("element 0 = %q", elements[0])
	}
	// Braces and brackets inside strings must not affect depth.
	if string(elements[1]) != `{"c":"}"}` {
		t.Errorf("element 1 = %q", elements[1])
	}
}

func TestSplitTopLevelArray_EscapesInStrings(t *testing.T) {
	// A string containing an escaped quote, a comma, and brackets.
	raw := `["he said \"hi\", again [x]","second"]`
	elements, err := SplitTopLevelArray([]byte(raw))
	if err != nil {
		t.Fatalf("SplitTopLevelArray failed: %v", err)
	}
	if len(elements) != 2 {
		t.Fatalf("got %d elements, want 2", len(elements))
	}
	if string(elements[0]) != `"he said \"hi\", again [x]"` {
		t.Errorf("element 0 = %q", elements[0])
	}
}

func TestSplitTopLevelArray_Whitespace(t *testing.T) {
	raw := "  [ {\"a\": 1} ,\n\t{\"b\": 2} ]  "
	elements, err := SplitTopLevelArray([]byte(raw))
	if err != nil {
		t.Fatalf("SplitTopLevelArray failed: %v", err)
	}
	if len(elements) != 2 {
		t.Fatalf("got %d elements, want 2", len(elements))
	}
	if string(elements[0]) != `{"a": 1}` {
		t.Errorf("element 0 = %q (untrimmed?)", elements[0])
	}
}

func TestSplitTopLevelArray_Malformed(t *testing.T) {
	cases := map[string]string{
		"not an array":     `{"a":1}`,
		"unterminated":     `[{"a":1}`,
		"trailing comma":   `[{"a":1},]`,
		"doubled comma":    `[{"a":1},,{"b":2}]`,
		"leading comma":    `[,{"a":1}]`,
		"trailing data":    `[{"a":1}] junk`,
		"unterminated str": `["abc]`,
		"unbalanced brace": `[{"a":1}]}`,
	}
	for name, raw := range cases {
		if _, err := SplitTopLevelArray([]byte(raw)); err == nil {
			t.Errorf("%s: SplitTopLevelArray(%q) expected error, got nil", name, raw)
		}
	}
}

func TestParseEnvelopeArray_Basic(t *testing.T) {
	raw := `[` +
		`{"message_id":"m1","trace_id":"t1","source":"a","destination":"b","method":"test","type":"request","timestamp":1700000000,"payload":{"x":1}},` +
		`{"message_id":"m2","trace_id":"t2","source":"a","destination":"c","method":"other","type":"request","http_method":"DELETE","timestamp":1700000001,"payload":{}}` +
		`]`
	envs, err := ParseEnvelopeArray([]byte(raw))
	if err != nil {
		t.Fatalf("ParseEnvelopeArray failed: %v", err)
	}
	if len(envs) != 2 {
		t.Fatalf("got %d envelopes, want 2", len(envs))
	}
	if envs[0].MessageID != "m1" || envs[1].MessageID != "m2" {
		t.Errorf("order broken: %q, %q", envs[0].MessageID, envs[1].MessageID)
	}
	if envs[1].HTTPMethod != "DELETE" {
		t.Errorf("element HTTPMethod = %q, want DELETE", envs[1].HTTPMethod)
	}
	// Payload must survive as raw bytes.
	if !strings.Contains(string(envs[0].Payload), `"x":1`) {
		t.Errorf("payload not preserved: %s", envs[0].Payload)
	}
}

func TestParseEnvelopeArray_Empty(t *testing.T) {
	envs, err := ParseEnvelopeArray([]byte(`[]`))
	if err != nil {
		t.Fatalf("ParseEnvelopeArray failed: %v", err)
	}
	if len(envs) != 0 {
		t.Fatalf("got %d envelopes, want 0", len(envs))
	}
}

func TestParseEnvelopeArray_InvalidElement(t *testing.T) {
	// Second element is not an object — the whole parse must fail.
	raw := `[{"message_id":"m1","trace_id":"t1","source":"a","destination":"b","method":"test","type":"request","timestamp":1}, 42]`
	if _, err := ParseEnvelopeArray([]byte(raw)); err == nil {
		t.Fatal("expected error for non-object element")
	}
}

// envelopeArrayElement renders one valid envelope element for the
// parallel-path test.
func envelopeArrayElement(i int) string {
	return fmt.Sprintf(`{"message_id":"m%d","trace_id":"t%d","source":"a","destination":"b","method":"test","type":"request","timestamp":1700000000,"payload":{"i":%d}}`, i, i, i)
}

// TestParseEnvelopeArray_ParallelPath exercises the multi-worker branch
// (element count >= parseParallelThreshold): a large all-valid array must
// parse with order preserved, and a large array with one bad element must
// report the lowest failing index — the sequential-order semantics the
// all-or-nothing admission relies on.
func TestParseEnvelopeArray_ParallelPath(t *testing.T) {
	const n = 2 * parseParallelThreshold // comfortably inside the parallel branch

	var b strings.Builder
	b.WriteString("[")
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteString(",")
		}
		b.WriteString(envelopeArrayElement(i))
	}
	b.WriteString("]")
	envs, err := ParseEnvelopeArray([]byte(b.String()))
	if err != nil {
		t.Fatalf("ParseEnvelopeArray (parallel path) failed: %v", err)
	}
	if len(envs) != n {
		t.Fatalf("got %d envelopes, want %d", len(envs), n)
	}
	for i := range envs {
		if want := fmt.Sprintf("m%d", i); envs[i].MessageID != want {
			t.Fatalf("order broken at %d: got %q, want %q", i, envs[i].MessageID, want)
		}
		if !strings.Contains(string(envs[i].Payload), fmt.Sprintf(`"i":%d`, i)) {
			t.Fatalf("payload of element %d not preserved: %s", i, envs[i].Payload)
		}
	}

	// Same size, element #17 invalid: the error must report index 17.
	b.Reset()
	b.WriteString("[")
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteString(",")
		}
		if i == 17 {
			b.WriteString("42") // not an object
			continue
		}
		b.WriteString(envelopeArrayElement(i))
	}
	b.WriteString("]")
	_, err = ParseEnvelopeArray([]byte(b.String()))
	if err == nil {
		t.Fatal("expected error for invalid element in parallel path")
	}
	if !strings.Contains(err.Error(), "index 17") {
		t.Errorf("error should report lowest failing index 17, got: %v", err)
	}
}

func TestMarshalEnvelopeArray_RoundTrip(t *testing.T) {
	envs := []*MessageEnvelope{
		{MessageID: "m1", TraceID: "t1", Source: "a", Destination: "b", Method: "test", Type: "request", Timestamp: 1700000000, Payload: []byte(`{"x":1}`)},
		{MessageID: "m2", TraceID: "t2", Source: "a", Destination: "c", Method: "other", Type: "request", Timestamp: 1700000001},
	}
	marshaled, err := MarshalEnvelopeArray(envs)
	if err != nil {
		t.Fatalf("MarshalEnvelopeArray failed: %v", err)
	}
	parsed, err := ParseEnvelopeArray(marshaled)
	if err != nil {
		t.Fatalf("ParseEnvelopeArray round trip failed: %v", err)
	}
	if len(parsed) != 2 {
		t.Fatalf("got %d envelopes, want 2", len(parsed))
	}
	for i := range envs {
		if parsed[i].MessageID != envs[i].MessageID || parsed[i].Method != envs[i].Method {
			t.Errorf("element %d mismatch: got %+v, want %+v", i, parsed[i], envs[i])
		}
	}
}

func TestMarshalEnvelopeArray_Empty(t *testing.T) {
	out, err := MarshalEnvelopeArray(nil)
	if err != nil {
		t.Fatalf("MarshalEnvelopeArray failed: %v", err)
	}
	if string(out) != "[]" {
		t.Errorf("MarshalEnvelopeArray(nil) = %q, want %q", out, "[]")
	}
}

// TestMarshalEnvelopeArray_BytesIdenticalAndRoundTrip pins the single-buffer
// assembly: byte-identical to the per-element MarshalEnvelope join, the empty
// contract, and a clean wire round-trip through the splitter/parser.
func TestMarshalEnvelopeArray_BytesIdenticalAndRoundTrip(t *testing.T) {
	envs := []*MessageEnvelope{
		{
			MessageID: "m-1", TraceID: "t-1", Source: "svc-a", Destination: "svc-b",
			Method: "test", Type: "response", Timestamp: 1700000000,
			Payload: []byte(`{"result":"ok"}`),
		},
		{
			MessageID: "m-2", TraceID: "t-2", Source: "svc-a", Destination: "svc-b",
			Method: "test", HTTPMethod: "POST", Type: "response", Timestamp: 1700000001,
			Payload: []byte(`{"nested":{"a":[1,2,3]}}`),
		},
	}

	got, err := MarshalEnvelopeArray(envs)
	if err != nil {
		t.Fatalf("MarshalEnvelopeArray: %v", err)
	}

	// Byte-identical to the per-element join.
	want := []byte{'['}
	for i, env := range envs {
		if i > 0 {
			want = append(want, ',')
		}
		b, err := env.MarshalEnvelope()
		if err != nil {
			t.Fatalf("MarshalEnvelope: %v", err)
		}
		want = append(want, b...)
	}
	want = append(want, ']')
	if !bytes.Equal(got, want) {
		t.Fatalf("output differs from per-element join:\n got %s\nwant %s", got, want)
	}

	empty, err := MarshalEnvelopeArray(nil)
	if err != nil || string(empty) != "[]" {
		t.Fatalf("empty batch: got %q, err %v", empty, err)
	}

	elements, err := SplitTopLevelArray(got)
	if err != nil {
		t.Fatalf("SplitTopLevelArray: %v", err)
	}
	if len(elements) != len(envs) {
		t.Fatalf("split yielded %d elements, want %d", len(elements), len(envs))
	}
	for i, elem := range elements {
		env, err := ParseEnvelope(elem)
		if err != nil {
			t.Fatalf("ParseEnvelope element %d: %v", i, err)
		}
		if env.MessageID != envs[i].MessageID || env.HTTPMethod != envs[i].HTTPMethod {
			t.Fatalf("element %d round-trip mismatch: %+v", i, env)
		}
		if !bytes.Equal(env.Payload, envs[i].Payload) {
			t.Fatalf("element %d payload mismatch: %s", i, env.Payload)
		}
	}
}
