package config

import (
	"strings"
	"testing"
)

func TestTopLevelKeysExtractsKeysOnly(t *testing.T) {
	data := `{
		"address": ":8080",
		"read_timeout": "30s",
		"max_body_size_bytes": 10485760
	}`
	keys, err := topLevelKeys([]byte(data))
	if err != nil {
		t.Fatalf("topLevelKeys: %v", err)
	}
	if len(keys) != 3 {
		t.Fatalf("keys = %v, want 3", keys)
	}
	if keys[0] != "address" || keys[1] != "read_timeout" || keys[2] != "max_body_size_bytes" {
		t.Errorf("keys = %v", keys)
	}
}

func TestTopLevelKeysHandlesNestedValues(t *testing.T) {
	// Values of any shape must be skipped without misreading braces.
	data := `{"address": ":8080", "nested": {"deep": [1, 2, {"x": "y}z"}]}, "a": "},}"}`
	keys, err := topLevelKeys([]byte(data))
	if err != nil {
		t.Fatalf("topLevelKeys: %v", err)
	}
	if len(keys) != 3 || keys[0] != "address" || keys[1] != "nested" || keys[2] != "a" {
		t.Errorf("keys = %v", keys)
	}
}

func TestTopLevelKeysHandlesEscapes(t *testing.T) {
	// Keys with escapes must be decoded by the same rules as SilentJSON keys.
	data := `{"a\"b": 1, "plain": 2}`
	keys, err := topLevelKeys([]byte(data))
	if err != nil {
		t.Fatalf("topLevelKeys: %v", err)
	}
	if len(keys) != 2 || keys[0] != `a"b` || keys[1] != "plain" {
		t.Errorf("keys = %v", keys)
	}
}

func TestDecodeJSONQuotedHandlesUnicodeEscapes(t *testing.T) {
	data := `"café"`
	got, n, err := decodeJSONQuoted([]byte(data), 0)
	if err != nil {
		t.Fatalf("decodeJSONQuoted: %v", err)
	}
	if got != "café" {
		t.Errorf("got %q", got)
	}
	if n != len(data) {
		t.Errorf("n = %d, want %d", n, len(data))
	}

	// Lone surrogate must be rejected.
	bad := `"\uD800x"`
	if _, _, err := decodeJSONQuoted([]byte(bad), 0); err == nil {
		t.Error("lone high surrogate: expected error")
	}

	// Valid surrogate pair (U+1F600 😀).
	good := `"\uD83D\uDE00"`
	got, _, err = decodeJSONQuoted([]byte(good), 0)
	if err != nil {
		t.Fatalf("surrogate pair: %v", err)
	}
	if got != "😀" {
		t.Errorf("got %q", got)
	}
}

func TestTopLevelKeysErrors(t *testing.T) {
	for _, data := range []string{
		``,
		`   `,
		`[1, 2]`,
		`"string"`,
		`{`,
		`{"a": 1`,
		`{"a" 1}`,
		`{"a": }`,
		`{"a": true, "b": }`,
	} {
		if _, err := topLevelKeys([]byte(data)); err == nil {
			t.Errorf("data %q: expected error, got none", data)
		}
	}
}

func TestSkipJSONValueHandlesLiteralsAndScalars(t *testing.T) {
	for _, data := range []string{
		`true`, `false`, `null`, `42`, `4.2e2`, `-13.7`,
		`123`, `0.5`,
	} {
		got, err := skipJSONValue([]byte(data), 0)
		if err != nil {
			t.Errorf("data %q: %v", data, err)
			continue
		}
		if got != len(data) {
			t.Errorf("data %q: consumed %d, want %d", data, got, len(data))
		}
	}
}

func TestSkipJSONValueRejectsInvalidLiterals(t *testing.T) {
	for _, data := range []string{`trueX`, `faulse`, `nul`, `tru`} {
		if _, err := skipJSONValue([]byte(data), 0); err == nil {
			t.Errorf("data %q: expected error, got none", data)
		}
	}
}

func TestTopLevelKeysAllowsBareNonStrayValues(t *testing.T) {
	// Unknown shapes (e.g. numbers, literals) are allowed syntactically by the
	// scanner; validation of the actual values is SilentJSON's / the caller's job.
	data := `{"a": 1, "b": true, "c": null, "d": "x"}`
	keys, err := topLevelKeys([]byte(data))
	if err != nil {
		t.Fatalf("topLevelKeys: %v", err)
	}
	if len(keys) != 4 {
		t.Errorf("keys = %v", keys)
	}
}

func TestDecodeJSONQuotedRejectsUnterminatedAndControlChars(t *testing.T) {
	if _, _, err := decodeJSONQuoted([]byte(`"unterminated`), 0); err == nil {
		t.Error("unterminated string: expected error")
	}
	if _, _, err := decodeJSONQuoted([]byte("\"bad\x01control\""), 0); err == nil {
		t.Error("unescaped control char: expected error")
	}
	if _, _, err := decodeJSONQuoted([]byte("\"bad\x01control\""), 0); err != nil && !strings.Contains(err.Error(), "control") {
		t.Errorf("error message misleading: %v", err)
	}
}
