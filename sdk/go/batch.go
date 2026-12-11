package sdk

import (
	"fmt"
)

// Batch wire helpers. The SDK is self-contained (stdlib + SilentJSON only),
// so the structural array splitter is mirrored here from the server side
// rather than imported — exactly like the envelope types themselves.

// splitTopLevelArray splits a raw JSON array into its element byte slices.
// It is a structural splitter only: it tracks nesting depth and string state
// (including escapes) so brackets and commas inside nested objects, arrays,
// and strings never confuse it, but it never interprets JSON values — each
// returned element is still parsed by the SilentJSON registry (parseEnvelope).
//
// An empty array ("[]" with optional whitespace) yields zero elements and no
// error. Malformed input (missing opening/closing bracket, unterminated
// string, empty element from a trailing or doubled comma, trailing data after
// the closing bracket) yields an error.
func splitTopLevelArray(raw []byte) ([][]byte, error) {
	i := skipJSONSpace(raw, 0)
	if i >= len(raw) || raw[i] != '[' {
		return nil, fmt.Errorf("expected '[' at the beginning of the array")
	}
	i++

	var elements [][]byte
	depth := 0          // nesting depth inside the top-level array
	inString := false   // inside a JSON string literal
	escaped := false    // previous byte was a backslash inside a string
	elemStart := -1     // start offset of the pending element (-1 = none)
	afterComma := false // last depth-0 token was a separator comma
	lastClosed := false // last depth-0 token completed a structured element

	for ; i < len(raw); i++ {
		c := raw[i]

		if inString {
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				inString = false
			}
			continue
		}

		switch c {
		case '"', '{', '[':
			// A quote opens a string element; braces/brackets open a
			// structured element. Either way the element starts here.
			if depth == 0 && elemStart < 0 {
				elemStart = i
				afterComma = false
				lastClosed = false
			}
			if c == '"' {
				inString = true
			} else {
				depth++
			}
		case '}', ']':
			if depth == 0 {
				if c != ']' {
					return nil, fmt.Errorf("unbalanced '}' at offset %d", i)
				}
				// Closing bracket of the top-level array. A pending scalar
				// element (e.g. "[1]") is appended first; a comma right
				// before the bracket means a trailing comma — reject
				// instead of silently accepting.
				if elemStart >= 0 {
					elem := trimJSONSpace(raw[elemStart:i])
					if len(elem) == 0 {
						return nil, fmt.Errorf("empty array element at offset %d", elemStart)
					}
					elements = append(elements, elem)
					elemStart = -1
				} else if afterComma {
					return nil, fmt.Errorf("empty array element (trailing comma) at offset %d", i)
				}
				if tail := skipJSONSpace(raw, i+1); tail != len(raw) {
					return nil, fmt.Errorf("trailing data after the closing bracket at offset %d", i+1)
				}
				if elements == nil {
					elements = [][]byte{}
				}
				return elements, nil
			}
			depth--
			if depth == 0 {
				// The element's own closing bracket completed it.
				elem := trimJSONSpace(raw[elemStart : i+1])
				elements = append(elements, elem)
				elemStart = -1
				afterComma = false
				lastClosed = true
			}
		case ',':
			if depth != 0 {
				continue // separator inside a nested structure
			}
			switch {
			case elemStart >= 0:
				elem := trimJSONSpace(raw[elemStart:i])
				if len(elem) == 0 {
					return nil, fmt.Errorf("empty array element at offset %d", elemStart)
				}
				elements = append(elements, elem)
				elemStart = -1
			case afterComma || !lastClosed:
				return nil, fmt.Errorf("empty array element (doubled or leading comma) at offset %d", i)
			}
			afterComma = true
			lastClosed = false
		default:
			// Scalars and whitespace at element position: mark the start on
			// the first non-space byte; value validation belongs to the
			// element parser.
			if depth == 0 && elemStart < 0 && !isJSONSpaceByte(c) {
				elemStart = i
				afterComma = false
				lastClosed = false
			}
		}
	}

	if inString {
		return nil, fmt.Errorf("unterminated string in array")
	}
	return nil, fmt.Errorf("unterminated array (missing closing bracket)")
}

func isJSONSpaceByte(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

func skipJSONSpace(raw []byte, i int) int {
	for i < len(raw) && isJSONSpaceByte(raw[i]) {
		i++
	}
	return i
}

func trimJSONSpace(b []byte) []byte {
	lead := 0
	for lead < len(b) && isJSONSpaceByte(b[lead]) {
		lead++
	}
	trail := len(b)
	for trail > lead && isJSONSpaceByte(b[trail-1]) {
		trail--
	}
	return b[lead:trail]
}

// marshalEnvelopeArray serializes envelopes to a JSON array (the batch
// request/response wire shape). Elements are serialized individually and
// joined into a single owned buffer for the caller.
func marshalEnvelopeArray(envs []*MessageEnvelope) []byte {
	out := make([]byte, 0, 2)
	out = append(out, '[')
	for i, env := range envs {
		if i > 0 {
			out = append(out, ',')
		}
		out = append(out, marshalEnvelope(env)...)
	}
	out = append(out, ']')
	return out
}

// parseEnvelopeArray decodes a JSON array body into envelopes, in order.
// A malformed element fails the whole parse.
func parseEnvelopeArray(body []byte) ([]*MessageEnvelope, error) {
	elements, err := splitTopLevelArray(body)
	if err != nil {
		return nil, err
	}
	envs := make([]*MessageEnvelope, 0, len(elements))
	for _, elem := range elements {
		env, err := parseEnvelope(elem)
		if err != nil {
			return nil, fmt.Errorf("envelope at index %d: %w", len(envs), err)
		}
		envs = append(envs, env)
	}
	return envs, nil
}
