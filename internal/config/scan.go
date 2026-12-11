package config

import (
	"fmt"
	"strconv"
)

// topLevelKeys extracts the names of the top-level keys of a flat JSON object.
// It exists solely to reject unknown configuration keys with a clear error
// before parsing — SilentJSON silently skips unrecognized keys, which would
// make a typo'd key look like a no-op. Values are skipped, never inspected.
func topLevelKeys(data []byte) ([]string, error) {
	i := skipSpace(data, 0)
	if i >= len(data) {
		return nil, fmt.Errorf("expected a JSON object")
	}
	// A root null literal is an empty object (explicit null = no values).
	if len(data)-i >= 4 && string(data[i:i+4]) == "null" {
		return nil, nil
	}
	if data[i] != '{' {
		return nil, fmt.Errorf("expected a JSON object")
	}
	i++

	var keys []string
	for {
		i = skipSpace(data, i)
		if i >= len(data) {
			return nil, fmt.Errorf("unterminated object")
		}
		if data[i] == '}' {
			return keys, nil
		}

		// Expect a quoted string key.
		if data[i] != '"' {
			return nil, fmt.Errorf("expected string key at offset %d", i)
		}
		key, n, err := decodeJSONQuoted(data, i)
		if err != nil {
			return nil, err
		}
		i += n
		keys = append(keys, key)

		i = skipSpace(data, i)
		if i >= len(data) || data[i] != ':' {
			return nil, fmt.Errorf("expected ':' after key %q at offset %d", key, i)
		}
		i++
		i = skipSpace(data, i)

		j, err := skipJSONValue(data, i)
		if err != nil {
			return nil, err
		}
		i = j

		i = skipSpace(data, i)
		if i >= len(data) {
			return nil, fmt.Errorf("unterminated object")
		}
		if data[i] == ',' {
			i++
			continue
		}
		if data[i] == '}' {
			return keys, nil
		}
		return nil, fmt.Errorf("expected ',' or '}' at offset %d", i)
	}
}

func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

func skipSpace(data []byte, i int) int {
	for i < len(data) && isSpace(data[i]) {
		i++
	}
	return i
}

func isValueBoundary(c byte) bool {
	return c == ',' || c == '}' || c == ']' || isSpace(c)
}

// decodeJSONQuoted decodes a JSON string starting at data[i] (which must be
// '"') and returns the decoded value and the number of bytes consumed,
// including both quote characters. It handles the JSON escape sequences and
// \uXXXX escapes (with surrogate pairs); unescaped control characters and
// unterminated strings are reported as errors.
func decodeJSONQuoted(data []byte, i int) (string, int, error) {
	if i >= len(data) || data[i] != '"' {
		return "", 0, fmt.Errorf("expected string at offset %d", i)
	}
	start := i
	i++
	var out []byte
	for i < len(data) {
		c := data[i]
		if c == '\\' {
			if i+1 >= len(data) {
				return "", 0, fmt.Errorf("unterminated escape at offset %d", i)
			}
			switch data[i+1] {
			case '"':
				out = append(out, '"')
				i += 2
			case '\\':
				out = append(out, '\\')
				i += 2
			case '/':
				out = append(out, '/')
				i += 2
			case 'b':
				out = append(out, '\b')
				i += 2
			case 'f':
				out = append(out, '\f')
				i += 2
			case 'n':
				out = append(out, '\n')
				i += 2
			case 'r':
				out = append(out, '\r')
				i += 2
			case 't':
				out = append(out, '\t')
				i += 2
			case 'u':
				cp, n, err := decodeUnicodeEscape(data, i)
				if err != nil {
					return "", 0, err
				}
				out = append(out, string(cp)...)
				i += n
			default:
				return "", 0, fmt.Errorf("invalid escape sequence %q at offset %d", data[i:i+2], i)
			}
			continue
		}
		if c == '"' {
			return string(out), i - start + 1, nil
		}
		if c < 0x20 {
			return "", 0, fmt.Errorf("unescaped control character %#02x in string at offset %d", c, i)
		}
		out = append(out, c)
		i++
	}
	return "", 0, fmt.Errorf("unterminated string at offset %d", start)
}

// decodeUnicodeEscape decodes a \uXXXX escape starting at data[i] (which must
// be '\\') and returns the rune plus the number of bytes consumed (including
// the leading backslash and 'u'). A high surrogate must be followed by a
// low-surrogate escape; lone surrogates are rejected.
func decodeUnicodeEscape(data []byte, i int) (rune, int, error) {
	if i+6 > len(data) || data[i+1] != 'u' {
		return 0, 0, fmt.Errorf("truncated \\u escape at offset %d", i)
	}
	cp, err := strconv.ParseUint(string(data[i+2:i+6]), 16, 32)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid \\u escape at offset %d", i)
	}
	if cp >= 0xD800 && cp <= 0xDBFF {
		// High surrogate: expect a low-surrogate escape.
		if i+11 < len(data) && data[i+6] == '\\' && data[i+7] == 'u' {
			lo, err := strconv.ParseUint(string(data[i+8:i+12]), 16, 32)
			if err == nil && lo >= 0xDC00 && lo <= 0xDFFF {
				combined := 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00)
				return rune(combined), 12, nil
			}
		}
		return 0, 0, fmt.Errorf("lone high surrogate at offset %d", i)
	}
	if cp >= 0xDC00 && cp <= 0xDFFF {
		return 0, 0, fmt.Errorf("lone low surrogate at offset %d", i)
	}
	return rune(cp), 6, nil
}

// skipJSONValue skips a JSON value starting at i and returns the offset just
// past it. Strings, objects, arrays, literals (true/false/null) and other
// scalars are handled; the value itself is never interpreted.
func skipJSONValue(data []byte, i int) (int, error) {
	i = skipSpace(data, i)
	if i >= len(data) {
		return 0, fmt.Errorf("unexpected end of input while reading value")
	}
	c := data[i]
	switch {
	case c == '"':
		_, n, err := decodeJSONQuoted(data, i)
		if err != nil {
			return 0, err
		}
		return i + n, nil
	case c == '{' || c == '[':
		depth := 0
		inString := false
		for i < len(data) {
			ch := data[i]
			if inString {
				if ch == '\\' {
					i += 2
					continue
				}
				if ch == '"' {
					inString = false
				}
				i++
				continue
			}
			switch ch {
			case '"':
				inString = true
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1, nil
				}
			}
			i++
		}
		return 0, fmt.Errorf("unterminated nested value")
	case c == 't':
		if len(data)-i >= 4 && string(data[i:i+4]) == "true" {
			j := i + 4
			if j < len(data) && !isValueBoundary(data[j]) {
				return 0, fmt.Errorf("invalid literal at offset %d", i)
			}
			return j, nil
		}
		return 0, fmt.Errorf("invalid literal at offset %d", i)
	case c == 'f':
		if len(data)-i >= 5 && string(data[i:i+5]) == "false" {
			j := i + 5
			if j < len(data) && !isValueBoundary(data[j]) {
				return 0, fmt.Errorf("invalid literal at offset %d", i)
			}
			return j, nil
		}
		return 0, fmt.Errorf("invalid literal at offset %d", i)
	case c == 'n':
		if len(data)-i >= 4 && string(data[i:i+4]) == "null" {
			j := i + 4
			if j < len(data) && !isValueBoundary(data[j]) {
				return 0, fmt.Errorf("invalid literal at offset %d", i)
			}
			return j, nil
		}
		return 0, fmt.Errorf("invalid literal at offset %d", i)
	default:
		if isValueBoundary(c) {
			return 0, fmt.Errorf("expected value at offset %d", i)
		}
		// Number or other scalar: consume until a structural character.
		for i < len(data) && !isValueBoundary(data[i]) {
			i++
		}
		return i, nil
	}
}
