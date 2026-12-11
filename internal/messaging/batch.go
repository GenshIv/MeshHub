package messaging

import (
	"fmt"
	"sync"

	sj "github.com/GenshIv/silentjson/v2"

	"meshhub/internal/pool"
)

// SplitTopLevelArray splits a raw JSON array into its element byte slices.
// It is a structural splitter only: it tracks nesting depth and string state
// (including escapes) so brackets and commas inside nested objects, arrays,
// and strings never confuse it, but it never interprets JSON values — each
// returned element is still parsed by the SilentJSON registry (ParseEnvelope).
//
// An empty array ("[]" with optional whitespace) yields zero elements and no
// error. Malformed input (missing opening/closing bracket, unterminated
// string, empty element from a trailing or doubled comma, trailing data after
// the closing bracket) yields an error.
func SplitTopLevelArray(raw []byte) ([][]byte, error) {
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

// parseParallelThreshold is the minimum element count for which splitting
// the parse loop across worker goroutines pays for itself. Measured
// crossover on a 32-core box: parallel parsing loses at wire-scale batches
// (n=32: 28.3 µs vs 18.3 µs sequential — goroutine spawn/scheduling
// outweighs the ~0.5 µs-per-element work) and wins from n=256 up
// (−11% at 256, −19% at 1024). Batches at or below the default
// max_batch_requests (100) therefore stay sequential; the branch serves
// deployments that raise MESHUB_BATCH_MAX_REQUESTS.
const parseParallelThreshold = 256

// parseMaxWorkers bounds the worker fan-out: envelope parsing is CPU-bound
// and the hub already runs hot goroutines (HTTP handlers, poll waiters), so
// a batch parse borrows at most this many Ps at a time. Same bounded-worker
// pattern SilentJSON's own UnmarshalArrayParallel uses.
const parseMaxWorkers = 8

// ParseEnvelopeArray parses a raw JSON array of message envelopes. Each
// element is parsed with ParseEnvelope (SilentJSON, payload kept as
// RawMessage), so an invalid element fails the whole parse — batches are
// all-or-nothing at the envelope level.
//
// Elements are independent: above parseParallelThreshold their chunks are
// submitted to the fixed worker pool — no goroutine is spawned per batch —
// each job writing its own result slots (the shared registry is read-only
// during ParseObject — the same concurrency the HTTP layer already exercises
// across per-request handler goroutines, and the pattern SilentJSON's
// UnmarshalArrayParallel relies on). The reported error is always the lowest
// failing index, identical to the sequential order regardless of worker
// scheduling.
func ParseEnvelopeArray(raw []byte) ([]*MessageEnvelope, error) {
	elements, err := SplitTopLevelArray(raw)
	if err != nil {
		return nil, err
	}
	return parseEnvelopeElements(elements)
}

func parseEnvelopeElements(elements [][]byte) ([]*MessageEnvelope, error) {
	envs := make([]*MessageEnvelope, len(elements))
	if len(elements) < parseParallelThreshold {
		for i, elem := range elements {
			env, err := ParseEnvelope(elem)
			if err != nil {
				return nil, fmt.Errorf("envelope at index %d: %w", i, err)
			}
			envs[i] = env
		}
		return envs, nil
	}

	workers := pool.Default.Workers()
	if workers > parseMaxWorkers {
		workers = parseMaxWorkers
	}
	chunk := (len(elements) + workers - 1) / workers
	parseErrs := make([]error, len(elements))

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		lo := w * chunk
		if lo >= len(elements) {
			break
		}
		hi := lo + chunk
		if hi > len(elements) {
			hi = len(elements)
		}
		wg.Add(1)
		// go.mod pins Go ≥1.22 semantics: lo/hi are per-iteration variables,
		// safe to capture in the submitted job.
		pool.Default.Submit(func() {
			defer wg.Done()
			for i := lo; i < hi; i++ {
				// Distinct result slots per index — no shared mutation on
				// the hot path. A failed element leaves envs[i] nil and its
				// error in parseErrs[i]; the post-wait scan below reports
				// the lowest failing index deterministically.
				env, err := ParseEnvelope(elements[i])
				if err != nil {
					parseErrs[i] = err
					continue
				}
				envs[i] = env
			}
		})
	}
	wg.Wait()

	for i, err := range parseErrs {
		if err != nil {
			return nil, fmt.Errorf("envelope at index %d: %w", i, err)
		}
	}
	return envs, nil
}

// MarshalEnvelopeArray serializes envelopes to a JSON array (the batch
// response shape) in a single owned buffer. Every element is marshaled
// directly into the growing buffer with sj.Marshal, which appends into the
// given buffer and may alias it (the buffer is only handed to the caller at
// the end), so the per-element pool buffer, the intermediate copy-out, and
// the join append of MarshalEnvelope are all gone. The output is byte
// identical to the per-element join; the buffer is pre-sized from the payload
// lengths plus a fixed envelope-boilerplate headroom, so marshaling does not
// reallocate for realistic envelopes (a longer boilerplate would only cost
// one growth, never correctness). The error return is kept for the
// MarshalEnvelopeArray contract and is always nil — sj.Marshal does not
// fail per element (the registry is built at init and panics at startup if
// broken, exactly like the single-response path).
func MarshalEnvelopeArray(envs []*MessageEnvelope) ([]byte, error) {
	if len(envs) == 0 {
		return []byte("[]"), nil
	}
	capacity := 2 // '[' and ']'
	for _, env := range envs {
		capacity += len(env.Payload) + 320
	}
	out := make([]byte, 0, capacity)
	out = append(out, '[')
	for i, env := range envs {
		if i > 0 {
			out = append(out, ',')
		}
		out = sj.Marshal(env, envelopeRegistry, out)
	}
	out = append(out, ']')
	return out, nil
}
