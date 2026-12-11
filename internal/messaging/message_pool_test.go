package messaging

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
)

// poolSafetyRaw is a fixed envelope used by the pool-safety tests below.
const poolSafetyRaw = `{"message_id":"msg-pool-1","trace_id":"tr-pool-1","source":"svc-a","destination":"svc-b","type":"request","timestamp":1700000400,"payload":{"data":"pool-safety-payload-0123456789abcdef"}}`

// TestMarshalEnvelope_AliasGuard verifies that a previously returned result is
// not mutated by a later MarshalEnvelope call. This is the regression guard
// for scratch-buffer pooling: if MarshalEnvelope ever returned a slice that
// aliases a pooled/reused buffer, the earlier result would be corrupted by the
// next marshal.
func TestMarshalEnvelope_AliasGuard(t *testing.T) {
	env, err := ParseEnvelope([]byte(poolSafetyRaw))
	if err != nil {
		t.Fatalf("ParseEnvelope failed: %v", err)
	}
	want, err := env.MarshalEnvelope()
	if err != nil {
		t.Fatalf("MarshalEnvelope failed: %v", err)
	}
	wantCopy := append([]byte(nil), want...)

	first, err := env.MarshalEnvelope()
	if err != nil {
		t.Fatalf("MarshalEnvelope (first) failed: %v", err)
	}
	// Two more marshals that would overwrite `first` if it aliased a pooled
	// buffer; vary the payload size to force buffer reuse paths.
	for i := 0; i < 8; i++ {
		if _, err := env.MarshalEnvelope(); err != nil {
			t.Fatalf("MarshalEnvelope (extra) failed: %v", err)
		}
	}
	if !bytes.Equal(first, wantCopy) {
		t.Errorf("first result mutated by later marshals (len=%d): pooled buffer aliases the caller's slice", len(first))
	}
	if !bytes.Equal(want, wantCopy) {
		t.Errorf("baseline result mutated (len=%d)", len(want))
	}
}

// TestMarshalEnvelope_ConcurrentPoolSafety stresses MarshalEnvelope from many
// goroutines (run under -race) and verifies every result is byte-identical to
// the single-threaded output. Catches data races and cross-goroutine buffer
// aliasing in a pooled-scratch-buffer implementation.
func TestMarshalEnvelope_ConcurrentPoolSafety(t *testing.T) {
	env, err := ParseEnvelope([]byte(poolSafetyRaw))
	if err != nil {
		t.Fatalf("ParseEnvelope failed: %v", err)
	}
	want, err := env.MarshalEnvelope()
	if err != nil {
		t.Fatalf("MarshalEnvelope failed: %v", err)
	}
	wantCopy := append([]byte(nil), want...)

	const goroutines = 32
	const iterations = 500
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			// Keep the previous result alive across the next marshal: detects
			// aliasing even without a race report.
			var prev []byte
			for i := 0; i < iterations; i++ {
				got, err := env.MarshalEnvelope()
				if err != nil {
					errCh <- fmt.Errorf("g%d iter%d: %v", g, i, err)
					return
				}
				if !bytes.Equal(got, wantCopy) {
					errCh <- fmt.Errorf("g%d iter%d: result differs (len=%d)", g, i, len(got))
					return
				}
				if prev != nil && !bytes.Equal(prev, wantCopy) {
					errCh <- fmt.Errorf("g%d iter%d: previous result mutated by the next marshal (len=%d)", g, i, len(prev))
					return
				}
				prev = got
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	if err := <-errCh; err != nil {
		t.Error(err)
	}
}

// aliasDistinctA and aliasDistinctB are two envelopes with different payloads.
// The same-payload AliasGuard above cannot detect a pooled-buffer overwrite:
// the overwriting write is byte-identical, so the corruption is invisible.
// These feed TestMarshalEnvelope_AliasGuardDistinctPayloads.
const (
	aliasDistinctA = `{"message_id":"msg-distinct-A","trace_id":"tr-A","source":"svc-a","destination":"svc-b","type":"request","timestamp":1700000001,"payload":{"data":"AAAA-1111"}}`
	aliasDistinctB = `{"message_id":"msg-distinct-B","trace_id":"tr-B","source":"svc-c","destination":"svc-d","type":"request","timestamp":1700000002,"payload":{"data":"BBBB-2222222222-longer-payload"}}`
)

// TestMarshalEnvelope_AliasGuardDistinctPayloads is the regression guard that
// catches the "return an alias of the pooled buffer instead of a fresh copy"
// bug. It marshals envelope A and holds the result, then marshals a DIFFERENT
// envelope B many times. If MarshalEnvelope ever returned a slice aliasing a
// pooled/reused buffer, B's serialization would overwrite A's held result —
// which the same-payload AliasGuard cannot see. Verified to FAIL against a
// copy-out-removed (aliasing) implementation and PASS against the current one.
func TestMarshalEnvelope_AliasGuardDistinctPayloads(t *testing.T) {
	envA, err := ParseEnvelope([]byte(aliasDistinctA))
	if err != nil {
		t.Fatalf("ParseEnvelope A failed: %v", err)
	}
	envB, err := ParseEnvelope([]byte(aliasDistinctB))
	if err != nil {
		t.Fatalf("ParseEnvelope B failed: %v", err)
	}

	first, err := envA.MarshalEnvelope()
	if err != nil {
		t.Fatalf("MarshalEnvelope A failed: %v", err)
	}
	want := append([]byte(nil), first...)

	// Marshal a different envelope repeatedly; each call reuses a pooled
	// scratch buffer. If `first` aliases one of them it is overwritten.
	for i := 0; i < 16; i++ {
		if _, err := envB.MarshalEnvelope(); err != nil {
			t.Fatalf("MarshalEnvelope B (extra %d) failed: %v", i, err)
		}
	}

	if !bytes.Equal(first, want) {
		t.Errorf("CORRUPTION: held result for A overwritten by later B marshals; MarshalEnvelope returned an alias of a pooled buffer instead of a fresh copy")
		t.Errorf("  want: %s", want)
		t.Errorf("  got:  %s", first)
	}
	if !bytes.Contains(first, []byte("msg-distinct-A")) {
		t.Errorf("held result lost its own payload: %s", first)
	}
}
