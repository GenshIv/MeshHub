package benchmarks

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	sdk "meshhub/sdk/go"
)

// TestPerf_Sustained_AllocationsGC runs a sustained 15 s closed loop at
// concurrency 8 and reports throughput, latency percentiles, CPU time,
// allocation volume, GC cycle count and pause total, and heap/goroutine
// deltas — the raw material for the "allocations and GC" and "price of the
// hot path" sections of the benchmark report.
//
// Under the push model there is no per-destination backpressure: every
// request is pushed to its destination and answered, so the run is strictly
// zero-error and the latency/GC numbers are not polluted by rejections. The
// 32-instance provisioning is kept from the mailbox(1) era for comparability
// with the historical logs.
func TestPerf_Sustained_AllocationsGC(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	const respInstances = 32
	var responders []*responder
	for i := 0; i < respInstances; i++ {
		instanceID := fmt.Sprintf("inst-%d", i)
		responders = append(responders, startResponder(t, c, responderOpts{
			ServiceID:  "svc-bench-sus-resp",
			InstanceID: instanceID,
		}))
	}
	defer func() {
		for _, r := range responders {
			r.Stop()
		}
	}()

	const runDuration = 15 * time.Second
	cpuBefore := cpuSeconds()
	memBefore := readMem()
	start := time.Now()
	out := runClosedLoop(t, c, loopOpts{
		SourceService:      "svc-bench-sus-caller",
		DestinationService: "svc-bench-sus-resp",
		Method:             "echo",
		Workers:            8,
		Duration:           runDuration,
	})
	elapsed := time.Since(start)

	m := mergeOutcomes(out)
	logMerged(t, "sustained_c8_15s", m, elapsed)
	logMemDelta(t, "sustained_c8_15s", cpuBefore, cpuSeconds(), memBefore, readMem(), elapsed)
	assertCleanRun(t, "sustained_c8_15s", m)
}

// TestPerf_PollWriteTimeoutBoundary verifies the T-2 fix end to end on the
// event-poll path (the only polling left after the push transition): a poll
// window longer than the server WriteTimeout (default 30 s) is clamped by the
// handler to WriteTimeout − WriteTimeout/6 (25 s), so the 408 is always
// written to a live connection. It polls with a 35 s window using a 60 s
// client deadline and samples the server-side long-poll metrics (active
// gauge, timeout counter) every 5 s while the client waits.
//
// Pre-fix behavior (the audited defect, benchmark-report §5.9): the 35 s
// window outlived the 30 s write deadline, the 408 was written to a dead
// connection and lost, the client saw its own deadline/transport error, and
// net/http idempotently retried the GET (timeout_delta >= 2).
func TestPerf_PollWriteTimeoutBoundary(t *testing.T) {
	h := startHarness(t, harnessOpts{}) // default WriteTimeout = 30s
	c := newClient(t, h.url)

	registerHealthy(t, c, "svc-bench-wt-resp", "inst-0", "echo")

	const window = 35 * time.Second
	activeBefore := scrapeCounter(t, h.url, "meshhub_long_poll_requests_active")
	timeoutsBefore := scrapeCounter(t, h.url, "meshhub_long_poll_timeouts_total")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		_, err := c.Poll(ctx, "svc-bench-wt-resp", "inst-0", window)
		errCh <- err
	}()

	start := time.Now()
	var clientErr error
sampleLoop:
	for {
		select {
		case err := <-errCh:
			clientErr = err
			break sampleLoop
		case <-time.After(5 * time.Second):
			el := time.Since(start).Round(time.Second)
			active := scrapeCounter(t, h.url, "meshhub_long_poll_requests_active")
			timeouts := scrapeCounter(t, h.url, "meshhub_long_poll_timeouts_total")
			t.Logf("BENCH|poll_wt_sample|t=%s|active=%.0f|timeouts_total=%.0f", el, active, timeouts)
			if time.Since(start) > 62*time.Second {
				break sampleLoop
			}
		}
	}
	elapsed := time.Since(start)

	activeAfter := scrapeCounter(t, h.url, "meshhub_long_poll_requests_active")
	timeoutsAfter := scrapeCounter(t, h.url, "meshhub_long_poll_timeouts_total")

	if clientErr == nil {
		t.Logf("BENCH|poll_write_timeout_boundary|poll_succeeded_after=%s|window=%s|write_timeout=30s", elapsed.Round(100*time.Millisecond), window)
	} else {
		t.Logf("BENCH|poll_write_timeout_boundary|poll_error=%s|client_elapsed=%s|window=%s|write_timeout=30s",
			classifyError(clientErr), elapsed.Round(100*time.Millisecond), window)
	}
	t.Logf("BENCH|poll_write_timeout_boundary|active_before=%.0f|active_after=%.0f|timeouts_before=%.0f|timeouts_after=%.0f|timeout_delta=%.0f",
		activeBefore, activeAfter, timeoutsBefore, timeoutsAfter, timeoutsAfter-timeoutsBefore)

	// Verified post-fix behavior (T-2, 2026-12-06): the 35 s window is
	// clamped to 25 s, the client receives the server's clean 408 (an
	// *sdk.APIError, not a transport error or client deadline), and the
	// single invocation records exactly one long-poll timeout — no
	// idempotent-retry amplification.
	var apiErr *sdk.APIError
	if clientErr == nil {
		t.Errorf("poll unexpectedly succeeded; an empty queue with a clamped 25s window must answer 408")
	} else if !errors.As(clientErr, &apiErr) {
		t.Errorf("expected the server's 408 APIError from the clamped poll; got %v (client-side error means the response was lost — the T-2 defect is back)", classifyError(clientErr))
	} else if apiErr.StatusCode != 408 {
		t.Errorf("expected status 408; got %d:%s", apiErr.StatusCode, apiErr.Code)
	}
	if elapsed < 20*time.Second || elapsed > 30*time.Second {
		t.Errorf("poll returned after %s; expected the clamped 25s window (requested 35s, WriteTimeout 30s)", elapsed.Round(time.Second))
	}
	if delta := timeoutsAfter - timeoutsBefore; delta != 1 {
		t.Errorf("long-poll timeout counter delta = %.0f; expected exactly 1 (one clean 408; the pre-fix defect produced >= 2 via idempotent retry)", delta)
	}
}
