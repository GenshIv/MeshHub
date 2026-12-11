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
func TestPerf_Sustained_AllocationsGC(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	// mailbox(1): 8 concurrent callers are paired with 32 destination
	// instances (4x over-provisioning). At 1x provisioning a sustained closed
	// loop is not perfectly collision-free: completion order diverges from
	// handoff order, so round-robin occasionally lands a re-sent request on an
	// instance whose mailbox has not been drained yet and the caller is
	// rejected destination_busy (measured 0.2-8% at 1x, ~0.005% at 2x, 0 at
	// 4x — see TestTransport_MultiInstance_Routing). 4x keeps the run
	// strictly zero-error so the latency/GC numbers are not polluted by
	// rejections.
	const respInstances = 32
	var responders []*responder
	for i := 0; i < respInstances; i++ {
		instanceID := fmt.Sprintf("inst-%d", i)
		registerHealthy(t, c, "svc-bench-sus-resp", instanceID, "echo")
		responders = append(responders, startResponder(t, c, responderOpts{
			ServiceID:  "svc-bench-sus-resp",
			InstanceID: instanceID,
			Window:     25 * time.Millisecond,
			AutoStart:  true,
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
	// Busy tolerance 0.1%: measured sustained drift at 4x is 0.0001-0.023%;
	// see assertCleanRun for the contract.
	assertCleanRun(t, "sustained_c8_15s", m, 0.001)
}

// TestPerf_DestinationBusy_Backpressure measures the request path's overload
// behavior under the direct-handoff model. A destination instance has a
// mailbox(1) (one outstanding request) and nothing polls it here, so a flood of
// callers is rejected immediately instead of buffered: exactly one caller wins
// the mailbox (and blocks until its deadline because no responder ever polls),
// the rest are rejected 503 destination_busy in microseconds. This replaces the
// old bounded-buffer test — queue_full (507) is unreachable from the request
// path now (requests never enqueue) and the /metrics queue depth stays at zero
// under a request flood.
func TestPerf_DestinationBusy_Backpressure(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	registerHealthy(t, c, "svc-bench-busy-resp", "inst-0", "echo")
	// No responder polls this instance: the one winning caller's request sits in
	// the mailbox for the whole flood, so every other caller is rejected busy.

	const callers = 1200
	cpuBefore := cpuSeconds()
	memBefore := readMem()
	start := time.Now()
	out := runClosedLoop(t, c, loopOpts{
		SourceService:      "svc-bench-busy-caller",
		DestinationService: "svc-bench-busy-resp",
		Method:             "echo",
		Workers:            callers,
		RunsPerWorker:      1,
		CallTimeout:        500 * time.Millisecond, // the single mailbox winner blocks this long
	})
	floodElapsed := time.Since(start)

	m := mergeOutcomes(out)
	logMerged(t, "destination_busy_flood", m, floodElapsed)
	busy := m.errCodes["503:destination_busy"]
	queueFull := m.errCodes["507:queue_full"]
	depth := scrapeQueueDepth(t, h.url)
	t.Logf("BENCH|destination_busy_flood|busy_rejected=%d|queue_full=%d|queue_depth_after_flood=%.0f|flood_elapsed=%s|callers=%d",
		busy, queueFull, depth, floodElapsed.Round(time.Millisecond), callers)
	logMemDelta(t, "destination_busy", cpuBefore, cpuSeconds(), memBefore, readMem(), floodElapsed)

	// Backpressure contract: the flood is rejected busy, not buffered. At most
	// one caller holds the mailbox; the rest are rejected destination_busy, and
	// queue_full (the old bounded-buffer code) is unreachable from this path.
	if busy < callers-10 {
		t.Errorf("destination_busy rejections = %d, want >= %d (mailbox(1) rejects all but the one winner)", busy, callers-10)
	}
	if queueFull != 0 {
		t.Errorf("queue_full rejections = %d, want 0 (queue_full is unreachable from the request path)", queueFull)
	}
}

// TestPerf_PollWriteTimeoutBoundary verifies the T-2 fix end to end: a poll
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
