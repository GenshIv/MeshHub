package benchmarks

import (
	"fmt"
	"os"
	"testing"
	"time"
)

// gcFloor is a retained allocation that keeps every config's live heap in the
// same GC regime. With GOGC=100 a config whose live heap stays ~1 MB (no
// processor ring) falls into GC thrashing — measured 3560 GC cycles per 5 s
// window vs 1427 for cfg3, whose processor ring buffers raise the live-heap
// floor — and the thrashing dominates the few-percent logging deltas the A/B
// isolates (the faster-GC-regime config measured ~2x the throughput of the
// thrashing one with identical hot-path work). The floor puts all three
// configs in the same regime; it is re-assigned per config so no config
// inherits another's heap.
var gcFloor []byte

// TestObsCost_LoggingAB measures the price of logging and the observability
// sink by running the same closed-loop workload (8 callers, 5 s, 32 responder
// instances with 25 ms poll windows) under three configurations:
//
//	cfg1 — logger to io.Discard, no processor (transport/core baseline);
//	cfg2 — logger to /dev/null, no processor (adds the per-record SilentJSON
//	        marshal + write-syscall cost under the logger's global mutex);
//	cfg3 — logger to /dev/null + processor attached as sink + processor in
//	        the server config: exactly the wiring cmd/meshhub/main.go
//	        installs (adds the drop-oldest handoff and the drain goroutine's
//	        Processor.Add cost).
//
// Every request/response cycle emits ~3 log records (http.request,
// http.poll, http.response), so the delta between cfg1 and cfg2 is the
// logging price on the hot path, and cfg2 → cfg3 is the observability price.
// Production typically writes to stderr (a terminal or a pipe); /dev/null is
// the cheapest realistic sink and bounds the cost from below.
//
// Each config runs a short warmup load before its measured window: the three
// configs share one test process, and a cold runtime (heap still in its growth
// phase, scheduler threads ramping up) makes the first config measure up to
// ~2.3x lower throughput with identical hot-path work — an artifact that
// would dwarf the effects being compared and invert the cfg2 → cfg3 reading.
func TestObsCost_LoggingAB(t *testing.T) {
	devNull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("open %s: %v", os.DevNull, err)
	}
	defer devNull.Close()

	type config struct {
		label string
		opts  harnessOpts
	}
	configs := []config{
		{label: "obs_cost_cfg1_discard_nosink", opts: harnessOpts{}},
		{label: "obs_cost_cfg2_devnull_nosink", opts: harnessOpts{LogWriter: devNull}},
		{label: "obs_cost_cfg3_devnull_sink", opts: harnessOpts{LogWriter: devNull, WithProcessor: true}},
	}

	const runDuration = 5 * time.Second
	for _, cfg := range configs {
		t.Run(cfg.label, func(t *testing.T) {
			h := startHarness(t, cfg.opts)
			c := newClient(t, h.url)

			// mailbox(1): 8 concurrent callers are paired with 32 destination
			// instances (4x over-provisioning). At 1x provisioning round-robin
			// drift produces sporadic destination_busy (measured 0.2-8%; 4x
			// measures zero — see TestTransport_MultiInstance_Routing), which
			// would pollute the logging-cost A/B with rejection noise.
			const respInstances = 32
			var responders []*responder
			for i := 0; i < respInstances; i++ {
				instanceID := fmt.Sprintf("inst-%d", i)
				registerHealthy(t, c, "svc-bench-obs-resp", instanceID, "echo")
				responders = append(responders, startResponder(t, c, responderOpts{
					ServiceID:  "svc-bench-obs-resp",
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

			// Warmup: bring the runtime (heap, scheduler, GC pacer, client
			// pools) to steady state so the measured window below is not
			// contaminated by cold-start costs.
			warm := runClosedLoop(t, c, loopOpts{
				SourceService:      "svc-bench-obs-warm-caller",
				DestinationService: "svc-bench-obs-resp",
				Method:             "echo",
				Workers:            8,
				Duration:           2 * time.Second,
			})
			if wm := mergeOutcomes(warm); wm.mismatch != 0 {
				t.Fatalf("warmup mismatches: %d", wm.mismatch)
			}

			// Put this config in the shared GC regime before measuring (see
			// gcFloor). Assigned after the warmup so the floor is already in
			// place when the measured window starts.
			gcFloor = make([]byte, 16<<20)

			cpuBefore := cpuSeconds()
			memBefore := readMem()
			start := time.Now()
			out := runClosedLoop(t, c, loopOpts{
				SourceService:      "svc-bench-obs-caller",
				DestinationService: "svc-bench-obs-resp",
				Method:             "echo",
				Workers:            8,
				Duration:           runDuration,
			})
			elapsed := time.Since(start)

			m := mergeOutcomes(out)
			logMerged(t, cfg.label, m, elapsed)
			logMemDelta(t, cfg.label, cpuBefore, cpuSeconds(), memBefore, readMem(), elapsed)
			if h.processor != nil {
				t.Logf("BENCH|%s|processor_retained=%d|processor_dropped=%d",
					cfg.label, h.processor.Len(), h.processor.Dropped())
			}
			// Busy tolerance 0.1% per config: measured sustained drift at 4x
			// is 0.0001-0.023%; see assertCleanRun for the contract.
			assertCleanRun(t, cfg.label, m, 0.001)
		})
	}
}
