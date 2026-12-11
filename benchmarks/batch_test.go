package benchmarks

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	sdk "meshhub/sdk/go"
)

// quietPollWindow is the responder poll window for the latency scenarios in
// this file. The server clamps any window to its 25 s maximum, and a parked
// poller wakes instantly on mailbox handoff regardless of window size, so
// this keeps every responder parked between handoffs. A short window adds no
// delivery latency — the handoff wake is immediate either way — but it makes
// idle responders re-poll ~100×/s per instance: thousands of empty polls per
// second are emulated background load that would pollute exactly the
// per-call latency deltas these scenarios isolate. Timers belong to the
// protocol (the window bounds the server's 408), not to the measurement.
const quietPollWindow = 30 * time.Second

// This file measures what the batch form buys over the wire: the same total
// message volume delivered through individual SendRequest calls (one HTTP
// POST per message) vs SendRequestBatch calls (one HTTP POST per batch).
// Everything else is held constant — worker count, payload, responder
// topology — so the delta is the per-HTTP-call overhead the batch amortizes
// (connection reuse, request parsing, handler goroutine, routing/admission
// bookkeeping per call instead of per message).
//
// Metrics semantics per arm:
//   - rps    = completed HTTP calls per second (the amortized unit)
//   - ok_rps = messages per second (the comparable unit across arms)
//   - latency percentiles are per HTTP call: for the batch arm one call
//     carries batchSize messages, so its latency covers the whole batch.

// batchLoopOpts configures runBatchLoop; it mirrors loopOpts with a fixed
// batch size and a batch-count bound instead of a per-message run count.
type batchLoopOpts struct {
	SourceService      string
	DestinationService string
	Method             string
	Workers            int
	BatchesPerWorker   int
	// Duration bounds the run; BatchesPerWorker=0 means time-bounded
	// (mirrors loopOpts.Duration).
	BatchSize int
	// CallTimeout, when > 0, bounds calls with a context deadline. Every load
	// scenario leaves it zero and runs on a plain context.Background(); only
	// the fault-injection scenarios that measure caller abandonment set it.
	CallTimeout time.Duration
	Duration    time.Duration
	// Destinations, when non-empty, spreads one batch across distinct
	// destination services: envelope j goes to Destinations[(workerID+j)%len]
	// instead of DestinationService (fan-out scenarios — each leg is drained
	// by an independent service poll loop; the workerID phase keeps many
	// workers' batches spread over the whole set).
	Destinations []string
}

// runBatchLoop is the batch-side counterpart of runClosedLoop: each worker
// sends BatchesPerWorker batches of BatchSize envelopes and records per-call
// latency. Outcome counters follow callOutcome: ok counts messages,
// latencies counts calls.
func runBatchLoop(t *testing.T, c *sdk.Client, o batchLoopOpts) []callOutcome {
	t.Helper()
	if o.Workers <= 0 || o.BatchSize <= 0 {
		t.Fatalf("workers and batchSize must be > 0")
	}
	if o.Duration <= 0 && o.BatchesPerWorker <= 0 {
		t.Fatalf("either Duration or BatchesPerWorker must be set")
	}

	// Batches are fully pre-built before any worker starts: a per-worker pool
	// of ready batches, every envelope carrying a pre-assigned unique
	// MessageID, its phase-rotated destination (iteration-invariant) and one
	// fixed timestamp. The measured loop below contains no generation of any
	// kind — it only picks the next batch from the pool and sends it. Pool
	// cycling is safe: each worker is strictly sequential (one batch in
	// flight), the hub removes pending entries when requests complete or
	// fail, and MessageID bases are reserved atomically so concurrently
	// running loops never collide. Within a batch the BatchSize MessageIDs
	// are distinct (the SDK and the hub both key pending by MessageID).
	const poolBatches = 8
	runTS := time.Now().Unix()
	pools := make([][][]*sdk.MessageEnvelope, o.Workers)
	for w := 0; w < o.Workers; w++ {
		base := benchIDSeq.Add(int64(poolBatches * o.BatchSize))
		pools[w] = make([][]*sdk.MessageEnvelope, poolBatches)
		for k := 0; k < poolBatches; k++ {
			batch := make([]*sdk.MessageEnvelope, o.BatchSize)
			for j := 0; j < o.BatchSize; j++ {
				dest := o.DestinationService
				if len(o.Destinations) > 0 {
					// Phase-rotate by worker so simultaneous batches from
					// many workers spread over the whole destination set
					// instead of all storming the same first services —
					// at high worker counts that concentration would
					// measure the pattern, not the hub's capacity.
					dest = o.Destinations[(w+j)%len(o.Destinations)]
				}
				batch[j] = &sdk.MessageEnvelope{
					MessageID:   fmt.Sprintf("mhbench-%d-%d", base+int64(k*o.BatchSize+j), w),
					Source:      o.SourceService,
					Destination: dest,
					Method:      o.Method,
					Type:        sdk.TypeRequest,
					Payload:     benchPayload,
					TraceID:     fmt.Sprintf("mhbench-trace-%d", w),
					Timestamp:   runTS,
				}
			}
			pools[w][k] = batch
		}
	}

	outcomes := make([]callOutcome, o.Workers)
	var wg sync.WaitGroup
	for w := 0; w < o.Workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			out := &outcomes[workerID]
			out.errCodes = make(map[string]int)

			// Plain context, no deadlines (mirrors runClosedLoop): CallTimeout
			// is set only by fault-injection scenarios measuring abandonment.
			ctx := context.Background()
			if o.CallTimeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, o.CallTimeout)
				defer cancel()
			}

			pool := pools[workerID]
			n := 0
			deadline := time.Now().Add(o.Duration)
			for {
				if o.Duration > 0 {
					if !time.Now().Before(deadline) {
						return
					}
				} else if n >= o.BatchesPerWorker {
					return
				}
				// Increment before any continue path below so the bounded
				// form always terminates.
				n++
				start := time.Now()
				resps, err := c.SendRequestBatch(ctx, pool[(n-1)&(poolBatches-1)])
				latency := time.Since(start)
				if err != nil {
					out.errCodes[classifyError(err)]++
					out.failLatencies = append(out.failLatencies, latency)
					continue
				}
				out.latencies = append(out.latencies, latency)
				out.ok += len(resps)
				if len(resps) != o.BatchSize {
					out.mismatch++
					continue
				}
				// Echo verification without the []byte→string copies:
				// bytes.Equal compares in place, allocation-free.
				for _, resp := range resps {
					if !bytes.Equal(resp.Payload, benchPayload) {
						out.mismatch++
					}
				}
			}
		}(w)
	}
	wg.Wait()
	return outcomes
}

// TestTransport_Batch_Amortization delivers a fixed total message volume
// (batchTotalMessages) through the real HTTP stack, first as individual
// SendRequest calls and then as SendRequestBatch calls at growing batch
// sizes. The batch-size curve is the point of the test; the destination
// topology must simply not distort it. Under mailbox(1) the busiest arm
// (4 workers x B=32 = 128 concurrent legs to one service) needs round-robin
// to spread the legs over enough distinct mailboxes: 80 instances average
// 1.6 legs each, and an instance sustains a second handoff once its parked
// poller has taken the first (microseconds), so busy rejections stay out of
// the measurement and the comparison isolates caller/hub per-call overhead.
func TestTransport_Batch_Amortization(t *testing.T) {
	requireBenchEnv(t)

	const (
		workers            = 4
		batchTotalMessages = 1024
		respInstances      = 80
	)

	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	for i := 0; i < respInstances; i++ {
		registerHealthy(t, c, "svc-bench-batch-resp", fmt.Sprintf("inst-%d", i), "echo")
	}
	for i := 0; i < respInstances; i++ {
		startResponder(t, c, responderOpts{
			ServiceID:  "svc-bench-batch-resp",
			InstanceID: fmt.Sprintf("inst-%d", i),
			Window:     quietPollWindow,
			AutoStart:  true,
		})
	}

	// Baseline arm: one HTTP POST per message.
	cpuBefore := cpuSeconds()
	memBefore := readMem()
	start := time.Now()
	outA := runClosedLoop(t, c, loopOpts{
		SourceService:      "svc-bench-batch-caller",
		DestinationService: "svc-bench-batch-resp",
		Method:             "echo",
		Workers:            workers,
		RunsPerWorker:      batchTotalMessages / workers,
	})
	elapsedA := time.Since(start)
	mA := mergeOutcomes(outA)
	logMerged(t, "batch_vs_individual_individual", mA, elapsedA)
	logMemDelta(t, "batch_vs_individual_individual", cpuBefore, cpuSeconds(), memBefore, readMem(), elapsedA)
	if mA.mismatch != 0 {
		t.Errorf("individual arm: payload echo mismatches: %d", mA.mismatch)
	}
	// destination_busy is tolerated up to 1% of calls and logged exactly:
	// round-robin drift can land two calls on one mailbox within microseconds
	// even at 80 instances / 4 callers. Any other error is fatal.
	for code, n := range mA.errCodes {
		if code != "503:destination_busy" {
			t.Errorf("individual arm: unexpected error %s: %d", code, n)
		}
	}
	if busy := mA.errCodes["503:destination_busy"]; busy > 0 {
		rate := 100 * float64(busy) / float64(max(mA.completed, 1))
		t.Logf("BENCH|batch_vs_individual_individual|busy_rejected=%d|busy_rate=%.3f%%", busy, rate)
		if rate > 1 {
			t.Errorf("individual arm: destination_busy rate %.3f%% exceeds 1%% (%d rejections)", rate, busy)
		}
	}

	// Batch arms: one HTTP POST per batchSize messages, same total volume.
	for _, batchSize := range []int{2, 4, 8, 16, 32} {
		label := fmt.Sprintf("batch_vs_individual_batch%d", batchSize)
		cpuBefore := cpuSeconds()
		memBefore := readMem()
		start := time.Now()
		outB := runBatchLoop(t, c, batchLoopOpts{
			SourceService:      "svc-bench-batch-caller",
			DestinationService: "svc-bench-batch-resp",
			Method:             "echo",
			Workers:            workers,
			BatchesPerWorker:   batchTotalMessages / workers / batchSize,
			BatchSize:          batchSize,
		})
		elapsedB := time.Since(start)
		mB := mergeOutcomes(outB)
		logMerged(t, label, mB, elapsedB)
		logMemDelta(t, label, cpuBefore, cpuSeconds(), memBefore, readMem(), elapsedB)
		t.Logf("BENCH|%s|http_calls=%d|messages=%d", label, mB.completed, mB.ok)
		if mB.mismatch != 0 {
			t.Errorf("batch%d arm: order/echo mismatches: %d", batchSize, mB.mismatch)
		}
		// Same busy tolerance as the individual arm. One busy leg fails the
		// whole all-or-nothing batch call, so failed batches (= busy call
		// errors) and the messages they cost are logged exactly; at batch32
		// a single lost batch is 3.1% of the arm's messages — disclosed in
		// docs/07, not hidden.
		for code, n := range mB.errCodes {
			if code != "503:destination_busy" {
				t.Errorf("batch%d arm: unexpected error %s: %d", batchSize, code, n)
			}
		}
		if busyCalls := mB.errCodes["503:destination_busy"]; busyCalls > 0 {
			rate := 100 * float64(busyCalls) / float64(max(mB.completed+busyCalls, 1))
			t.Logf("BENCH|batch_vs_individual_batch%d|busy_calls=%d|busy_call_rate=%.3f%%|messages_lost=%d",
				batchSize, busyCalls, rate, busyCalls*batchSize)
			if rate > 5 {
				t.Errorf("batch%d arm: destination_busy call rate %.3f%% exceeds 5%% (%d failed batches)",
					batchSize, rate, busyCalls)
			}
		}
	}

	t.Logf("BENCH|batch_vs_individual|volume|messages_per_arm=%d|workers=%d|http_calls_individual=%d|http_calls_batch2=%d|http_calls_batch32=%d",
		batchTotalMessages, workers, batchTotalMessages, batchTotalMessages/2, batchTotalMessages/32)
}

// TestTransport_Batch_FanOutServices measures the production fan-out shape:
// K distinct destination services, each drained by its own independent poll
// loop, and a batch carrying exactly one envelope per service. The legs do
// not intersect: the hub hands off to K separate destination mailboxes and
// every SendRequest waiter blocks independently, so a batch of K completes
// in about one round-trip (max leg), while a closed-loop individual caller
// pays K sequential round-trips for the same volume. This is the topology
// where batching parallelizes the destination side itself, not just
// amortizes the caller→hub HTTP leg (contrast with
// TestTransport_Batch_Amortization, where every message goes to one
// service's instances).
func TestTransport_Batch_FanOutServices(t *testing.T) {
	requireBenchEnv(t)

	const (
		workers            = 8
		batchTotalMessages = 1024
		numServices        = 16
		// 8x over-provisioning: the 8 concurrent legs a batch delivers to one
		// service (8 workers, one envelope per service) spread across 64
		// instances. At 1x (8 instances) the all-or-nothing batch arm is
		// hypersensitive to round-robin drift — one destination_busy leg fails
		// the whole 16-leg batch (measured 49 failed batches ≈ 4.8% of legs).
		// At 4x the drift share is over-dispersed (measured 0.7-2.5% across
		// runs — synchronized fan-out waves plus scheduler starvation make
		// bursty cascades); 8x halves the per-instance landing rate. This is
		// the suite's most drift-sensitive scenario: simultaneous fan-out
		// waves plus all-or-nothing amplification of any single leg.
		instancesPerSvc = 64
		// Quiet long-poll (see quietPollWindow): 1024 parked pollers cost ~40
		// idle polls/s total instead of the ~4k a 250 ms window produced; a
		// parked poller wakes instantly on mailbox handoff regardless of the
		// window, so delivery latency is unaffected.
		window = quietPollWindow
	)

	services := make([]string, numServices)
	for i := range services {
		services[i] = fmt.Sprintf("svc-fanout-%d", i)
	}

	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	// Every service runs its own independent poll loops. Under mailbox(1) the
	// 8 concurrent legs a batch delivers to one service (8 workers, one
	// envelope per service) must round-robin across distinct instances; 4x
	// over-provisioning (32 instances) keeps drift-induced destination_busy at
	// zero so the all-or-nothing batch arm is not failed by a single leg.
	for _, svc := range services {
		for inst := 0; inst < instancesPerSvc; inst++ {
			registerHealthy(t, c, svc, fmt.Sprintf("inst-%d", inst), "echo")
			startResponder(t, c, responderOpts{
				ServiceID:  svc,
				InstanceID: fmt.Sprintf("inst-%d", inst),
				Window:     window,
				AutoStart:  true,
			})
		}
	}

	// Arm A: individual requests, rotated across the K services so every
	// worker's calls spread over all poll loops.
	cpuBefore := cpuSeconds()
	memBefore := readMem()
	start := time.Now()
	outA := runClosedLoop(t, c, loopOpts{
		SourceService: "svc-fanout-caller",
		Method:        "echo",
		Workers:       workers,
		RunsPerWorker: batchTotalMessages / workers,
		DestinationFor: func(workerID, callIndex int) string {
			return services[callIndex%numServices]
		},
	})
	elapsedA := time.Since(start)
	mA := mergeOutcomes(outA)
	logMerged(t, "batch_fanout_individual", mA, elapsedA)
	logMemDelta(t, "batch_fanout_individual", cpuBefore, cpuSeconds(), memBefore, readMem(), elapsedA)
	if mA.mismatch != 0 {
		t.Errorf("individual arm: payload echo mismatches: %d", mA.mismatch)
	}
	if len(mA.errCodes) > 0 {
		t.Errorf("individual arm: unexpected errors: %v", mA.errCodes)
	}

	// Arm B: batches of K, one envelope per service — every leg independent.
	label := fmt.Sprintf("batch_fanout_batch%d", numServices)
	cpuBefore = cpuSeconds()
	memBefore = readMem()
	start = time.Now()
	outB := runBatchLoop(t, c, batchLoopOpts{
		SourceService:    "svc-fanout-caller",
		Method:           "echo",
		Workers:          workers,
		BatchesPerWorker: batchTotalMessages / workers / numServices,
		BatchSize:        numServices,
		Destinations:     services,
	})
	elapsedB := time.Since(start)
	mB := mergeOutcomes(outB)
	logMerged(t, label, mB, elapsedB)
	logMemDelta(t, label, cpuBefore, cpuSeconds(), memBefore, readMem(), elapsedB)
	t.Logf("BENCH|%s|http_calls=%d|messages=%d", label, mB.completed, mB.ok)
	if mB.mismatch != 0 {
		t.Errorf("fanout batch arm: order/echo mismatches: %d", mB.mismatch)
	}
	// All-or-nothing amplification: one destination_busy leg fails its whole
	// 16-leg batch. The residual drift share is documented, not hidden:
	// tolerate up to 3% of legs — above the observed tail at 8x provisioning
	// (4x measured 0.7-2.5%, over-dispersed), below the 1x-provisioning
	// regression signal (≥4.8%). Any other error code is fatal.
	busyLegs := mB.errCodes["503:destination_busy"]
	for code, n := range mB.errCodes {
		if code != "503:destination_busy" {
			t.Errorf("fanout batch arm: unexpected error %s: %d", code, n)
		}
	}
	if busyLegs > batchTotalMessages*3/100 {
		t.Errorf("fanout batch arm: destination_busy legs = %d, want <= 3%% of %d (provisioning regression?)", busyLegs, batchTotalMessages)
	}
	failedBatches := (batchTotalMessages - mB.ok) / numServices
	t.Logf("BENCH|%s|busy_legs=%d|busy_rate=%.3f%%|failed_batches=%d|ok_messages=%d",
		label, busyLegs, 100*float64(busyLegs)/batchTotalMessages, failedBatches, mB.ok)

	t.Logf("BENCH|batch_fanout|summary|messages_per_arm=%d|services=%d|workers=%d|speedup_msgs_per_sec=%.2f",
		batchTotalMessages, numServices, workers,
		float64(mB.ok)/elapsedB.Seconds()/(float64(mA.ok)/elapsedA.Seconds()))
}

// TestTransport_Batch_SingleCallerSequential is the crudest form of the
// batch question, with no concurrency anywhere: ONE caller sends the same
// total volume twice — first as individual SendRequest calls strictly one at
// a time (each blocks until its response, so N messages = N sequential round
// trips), then as SendRequestBatch calls of 4 envelopes spread across 4
// distinct services (one HTTP call per batch; the 4 legs fan out in
// parallel, collapsing four sequential round trips into roughly one plus
// fan-out overhead). The ratio is exactly "N sequential requests vs N/4
// requests with 4 parallel tasks each" — the comparison the multi-worker
// scenarios blend with caller-side concurrency.
//
// Measured sensitivity: absolute batch latency on an otherwise-idle hub
// (only these 4 poll loops running) runs ~2x higher than under steady
// background poll load — contrast TestTransport_Batch_FanOutLatencyScaling,
// which runs the same shape against 16 poll loops and measures ~155 µs per
// batch of 4 vs ~300 µs here. The mechanism is not pinned down (the extra
// pollers touch none of the target services' state); the sequential-vs-
// parallel ratio is the measured quantity in both configurations, and the
// ratio here is the conservative end.
func TestTransport_Batch_SingleCallerSequential(t *testing.T) {
	requireBenchEnv(t)

	const (
		totalMessages = 256
		batchSize     = 4
	)

	services := make([]string, batchSize)
	for i := range services {
		services[i] = fmt.Sprintf("svc-singlecall-%d", i)
	}

	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)
	for _, svc := range services {
		registerHealthy(t, c, svc, "inst-0", "echo")
		startResponder(t, c, responderOpts{
			ServiceID:  svc,
			InstanceID: "inst-0",
			Window:     quietPollWindow,
			AutoStart:  true,
		})
	}

	// Warmup: one throwaway request so neither arm is charged connection
	// setup — the ratio is the measurement, and a cold start would bias
	// the shorter arm.
	runClosedLoop(t, c, loopOpts{
		SourceService:      "svc-singlecall-caller",
		DestinationService: services[0],
		Method:             "echo",
		Workers:            1,
		RunsPerWorker:      1,
	})

	// Arm A: individual requests, one caller, strictly sequential — each
	// call waits for its response before the next starts.
	start := time.Now()
	outA := runClosedLoop(t, c, loopOpts{
		SourceService: "svc-singlecall-caller",
		Method:        "echo",
		Workers:       1,
		RunsPerWorker: totalMessages,
		DestinationFor: func(workerID, callIndex int) string {
			return services[callIndex%batchSize]
		},
	})
	elapsedA := time.Since(start)
	mA := mergeOutcomes(outA)
	logMerged(t, "single_caller_individual", mA, elapsedA)
	t.Logf("BENCH|single_caller_individual|messages=%d|total=%s|us_per_message=%.1f",
		mA.ok, elapsedA.Round(time.Microsecond), float64(elapsedA.Microseconds())/float64(mA.ok))
	if mA.mismatch != 0 {
		t.Errorf("individual arm: payload echo mismatches: %d", mA.mismatch)
	}
	if len(mA.errCodes) > 0 {
		t.Errorf("individual arm: unexpected errors: %v", mA.errCodes)
	}

	// Arm B: the same volume as batches of 4 — same single caller, batches
	// strictly sequential, every batch's legs to distinct services parallel.
	start = time.Now()
	outB := runBatchLoop(t, c, batchLoopOpts{
		SourceService:    "svc-singlecall-caller",
		Method:           "echo",
		Workers:          1,
		BatchesPerWorker: totalMessages / batchSize,
		BatchSize:        batchSize,
		Destinations:     services,
	})
	elapsedB := time.Since(start)
	mB := mergeOutcomes(outB)
	logMerged(t, "single_caller_batch4", mB, elapsedB)
	t.Logf("BENCH|single_caller_batch4|messages=%d|total=%s|us_per_message=%.1f",
		mB.ok, elapsedB.Round(time.Microsecond), float64(elapsedB.Microseconds())/float64(mB.ok))
	if mB.mismatch != 0 {
		t.Errorf("batch arm: order/echo mismatches: %d", mB.mismatch)
	}
	if len(mB.errCodes) > 0 {
		t.Errorf("batch arm: unexpected errors: %v", mB.errCodes)
	}

	t.Logf("BENCH|single_caller|summary|messages=%d|individual=%s|batch4=%s|us_per_msg_individual=%.1f|us_per_msg_batch4=%.1f|speedup=%.2fx",
		totalMessages, elapsedA.Round(time.Millisecond), elapsedB.Round(time.Millisecond),
		float64(elapsedA.Microseconds())/totalMessages, float64(elapsedB.Microseconds())/totalMessages,
		elapsedA.Seconds()/elapsedB.Seconds())
}

// logPerMessage emits the latency percentiles per message: a batch call's
// measured wall time attributed across the B messages it carried (B is
// constant within an arm, so percentiles scale linearly: pX(T/B) = pX(T)/B).
// Measured wall time, not an emulated sum.
func logPerMessage(t *testing.T, label string, m mergedStats, batchSize int) {
	t.Helper()
	div := float64(batchSize)
	t.Logf("BENCH|%s|per_message|p50=%.1fµs|p95=%.1fµs|p99=%.1fµs",
		label,
		float64(percentile(m.latencies, 0.50))/div/1000,
		float64(percentile(m.latencies, 0.95))/div/1000,
		float64(percentile(m.latencies, 0.99))/div/1000)
}

// TestTransport_Batch_CapacityLadder measures what the delivery path can
// actually absorb — its capacity — not what a chosen number of callers can
// generate. Offered load is closed-loop concurrency: the ladder drives the
// same topology with W = 16..256 workers until each arm's delivered rate
// plateaus and mailbox(1) busy rejections take the excess (the sweep's
// convention: busy is data, not failure). Every point runs all three arms —
// individual, batch of 4, batch of 16 — time-bounded at 3 s so each arm
// pushes at its own maximum rate. Where an arm's ok msg/s stops rising with
// W is that arm's measured capacity under this topology; whether batching
// raises the ceiling or only shifts where the latency is paid is answered at
// saturation, not at a chosen worker count.
//
// Topology: 16 services × 100 instances (the registry's hard per-service
// cap), quiet poll window, one hub shared by every point. The hub, the
// callers and the 1,600 responders run in one process — cpu_cores_equiv per
// arm is process-wide and is logged so each plateau can be read against the
// CPU the configuration actually engaged. Non-busy errors and payload
// mismatches are fatal at every point.
func TestTransport_Batch_CapacityLadder(t *testing.T) {
	requireBenchEnv(t)

	const (
		numServices     = 16
		instancesPerSvc = 100 // registry hard cap per service
		window          = quietPollWindow
		pointDuration   = 3 * time.Second
	)
	workerLadder := []int{16, 32, 64, 128, 256}

	services := make([]string, numServices)
	for i := range services {
		services[i] = fmt.Sprintf("svc-ladder-%d", i)
	}

	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)
	for _, svc := range services {
		for inst := 0; inst < instancesPerSvc; inst++ {
			registerHealthy(t, c, svc, fmt.Sprintf("inst-%d", inst), "echo")
			startResponder(t, c, responderOpts{
				ServiceID:  svc,
				InstanceID: fmt.Sprintf("inst-%d", inst),
				Window:     window,
				AutoStart:  true,
			})
		}
	}

	// Warmup: one request so the first point is not charged connection setup.
	runClosedLoop(t, c, loopOpts{
		SourceService:      "svc-ladder-caller",
		DestinationService: services[0],
		Method:             "echo",
		Workers:            1,
		RunsPerWorker:      1,
	})

	// checkArm enforces correctness at any offered load: zero payload
	// mismatches, zero non-busy errors. Busy rejections are mailbox(1)'s
	// overload signal and are logged as data with their exact rate.
	checkArm := func(label string, m mergedStats) {
		t.Helper()
		if m.mismatch != 0 {
			t.Errorf("%s: payload echo mismatches: %d", label, m.mismatch)
		}
		busy := m.errCodes["503:destination_busy"]
		for code, n := range m.errCodes {
			if code != "503:destination_busy" {
				t.Errorf("%s: unexpected error %s: %d", label, code, n)
			}
		}
		t.Logf("BENCH|%s|busy_calls=%d|busy_rate=%.2f%%|ok_messages=%d",
			label, busy, 100*float64(busy)/float64(max(m.completed, 1)), m.ok)
	}

	for _, w := range workerLadder {
		// Arm 1: individual — each worker strictly sequential; destinations
		// rotate by workerID so the opening wave spreads over all services.
		label := fmt.Sprintf("capacity_w%d_individual", w)
		cpuBefore := cpuSeconds()
		memBefore := readMem()
		start := time.Now()
		outA := runClosedLoop(t, c, loopOpts{
			SourceService: "svc-ladder-caller",
			Method:        "echo",
			Workers:       w,
			Duration:      pointDuration,
			DestinationFor: func(workerID, callIndex int) string {
				return services[(workerID+callIndex)%numServices]
			},
		})
		elapsedA := time.Since(start)
		mA := mergeOutcomes(outA)
		logMerged(t, label, mA, elapsedA)
		logPerMessage(t, label, mA, 1)
		logMemDelta(t, label, cpuBefore, cpuSeconds(), memBefore, readMem(), elapsedA)
		checkArm(label, mA)

		// Arm 2: batch of 4 — legs to distinct services, phase-rotated per
		// worker across the whole service set.
		label = fmt.Sprintf("capacity_w%d_batch4", w)
		cpuBefore = cpuSeconds()
		memBefore = readMem()
		start = time.Now()
		outB := runBatchLoop(t, c, batchLoopOpts{
			SourceService: "svc-ladder-caller",
			Method:        "echo",
			Workers:       w,
			Duration:      pointDuration,
			BatchSize:     4,
			Destinations:  services,
		})
		elapsedB := time.Since(start)
		mB := mergeOutcomes(outB)
		logMerged(t, label, mB, elapsedB)
		logPerMessage(t, label, mB, 4)
		logMemDelta(t, label, cpuBefore, cpuSeconds(), memBefore, readMem(), elapsedB)
		checkArm(label, mB)

		// Arm 3: batch of 16 — one envelope per service.
		label = fmt.Sprintf("capacity_w%d_batch16", w)
		cpuBefore = cpuSeconds()
		memBefore = readMem()
		start = time.Now()
		outC := runBatchLoop(t, c, batchLoopOpts{
			SourceService: "svc-ladder-caller",
			Method:        "echo",
			Workers:       w,
			Duration:      pointDuration,
			BatchSize:     16,
			Destinations:  services,
		})
		elapsedC := time.Since(start)
		mC := mergeOutcomes(outC)
		logMerged(t, label, mC, elapsedC)
		logPerMessage(t, label, mC, 16)
		logMemDelta(t, label, cpuBefore, cpuSeconds(), memBefore, readMem(), elapsedC)
		checkArm(label, mC)

		t.Logf("BENCH|capacity|summary|w=%d|individual_msg_s=%.0f|batch4_msg_s=%.0f|batch16_msg_s=%.0f|individual_busy=%.1f%%|batch4_busy=%.1f%%|batch16_busy=%.1f%%",
			w,
			float64(mA.ok)/elapsedA.Seconds(), float64(mB.ok)/elapsedB.Seconds(), float64(mC.ok)/elapsedC.Seconds(),
			100*float64(mA.errCodes["503:destination_busy"])/float64(max(mA.completed, 1)),
			100*float64(mB.errCodes["503:destination_busy"])/float64(max(mB.completed, 1)),
			100*float64(mC.errCodes["503:destination_busy"])/float64(max(mC.completed, 1)))
	}
}

// TestTransport_Batch_FanOutLatencyScaling answers "do the legs to distinct
// services intersect?": a single closed-loop worker (batches never overlap,
// so no destination ever queues) sends batches of B envelopes, one per each
// of B distinct services, for B = 1..16, and reports per-call latency.
// Parallel legs keep latency near the single-leg round trip (sublinear,
// ~max of B); a serialization stopper would make it grow ~linearly (~B×).
func TestTransport_Batch_FanOutLatencyScaling(t *testing.T) {
	requireBenchEnv(t)

	const numServices = 16
	services := make([]string, numServices)
	for i := range services {
		services[i] = fmt.Sprintf("svc-fanscale-%d", i)
	}

	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)
	for _, svc := range services {
		registerHealthy(t, c, svc, "inst-0", "echo")
		startResponder(t, c, responderOpts{
			ServiceID:  svc,
			InstanceID: "inst-0",
			Window:     quietPollWindow,
			AutoStart:  true,
		})
	}

	for _, b := range []int{1, 2, 4, 8, 16} {
		out := runBatchLoop(t, c, batchLoopOpts{
			SourceService:    "svc-fanscale-caller",
			Method:           "echo",
			Workers:          1,
			BatchesPerWorker: 256,
			BatchSize:        b,
			Destinations:     services[:b],
		})
		m := mergeOutcomes(out)
		label := fmt.Sprintf("batch_fanscale_b%d", b)
		p50 := percentile(m.latencies, 0.50)
		t.Logf("BENCH|%s|calls=%d|p50=%s|p95=%s|p99=%s|us_per_message=%.1f",
			label, m.completed, p50, percentile(m.latencies, 0.95),
			percentile(m.latencies, 0.99), float64(p50.Microseconds())/float64(b))
		if m.mismatch != 0 {
			t.Errorf("b%d: order/echo mismatches: %d", b, m.mismatch)
		}
		if len(m.errCodes) > 0 {
			t.Errorf("b%d: unexpected errors: %v", b, m.errCodes)
		}
	}
}
