package benchmarks

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdk "meshhub/sdk/go"
)

// TestTransport_FullCycle_SinglePair drives the complete documented exchange
// over real HTTP: caller → POST /v1/messages/request → router → responder
// queue → GET /v1/messages/poll → POST /v1/messages/response → waiting
// caller. It establishes the correctness baseline (payload echoed byte-for-
// byte, zero mismatches) and the single-pair latency distribution.
func TestTransport_FullCycle_SinglePair(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	registerHealthy(t, c, "svc-bench-fc-resp", "inst-0", "echo")
	r := startResponder(t, c, responderOpts{
		ServiceID:  "svc-bench-fc-resp",
		InstanceID: "inst-0",
		Window:     10 * time.Millisecond,
		AutoStart:  true,
	})

	out := runClosedLoop(t, c, loopOpts{
		SourceService:      "svc-bench-fc-caller",
		DestinationService: "svc-bench-fc-resp",
		Method:             "echo",
		Workers:            1,
		Duration:           3 * time.Second,
	})
	elapsed := 3 * time.Second // loop duration bounds the measurement window

	m := mergeOutcomes(out)
	logMerged(t, "fullcycle_single_pair", m, elapsed)
	if m.mismatch != 0 {
		t.Errorf("payload echo mismatches: %d", m.mismatch)
	}
	if len(m.errCodes) > 0 {
		t.Errorf("unexpected errors: %v", m.errCodes)
	}
	r.Stop()
	if got := r.delivered.Load(); got != int64(m.ok) {
		t.Errorf("responder delivered %d, caller completed %d", got, m.ok)
	}
	t.Logf("BENCH|fullcycle_single_pair|responder_poll_timeouts=%d|responder_orphans=%d",
		r.pollTimeouts.Load(), r.orphans.Load())
}

// TestTransport_Throughput_ConcurrencySweep measures closed-loop throughput
// and latency percentiles as the number of concurrent callers grows, at the
// minimum viable provisioning: W callers paired with W responder instances.
//
// Under the direct-handoff request path (mailbox(1): a destination instance
// sustains at most one outstanding request in its mailbox plus one in the
// responder's processing), a single instance is a serial one-thread pipe —
// concurrency beyond that is rejected destination_busy, not buffered. This
// sweep pairs each caller count W with W responder instances and documents
// both sides of that trade-off: the parallel scaling curve, and the
// backpressure cost of 1x provisioning. A sustained closed loop at 1x is not
// perfectly collision-free — completion order diverges from handoff order, so
// round-robin occasionally lands a re-sent request on an instance whose
// mailbox has not been drained yet (measured busy share: 0.18% at W=16, 3.6%
// at W=32, rising to 8.0% at W=64; 4x over-provisioning measures zero — see
// TestTransport_MultiInstance_Routing). Rejections are fast (microseconds,
// nothing buffered), so ok_rps stays high; the busy share is logged alongside.
// Payload correctness is asserted strictly (zero mismatches, zero non-busy
// errors).
func TestTransport_Throughput_ConcurrencySweep(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	for _, workers := range []int{1, 2, 4, 8, 16, 32, 64} {
		t.Run(fmt.Sprintf("C%d", workers), func(t *testing.T) {
			// W dedicated responder instances for W callers (one instance per
			// concurrent caller → round-robin never collides on a mailbox).
			serviceID := fmt.Sprintf("svc-bench-ts-%d", workers)
			for i := 0; i < workers; i++ {
				instanceID := fmt.Sprintf("inst-%02d", i)
				registerHealthy(t, c, serviceID, instanceID, "echo")
				startResponder(t, c, responderOpts{
					ServiceID:  serviceID,
					InstanceID: instanceID,
					Window:     25 * time.Millisecond,
					AutoStart:  true,
				})
			}

			const runDuration = 5 * time.Second
			cpuBefore := cpuSeconds()
			memBefore := readMem()

			start := time.Now()
			out := runClosedLoop(t, c, loopOpts{
				SourceService:      "svc-bench-ts-caller",
				DestinationService: serviceID,
				Method:             "echo",
				Workers:            workers,
				Duration:           runDuration,
			})
			elapsed := time.Since(start)

			label := fmt.Sprintf("throughput_c%d", workers)
			m := mergeOutcomes(out)
			logMerged(t, label, m, elapsed)
			logMemDelta(t, label, cpuBefore, cpuSeconds(), memBefore, readMem(), elapsed)
			if m.mismatch != 0 {
				t.Errorf("payload echo mismatches: %d", m.mismatch)
			}
			// destination_busy at 1x provisioning is the measured backpressure
			// cost documented above, not a failure; any other error code is.
			for code, n := range m.errCodes {
				if code != "503:destination_busy" {
					t.Errorf("unexpected error %s: %d", code, n)
				}
			}
			if busy := m.errCodes["503:destination_busy"]; busy > 0 {
				t.Logf("BENCH|%s|busy_rejected=%d|busy_rate=%.3f%%",
					label, busy, 100*float64(busy)/float64(max(m.completed, 1)))
			}
		})
	}
}

// TestTransport_MultiInstance_Routing runs a fixed 16-caller closed loop
// against responder services of 16, 32 and 64 instances. Under the direct-
// handoff request path (mailbox(1): each instance sustains ~one outstanding
// request), the instance count relative to the caller count is the
// provisioning knob, and this sweep measures it: at 1x (16 instances)
// completion-order drift produces a small destination_busy share (measured
// 0.2-0.5% across runs), at 2x it nearly vanishes (~0.005%), and at 4x (64
// instances) it is ~0 (1 rejection in 210k). It reports two things: aggregate throughput is
// caller-bound (it plateaus once instances >= callers, because the 16
// concurrent callers — not the instance count — cap the exchange rate), and
// round-robin spreads delivery evenly across instances, including
// over-provisioned ones (fairness max/min ≈ 1 even at 64 instances for 16
// callers).
func TestTransport_MultiInstance_Routing(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	for _, nInst := range []int{16, 32, 64} {
		t.Run(fmt.Sprintf("I%d", nInst), func(t *testing.T) {
			serviceID := fmt.Sprintf("svc-bench-mi-%d", nInst)
			var responders []*responder
			for i := 0; i < nInst; i++ {
				instanceID := fmt.Sprintf("inst-%02d", i)
				registerHealthy(t, c, serviceID, instanceID, "echo")
				responders = append(responders, startResponder(t, c, responderOpts{
					ServiceID:  serviceID,
					InstanceID: instanceID,
					Window:     25 * time.Millisecond,
					AutoStart:  true,
				}))
			}

			const runDuration = 5 * time.Second
			cpuBefore := cpuSeconds()
			memBefore := readMem()
			start := time.Now()
			out := runClosedLoop(t, c, loopOpts{
				SourceService:      "svc-bench-mi-caller",
				DestinationService: serviceID,
				Method:             "echo",
				Workers:            16,
				Duration:           runDuration,
			})
			elapsed := time.Since(start)

			label := fmt.Sprintf("multi_instance_i%d", nInst)
			m := mergeOutcomes(out)
			logMerged(t, label, m, elapsed)
			logMemDelta(t, label, cpuBefore, cpuSeconds(), memBefore, readMem(), elapsed)

			// Distribution across instances.
			minD, maxD, sum := int64(-1), int64(0), int64(0)
			for _, r := range responders {
				d := r.delivered.Load()
				if minD < 0 || d < minD {
					minD = d
				}
				if d > maxD {
					maxD = d
				}
				sum += d
			}
			if sum > 0 {
				meanPerInstance := float64(sum) / float64(nInst)
				t.Logf("BENCH|%s|distribution|total=%d|min=%d|max=%d|max_over_min_ratio=%.2f|max_over_mean=%.2f",
					label, sum, minD, maxD, float64(maxD)/float64(max(minD, 1)), float64(maxD)/meanPerInstance)
			}
			for _, r := range responders {
				r.Stop()
			}
			if m.mismatch != 0 {
				t.Errorf("payload echo mismatches: %d", m.mismatch)
			}
			// destination_busy is the measured drift cost at 1x/2x provisioning
			// (doc comment above); it must stay a small share, and any other
			// error code is a failure.
			for code, n := range m.errCodes {
				if code != "503:destination_busy" {
					t.Errorf("unexpected error %s: %d", code, n)
				}
			}
			if busy := m.errCodes["503:destination_busy"]; busy > 0 {
				rate := float64(busy) / float64(max(m.completed, 1))
				t.Logf("BENCH|%s|busy_rejected=%d|busy_rate=%.3f%%", label, busy, 100*rate)
				// Measured drift: 0.2-0.5% at 1x, ~0.005% at 2x, ~0 at 4x.
				// The guard catches regressions (a broken RR would explode the
				// share), not ordinary run-to-run variance.
				if rate > 0.02 {
					t.Errorf("destination_busy rate %.3f%% exceeds 2%% (provisioning regression?)", 100*rate)
				}
			}
		})
	}
}

// TestTransport_CoreSaturation is the "engage all cores" measurement. Under
// the direct-handoff request path a single MeshHub destination instance is
// serial — mailbox(1) holds one outstanding request and the responder processes
// one at a time (poll→respond) — so it cannot use more than ~2 cores no matter
// how many callers are pointed at it (excess concurrency is rejected
// destination_busy, not buffered). Parallel CPU work only appears when several
// independent instances process messages concurrently.
//
// This scenario spreads load across N independent services, each with its own
// responder instance and its own pool of M closed-loop callers (M=2 fills each
// responder's mailbox(1)+processing pipeline: one request in flight, one waiting
// in the mailbox — the queue-era M=8 filling a 1000-deep buffer has no direct-
// handoff equivalent beyond 2). For every N in {1,2,4,8,16,32} it records:
// aggregate RPS, p50/p99 latency, error rate, per-service delivery fairness,
// and process CPU cores-equivalent. The question it answers: does aggregate
// throughput and core utilization scale with independent parallelism (toward 32
// cores), or does it hit a shared wall first — the registry RWMutex on every
// Validate, the pollSlot registry mutex, GC, or loopback syscall throughput?
//
// Run with the default GOMAXPROCS (= nproc). Compare cpu_cores across N: if it
// stays ~2 regardless of N, the workload is not providing parallel work; if it
// climbs toward the core count, cores are being engaged and the wall (if any)
// is elsewhere.
func TestTransport_CoreSaturation(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	const (
		callersPerSvc = 2 // fills each responder's mailbox(1)+processing pipeline
		runDuration   = 6 * time.Second
	)

	for _, nSvc := range []int{1, 2, 4, 8, 16, 32} {
		t.Run(fmt.Sprintf("N%d", nSvc), func(t *testing.T) {
			// N independent services, each with one responder instance. Unique
			// per-level IDs avoid generation/queue reuse across levels.
			responders := make([]*responder, 0, nSvc)
			for g := 0; g < nSvc; g++ {
				svc := fmt.Sprintf("svc-sat-%d-%d", nSvc, g)
				registerHealthy(t, c, svc, "inst-0", "echo")
				responders = append(responders, startResponder(t, c, responderOpts{
					ServiceID:  svc,
					InstanceID: "inst-0",
					Window:     25 * time.Millisecond,
					AutoStart:  true,
				}))
			}

			// Launch N caller pools concurrently; each is an independent closed
			// loop against its own service. runClosedLoop is time-bounded, so all
			// pools run for ~runDuration simultaneously.
			cpuBefore := cpuSeconds()
			memBefore := readMem()
			start := time.Now()

			var wg sync.WaitGroup
			outcomeSets := make([][]callOutcome, nSvc)
			for g := 0; g < nSvc; g++ {
				wg.Add(1)
				go func(g int) {
					defer wg.Done()
					outcomeSets[g] = runClosedLoop(t, c, loopOpts{
						SourceService:      fmt.Sprintf("svc-sat-caller-%d-%d", nSvc, g),
						DestinationService: fmt.Sprintf("svc-sat-%d-%d", nSvc, g),
						Method:             "echo",
						Workers:            callersPerSvc,
						Duration:           runDuration,
					})
				}(g)
			}
			wg.Wait()
			elapsed := time.Since(start)
			cpuAfter := cpuSeconds()
			memAfter := readMem()

			var all []callOutcome
			for g := 0; g < nSvc; g++ {
				all = append(all, outcomeSets[g]...)
			}
			m := mergeOutcomes(all)
			label := fmt.Sprintf("saturation_n%d", nSvc)
			logMerged(t, label, m, elapsed)
			logMemDelta(t, label, cpuBefore, cpuAfter, memBefore, memAfter, elapsed)

			// Scaling digest: aggregate RPS, cores engaged, error rate, per-service
			// throughput, and delivery fairness across services.
			coresEquiv := (cpuAfter - cpuBefore) / elapsed.Seconds()
			aggRPS := float64(m.ok) / elapsed.Seconds()
			errTotal := 0
			for _, n := range m.errCodes {
				errTotal += n
			}
			errRate := 0.0
			if m.completed > 0 {
				errRate = float64(errTotal) / float64(m.completed)
			}
			minD, maxD := int64(-1), int64(0)
			for _, r := range responders {
				d := r.delivered.Load()
				if minD < 0 || d < minD {
					minD = d
				}
				if d > maxD {
					maxD = d
				}
			}
			fairness := 0.0
			if minD > 0 {
				fairness = float64(maxD) / float64(minD)
			}
			t.Logf("BENCH|%s|scaling_summary|services=%d|total_callers=%d|agg_rps=%.0f|cpu_cores=%.2f|err_rate=%.3f|per_svc_rps=%.0f|delivered_min=%d|max=%d|fairness_max_over_min=%.2f",
				label, nSvc, nSvc*callersPerSvc, aggRPS, coresEquiv, errRate,
				aggRPS/float64(nSvc), minD, maxD, fairness)

			// Errors at saturation are a finding (the wall), not a test failure;
			// only payload corruption is fatal.
			if m.mismatch != 0 {
				t.Errorf("payload echo mismatches: %d", m.mismatch)
			}
		})
	}
}

// TestTransport_LongPoll_DeliveryLatency quantifies what happens when a
// message is enqueued while a long poll is already blocked.
//
// Case A (control): the request is already handed off when the poll starts —
// the poll's non-blocking mailbox check returns it immediately.
//
// Case B: the poll is blocked inside its window when the request arrives.
// Under the mailbox(1) direct-handoff path the parked poller selects directly
// on the instance mailbox, so a handoff wakes it immediately; Case B measures
// that prompt-delivery lag (mark → responder receipt). The T-1 era queue
// wakeup channel measured the same span at 123.7 µs p50; the 2026-12-10
// mailbox(1) median is 312 µs — a measured regression logged in
// docs/07-performance.md (the park select now multiplexes mailbox, event
// queue, window timer, and done in one select). Before T-1 the blocked poll
// missed the message until the window lapsed (p50 1.70 s at a 2 s window) —
// the audit report's T-1/S-1 finding. The SDK documentation
// (docs/integration-guide.md, "answers as soon as a message is available")
// still matches the implementation.
func TestTransport_LongPoll_DeliveryLatency(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	registerHealthy(t, c, "svc-bench-lp-resp", "inst-0", "echo")
	const window = 2 * time.Second
	var enqueueMark atomic.Int64
	r := startResponder(t, c, responderOpts{
		ServiceID:   "svc-bench-lp-resp",
		InstanceID:  "inst-0",
		Window:      window,
		AutoStart:   false,
		EnqueueMark: &enqueueMark,
	})

	// --- Case A: pre-queued message, poll starts after enqueue. ---
	// No responder is running yet; a short-deadline caller enqueues the
	// message and leaves (the message stays queued, the pending entry is
	// cancelled by the caller's deadline).
	enqueueMark.Store(time.Now().UnixNano())
	outA := runClosedLoop(t, c, loopOpts{
		SourceService:      "svc-bench-lp-caller",
		DestinationService: "svc-bench-lp-resp",
		Method:             "echo",
		Workers:            1,
		RunsPerWorker:      1,
		CallTimeout:        300 * time.Millisecond,
	})
	mA := mergeOutcomes(outA)
	t.Logf("BENCH|longpoll_caseA_enqueue|err=%v|fail_latency_p50=%s", keysOf(mA.errCodes), percentile(mA.failLatencies, 0.5))

	r.Start() // responder begins polling; queue is non-empty → first poll returns immediately
	waitFor(t, 5*time.Second, func() bool { return r.delivered.Load() == 1 })
	pollRTT := time.Duration(r.lastPollNs.Load())
	t.Logf("BENCH|longpoll_caseA_prequeued|first_poll_duration=%s|window=%s|immediate=%t",
		pollRTT, window, pollRTT < window/2)
	r.Stop()

	// --- Case B: message arrives while a poll is blocked. ---
	r2 := startResponder(t, c, responderOpts{
		ServiceID:   "svc-bench-lp-resp",
		InstanceID:  "inst-0",
		Window:      window,
		AutoStart:   true,
		EnqueueMark: &enqueueMark,
	})
	// Let the first poll block (queue is empty after case A drain).
	time.Sleep(400 * time.Millisecond)

	var lags []time.Duration
	var callerLats []time.Duration
	for i := 0; i < 3; i++ {
		// Ensure a poll is blocked with roughly (window - sleep) remaining.
		time.Sleep(300 * time.Millisecond)
		enqueueMark.Store(time.Now().UnixNano())
		out := runClosedLoop(t, c, loopOpts{
			SourceService:      "svc-bench-lp-caller",
			DestinationService: "svc-bench-lp-resp",
			Method:             "echo",
			Workers:            1,
			RunsPerWorker:      1,
		})
		m := mergeOutcomes(out)
		if m.ok != 1 {
			t.Fatalf("case B iteration %d: expected 1 successful exchange, got ok=%d errs=%v", i, m.ok, m.errCodes)
		}
		callerLats = append(callerLats, m.latencies[0])
		lags = append(lags, time.Duration(r2.receiptLagNs.Load()))
		t.Logf("BENCH|longpoll_caseB_iter%d|receipt_lag=%s|caller_latency=%s|window=%s",
			i, lags[i], callerLats[i], window)
	}
	sortDurations(lags)
	sortDurations(callerLats)
	t.Logf("BENCH|longpoll_caseB_summary|receipt_lag_p50=%s|max=%s|caller_latency_p50=%s|max=%s",
		percentile(lags, 0.5), lags[len(lags)-1],
		percentile(callerLats, 0.5), callerLats[len(callerLats)-1])
	r2.Stop()
}

// TestTransport_Publish_Fanout measures event publication throughput and
// per-subscriber fan-out delivery for 1, 10 and 50 subscriber instances.
func TestTransport_Publish_Fanout(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	for _, nSubs := range []int{1, 10, 50} {
		t.Run(fmt.Sprintf("S%d", nSubs), func(t *testing.T) {
			serviceID := fmt.Sprintf("svc-bench-sub-%d", nSubs)
			topic := fmt.Sprintf("bench-topic-%d", nSubs)
			var responders []*responder
			for i := 0; i < nSubs; i++ {
				instanceID := fmt.Sprintf("inst-%02d", i)
				registerHealthy(t, c, serviceID, instanceID)
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				if _, err := c.Subscribe(ctx, serviceID, instanceID, topic); err != nil {
					cancel()
					t.Fatalf("subscribe %s/%s: %v", serviceID, instanceID, err)
				}
				cancel()
				responders = append(responders, startResponder(t, c, responderOpts{
					ServiceID:  serviceID,
					InstanceID: instanceID,
					Window:     25 * time.Millisecond,
					AutoStart:  true,
				}))
			}
			pubService := fmt.Sprintf("svc-bench-pub-%d", nSubs)
			registerHealthy(t, c, pubService, "pub-0")

			const events = 100
			payload := sdk.RawMessage([]byte(`{"event":"bench","pad":"0123456789abcdef0123456789abcdef"}`))
			cpuBefore := cpuSeconds()
			memBefore := readMem()
			start := time.Now()
			published, failed := 0, 0
			for i := 0; i < events; i++ {
				env := &sdk.MessageEnvelope{
					MessageID:   fmt.Sprintf("mhbench-event-%d-%d", nSubs, i),
					TraceID:     fmt.Sprintf("mhbench-event-trace-%d", i),
					Source:      pubService,
					Destination: "",
					Topic:       topic,
					Type:        sdk.TypeEvent,
					Timestamp:   time.Now().Unix(),
					Payload:     payload,
				}
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				resp, err := c.Publish(ctx, env)
				cancel()
				if err != nil {
					failed++
					continue
				}
				if resp.Delivered != nSubs || resp.Failed != 0 {
					failed++
					t.Errorf("publish %d: delivered=%d failed=%d (want %d/0)", i, resp.Delivered, resp.Failed, nSubs)
				}
				published++
			}
			pubElapsed := time.Since(start)

			// Wait for all subscribers to drain their queues.
			drainStart := time.Now()
			drained := waitFor(t, 60*time.Second, func() bool {
				total := int64(0)
				for _, r := range responders {
					total += r.delivered.Load()
				}
				return total >= int64(events*nSubs)
			})
			drainElapsed := time.Since(drainStart)

			t.Logf("BENCH|publish_fanout_s%d|published=%d|publish_failed=%d|pub_rps=%.1f|pub_latency_avg=%s|drained=%t|drain_time=%s|subscribers=%d",
				nSubs, published, failed, float64(published)/pubElapsed.Seconds(),
				pubElapsed/time.Duration(max(published, 1)), drained, drainElapsed.Round(time.Millisecond), nSubs)
			logMemDelta(t, fmt.Sprintf("publish_fanout_s%d", nSubs), cpuBefore, cpuSeconds(), memBefore, readMem(), pubElapsed+drainElapsed)
			for _, r := range responders {
				r.Stop()
			}
		})
	}
}

// TestTransport_ErrorContractProbe records the HTTP status/error-code the
// server returns for routing failure modes. These are contract observations
// for the audit report, not pass/fail assertions:
//
//   - unknown destination service → router service_not_found
//   - unregistered method → router method_not_found
//   - registered instance that never heartbeated (StateRegistered, not
//     StateHealthy) → router no_healthy_instances
func TestTransport_ErrorContractProbe(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	registerHealthy(t, c, "svc-bench-ec-resp", "inst-0", "echo")
	// A service whose only instance registered but never heartbeated: the
	// router's healthy filter finds no target (no_healthy_instances).
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	unhealthyGen, err := c.Register(ctx, sdk.RegisterRequest{
		ServiceID:  "svc-bench-ec-nohealthy",
		InstanceID: "inst-nohb",
		Name:       "svc-bench-ec-nohealthy",
		Version:    "bench",
		Address:    "bench://localhost",
		Methods:    []string{"echo"},
	})
	cancel()
	if err != nil {
		t.Fatalf("register no-heartbeat instance: %v", err)
	}
	t.Logf("BENCH|error_contract|registered_unheartbeat_instance_generation=%d", unhealthyGen.Generation)

	probe := func(label, destination, method string) {
		out := runClosedLoop(t, c, loopOpts{
			SourceService:      "svc-bench-ec-caller",
			DestinationService: destination,
			Method:             method,
			Workers:            1,
			RunsPerWorker:      1,
		})
		m := mergeOutcomes(out)
		t.Logf("BENCH|error_contract|%s|ok=%d|errors=%v", label, m.ok, keysOf(m.errCodes))
	}

	probe("unknown_service", "svc-bench-does-not-exist", "echo")
	probe("unknown_method", "svc-bench-ec-resp", "no-such-method")
	probe("no_healthy_instances", "svc-bench-ec-nohealthy", "echo")
}

// waitFor polls cond until it returns true or the timeout passes; it reports
// the outcome.
func waitFor(t *testing.T, timeout time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return cond()
}

func sortDurations(d []time.Duration) {
	for i := 1; i < len(d); i++ {
		for j := i; j > 0 && d[j] < d[j-1]; j-- {
			d[j], d[j-1] = d[j-1], d[j]
		}
	}
}

func keysOf(m map[string]int) string {
	if len(m) == 0 {
		return "none"
	}
	keys := sortedKeys(m)
	out := ""
	for i, k := range keys {
		if i > 0 {
			out += ","
		}
		out += fmt.Sprintf("%s=%d", k, m[k])
	}
	return out
}
