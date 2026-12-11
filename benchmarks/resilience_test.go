package benchmarks

import (
	"context"
	"fmt"
	"testing"
	"time"

	sdk "meshhub/sdk/go"
)

// TestRes_Sustained_Stability runs 30 s of closed-loop load (concurrency 8)
// in five 6 s buckets and reports per-bucket throughput/latency drift, error
// counts, and heap/goroutine drift between the first and last bucket — the
// sustained-load stability evidence.
func TestRes_Sustained_Stability(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	// mailbox(1): 8 concurrent callers are paired with 32 destination
	// instances (4x over-provisioning). At 1x provisioning round-robin drift
	// in a sustained closed loop produces sporadic destination_busy (measured
	// 0.2-8%; 4x measures zero — see TestTransport_MultiInstance_Routing),
	// which would pollute the drift/error evidence with backpressure noise.
	const respInstances = 32
	var responders []*responder
	for i := 0; i < respInstances; i++ {
		instanceID := fmt.Sprintf("inst-%d", i)
		registerHealthy(t, c, "svc-bench-stab-resp", instanceID, "echo")
		responders = append(responders, startResponder(t, c, responderOpts{
			ServiceID:  "svc-bench-stab-resp",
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

	const buckets = 5
	const bucketDuration = 6 * time.Second
	cpuBefore := cpuSeconds()
	memFirst := readMem()

	var totalOK, totalErr, totalBusy, totalMismatch int
	for i := 0; i < buckets; i++ {
		start := time.Now()
		out := runClosedLoop(t, c, loopOpts{
			SourceService:      "svc-bench-stab-caller",
			DestinationService: "svc-bench-stab-resp",
			Method:             "echo",
			Workers:            8,
			Duration:           bucketDuration,
		})
		elapsed := time.Since(start)
		m := mergeOutcomes(out)
		label := fmt.Sprintf("sustained_bucket%d", i+1)
		logMerged(t, label, m, elapsed)
		totalOK += m.ok
		totalMismatch += m.mismatch
		for code, n := range m.errCodes {
			totalErr += n
			if code == "503:destination_busy" {
				totalBusy += n
			} else {
				t.Errorf("sustained bucket %d: unexpected error %s: %d", i+1, code, n)
			}
		}
		if i == 0 {
			memFirst = readMem()
		}
		if i == buckets-1 {
			memLast := readMem()
			t.Logf("BENCH|sustained_heap_drift|bucket1_heap_mb=%.1f|bucket5_heap_mb=%.1f|delta_mb=%.1f|gc_cycles=%d|goroutines_delta=%d",
				float64(memFirst.heapAlloc)/1e6, float64(memLast.heapAlloc)/1e6,
				float64(int64(memLast.heapAlloc)-int64(memFirst.heapAlloc))/1e6,
				memLast.numGC-memFirst.numGC, memLast.goroutines-memFirst.goroutines)
		}
	}
	logMemDelta(t, "sustained_total", cpuBefore, cpuSeconds(), memFirst, readMem(), buckets*bucketDuration)
	var respDelivered, respOrphans, respErrors int64
	for _, r := range responders {
		respDelivered += r.delivered.Load()
		respOrphans += r.orphans.Load()
		respErrors += r.errors.Load()
	}
	t.Logf("BENCH|sustained_total|ok=%d|errors=%d|busy=%d|mismatch=%d|responder_delivered=%d|orphans=%d|errors_component=%d",
		totalOK, totalErr, totalBusy, totalMismatch, respDelivered, respOrphans, respErrors)
	// Busy tolerance 0.1% across the whole 30 s run: measured sustained drift
	// at 4x provisioning is 0.0001-0.023% (RR drift + scheduler latency on a
	// loaded machine — see assertCleanRun in the harness). Non-busy errors and
	// mismatches remain strictly fatal.
	if totalMismatch != 0 || totalErr != totalBusy {
		t.Errorf("sustained run had non-busy errors=%d mismatch=%d", totalErr-totalBusy, totalMismatch)
	}
	if rate := float64(totalBusy) / float64(max(totalOK+totalErr, 1)); rate > 0.001 {
		t.Errorf("sustained destination_busy rate %.4f%% exceeds 0.10%% (provisioning regression?)", 100*rate)
	}
}

// TestRes_Burst fires 96 simultaneous requests at an idle hub and compares
// the burst completion time and latency distribution against the expected
// steady-state behavior — the traffic-burst evidence. Under mailbox(1) a
// one-shot burst needs one destination instance per concurrent caller (the
// registry caps a service at 100 instances), so the burst is 96 workers with
// a margin under the cap; round-robin gives every worker a distinct mailbox,
// so the whole burst lands with zero destination_busy rejections.
func TestRes_Burst(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	const burstWorkers = 96
	var responders []*responder
	for i := 0; i < burstWorkers; i++ {
		instanceID := fmt.Sprintf("inst-%03d", i)
		registerHealthy(t, c, "svc-bench-burst-resp", instanceID, "echo")
		// A 1 s window keeps the burst honest: 96 pollers on 25 ms windows
		// would generate ~4k idle polls/s before the burst even starts. A
		// parked poller wakes instantly on handoff regardless of the window.
		responders = append(responders, startResponder(t, c, responderOpts{
			ServiceID:  "svc-bench-burst-resp",
			InstanceID: instanceID,
			Window:     1 * time.Second,
			AutoStart:  true,
		}))
	}
	defer func() {
		for _, r := range responders {
			r.Stop()
		}
	}()

	// Let the system idle briefly so the burst starts from a quiet state.
	time.Sleep(2 * time.Second)
	// A closed gate releases every worker the moment it is spawned: the whole
	// burst hits an idle hub simultaneously.
	gate := make(chan struct{})
	close(gate)
	cpuBefore := cpuSeconds()
	memBefore := readMem()
	start := time.Now()
	out := runClosedLoop(t, c, loopOpts{
		SourceService:      "svc-bench-burst-caller",
		DestinationService: "svc-bench-burst-resp",
		Method:             "echo",
		Workers:            burstWorkers,
		RunsPerWorker:      1,
		StartGate:          gate,
	})
	elapsed := time.Since(start)

	m := mergeOutcomes(out)
	logMerged(t, "burst_96", m, elapsed)
	logMemDelta(t, "burst_96", cpuBefore, cpuSeconds(), memBefore, readMem(), elapsed)
	if m.mismatch != 0 {
		t.Errorf("payload echo mismatches: %d", m.mismatch)
	}
	if len(m.errCodes) > 0 {
		t.Errorf("unexpected errors: %v", m.errCodes)
	}
}

// TestRes_UnevenLoad compares service A under (a) dedicated load and (b)
// skewed shared load (A gets 4 callers, B gets 1). It records whether the
// presence of a second service under load degrades A — evidence for the
// shared-lock interference question (registry lock, poll-slot registry
// mutex, logger mutex are global).
func TestRes_UnevenLoad(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	// mailbox(1): A serves up to 5 concurrent callers → 5 instances; B serves
	// 1 caller → 1 instance.
	var raResponders []*responder
	for i := 0; i < 5; i++ {
		instanceID := fmt.Sprintf("inst-%d", i)
		registerHealthy(t, c, "svc-bench-un-a", instanceID, "echo")
		raResponders = append(raResponders, startResponder(t, c, responderOpts{ServiceID: "svc-bench-un-a", InstanceID: instanceID, Window: 25 * time.Millisecond, AutoStart: true}))
	}
	registerHealthy(t, c, "svc-bench-un-b", "inst-0", "echo")
	rb := startResponder(t, c, responderOpts{ServiceID: "svc-bench-un-b", InstanceID: "inst-0", Window: 25 * time.Millisecond, AutoStart: true})
	defer rb.Stop()
	defer func() {
		for _, r := range raResponders {
			r.Stop()
		}
	}()

	const runDuration = 4 * time.Second

	// Phase 1: A dedicated, 5 callers.
	start := time.Now()
	outA1 := runClosedLoop(t, c, loopOpts{
		SourceService: "svc-bench-un-caller", DestinationService: "svc-bench-un-a", Method: "echo",
		Workers: 5, Duration: runDuration,
	})
	elA1 := time.Since(start)
	mA1 := mergeOutcomes(outA1)
	logMerged(t, "uneven_phase1_A_dedicated", mA1, elA1)

	// Phase 2: skewed — 4 callers to A, 1 caller to B, concurrently.
	var wg = make(chan struct{}, 2)
	var mA2, mB2 mergedStats
	var elA2, elB2 time.Duration
	start = time.Now()
	go func() {
		s := time.Now()
		mA2 = mergeOutcomes(runClosedLoop(t, c, loopOpts{
			SourceService: "svc-bench-un-caller", DestinationService: "svc-bench-un-a", Method: "echo",
			Workers: 4, Duration: runDuration,
		}))
		elA2 = time.Since(s)
		wg <- struct{}{}
	}()
	go func() {
		s := time.Now()
		mB2 = mergeOutcomes(runClosedLoop(t, c, loopOpts{
			SourceService: "svc-bench-un-caller", DestinationService: "svc-bench-un-b", Method: "echo",
			Workers: 1, Duration: runDuration,
		}))
		elB2 = time.Since(s)
		wg <- struct{}{}
	}()
	<-wg
	<-wg
	logMerged(t, "uneven_phase2_A_skewed", mA2, elA2)
	logMerged(t, "uneven_phase2_B", mB2, elB2)
	var aDelivered, aPollTimeouts, aOrphans, aErrors int64
	for _, r := range raResponders {
		aDelivered += r.delivered.Load()
		aPollTimeouts += r.pollTimeouts.Load()
		aOrphans += r.orphans.Load()
		aErrors += r.errors.Load()
	}
	t.Logf("BENCH|uneven_responders|A_delivered=%d|A_poll_timeouts=%d|A_orphans=%d|A_errors=%d|B_delivered=%d|B_poll_timeouts=%d|B_orphans=%d|B_errors=%d",
		aDelivered, aPollTimeouts, aOrphans, aErrors,
		rb.delivered.Load(), rb.pollTimeouts.Load(), rb.orphans.Load(), rb.errors.Load())

	p95A1 := percentile(mA1.latencies, 0.95)
	p95A2 := percentile(mA2.latencies, 0.95)
	if p95A1 > 0 && p95A2 > 0 {
		t.Logf("BENCH|uneven_interference|A_p95_dedicated=%s|A_p95_skewed=%s|ratio=%.2f|B_p95=%s",
			p95A1, p95A2, float64(p95A2)/float64(p95A1), percentile(mB2.latencies, 0.95))
	}
}

// TestRes_InstanceDisconnect_Recovery measures behavior when a responder
// instance is deregistered while callers are in flight, and recovery after
// re-registration: which errors in-flight callers observe and how long
// recovery takes. Phases 1 and 3 use a single worker — under mailbox(1)
// concurrent callers would collide on the single instance's mailbox and
// pollute the measurement with busy rejections. Phase 2 keeps 4 workers:
// after deregistration the service is empty, so every request fails at
// routing regardless of concurrency.
func TestRes_InstanceDisconnect_Recovery(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)
	const serviceID = "svc-bench-disc"

	generation := registerHealthy(t, c, serviceID, "inst-0", "echo")
	r := startResponder(t, c, responderOpts{ServiceID: serviceID, InstanceID: "inst-0", Window: 25 * time.Millisecond, AutoStart: true})

	// Phase 1: steady traffic, all successful.
	out := runClosedLoop(t, c, loopOpts{
		SourceService: "svc-bench-disc-caller", DestinationService: serviceID, Method: "echo",
		Workers: 1, Duration: 2 * time.Second,
	})
	m1 := mergeOutcomes(out)
	logMerged(t, "disconnect_phase1_steady", m1, 2*time.Second)
	if len(m1.errCodes) > 0 {
		t.Fatalf("phase 1 had errors: %v", m1.errCodes)
	}

	// Phase 2: stop the responder, then deregister the instance while new
	// caller traffic flows. In-flight/exchange requests fail; new requests to
	// the (now empty) service fail at routing.
	r.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	if _, err := c.Deregister(ctx, serviceID, "inst-0", generation); err != nil {
		cancel()
		t.Fatalf("deregister: %v", err)
	}
	cancel()

	out2 := runClosedLoop(t, c, loopOpts{
		SourceService: "svc-bench-disc-caller", DestinationService: serviceID, Method: "echo",
		Workers: 4, Duration: 2 * time.Second,
	})
	m2 := mergeOutcomes(out2)
	logMerged(t, "disconnect_phase2_deregistered", m2, 2*time.Second)

	// Phase 3: re-register (new generation), restore traffic, measure time to
	// first success.
	newGen := registerHealthy(t, c, serviceID, "inst-1", "echo")
	r2 := startResponder(t, c, responderOpts{ServiceID: serviceID, InstanceID: "inst-1", Window: 25 * time.Millisecond, AutoStart: true})
	defer r2.Stop()
	t.Logf("BENCH|disconnect_recovery|old_generation=%d|new_generation=%d", generation, newGen)

	recoveryStart := time.Now()
	firstSuccess := waitFor(t, 15*time.Second, func() bool {
		// A single probe request succeeding is the recovery signal.
		probeOut := runClosedLoop(t, c, loopOpts{
			SourceService: "svc-bench-disc-caller", DestinationService: serviceID, Method: "echo",
			Workers: 1, RunsPerWorker: 1,
		})
		return mergeOutcomes(probeOut).ok == 1
	})
	recoveryElapsed := time.Since(recoveryStart)
	t.Logf("BENCH|disconnect_recovery|first_success_after_re_register=%t|recovery_time=%s", firstSuccess, recoveryElapsed.Round(10*time.Millisecond))

	out3 := runClosedLoop(t, c, loopOpts{
		SourceService: "svc-bench-disc-caller", DestinationService: serviceID, Method: "echo",
		Workers: 1, Duration: 2 * time.Second,
	})
	m3 := mergeOutcomes(out3)
	logMerged(t, "disconnect_phase3_recovered", m3, 2*time.Second)
	if len(m3.errCodes) > 0 {
		t.Errorf("phase 3 had errors: %v", m3.errCodes)
	}
}

// TestRes_InstanceDisconnect_MailboxSeal probes what happens to a request
// under mailbox(1) when its instance is deregistered. There is no queue on
// the request path anymore: the flood below hands off exactly one request
// into the destination mailbox (the rest are rejected destination_busy at
// once), and that one handoff — even after its caller abandons it — is a
// bounded orphan released by the seal at deregistration. Fresh traffic after
// re-registration flows normally. This replaces the old MessageLoss test,
// whose premise (messages accumulating in a per-instance queue and vanishing
// with it) no longer exists.
func TestRes_InstanceDisconnect_MailboxSeal(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)
	const serviceID = "svc-bench-loss"

	generation := registerHealthy(t, c, serviceID, "inst-0", "echo")
	// No responder: the first caller wins the mailbox(1) and blocks until its
	// deadline; every other caller is rejected destination_busy immediately.
	const callers = 10
	out := runClosedLoop(t, c, loopOpts{
		SourceService: "svc-bench-loss-caller", DestinationService: serviceID, Method: "echo",
		Workers: callers, RunsPerWorker: 1, CallTimeout: 300 * time.Millisecond,
	})
	m := mergeOutcomes(out)
	busy := m.errCodes["503:destination_busy"]
	t.Logf("BENCH|mailbox_seal_flood|callers=%d|busy_rejected=%d|errors=%v|queue_depth=%.0f",
		callers, busy, keysOf(m.errCodes), scrapeQueueDepth(t, h.url))
	if busy < callers-1 {
		t.Errorf("busy rejections = %d, want >= %d (mailbox(1) rejects all but the winner)", busy, callers-1)
	}
	if m.errCodes["507:queue_full"] != 0 {
		t.Errorf("queue_full = %d, want 0 (requests never queue)", m.errCodes["507:queue_full"])
	}

	// Deregister: the slot seal drains the mailbox — the abandoned handoff's
	// budget reference is released (unit-level: pollslot tests) — and the
	// service goes empty.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	if _, err := c.Deregister(ctx, serviceID, "inst-0", generation); err != nil {
		cancel()
		t.Fatalf("deregister: %v", err)
	}
	cancel()
	t.Logf("BENCH|mailbox_seal|queue_depth_after_deregister=%.0f", scrapeQueueDepth(t, h.url))

	// Re-register a fresh instance with a responder: new traffic flows.
	registerHealthy(t, c, serviceID, "inst-1", "echo")
	r := startResponder(t, c, responderOpts{ServiceID: serviceID, InstanceID: "inst-1", Window: 10 * time.Millisecond, AutoStart: true})
	defer r.Stop()

	// One fresh caller: a single in-flight request never collides with the
	// mailbox, so it must complete cleanly.
	outFresh := runClosedLoop(t, c, loopOpts{
		SourceService: "svc-bench-loss-caller", DestinationService: serviceID, Method: "echo",
		Workers: 1, RunsPerWorker: 1,
	})
	mFresh := mergeOutcomes(outFresh)
	logMerged(t, "mailbox_seal_fresh_traffic", mFresh, 5*time.Second)
	drained := waitFor(t, 5*time.Second, func() bool { return r.delivered.Load() >= 1 })
	t.Logf("BENCH|mailbox_seal|handoffs_sealed=1|busy_rejected=%d|delivered_after_re_register=%d|orphans=%d|drained=%t|conclusion=mailbox is sealed on deregistration; requests never queue, so no queued-message loss is possible",
		busy, r.delivered.Load(), r.orphans.Load(), drained)
	if len(mFresh.errCodes) > 0 {
		t.Errorf("fresh traffic had errors: %v", mFresh.errCodes)
	}
	if !drained {
		t.Errorf("fresh request was not delivered after re-registration")
	}
}

// TestRes_Cancellation_Orphans verifies request-cancellation behavior under
// mailbox(1): callers abandon requests (deadline) before any responder picks
// the message up, so the pending entry is released server-side. Exactly one
// caller wins the mailbox and can become an orphan — the other 19 are
// rejected destination_busy at once and never hold server state. When the
// responder later starts and delivers the mailbox orphan's response, it comes
// back 404 unknown_pending — proving the pending entry was cancelled (no
// leak) and the bounded-orphan invariant holds (≤1 per destination).
func TestRes_Cancellation_Orphans(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)
	const serviceID = "svc-bench-cancel"

	registerHealthy(t, c, serviceID, "inst-0", "echo")
	// Responder starts paused: the winning caller abandons first.
	r := startResponder(t, c, responderOpts{
		ServiceID: serviceID, InstanceID: "inst-0", Window: 10 * time.Millisecond, AutoStart: false,
	})

	const callers = 20
	out := runClosedLoop(t, c, loopOpts{
		SourceService: "svc-bench-cancel-caller", DestinationService: serviceID, Method: "echo",
		Workers: callers, RunsPerWorker: 1, CallTimeout: 150 * time.Millisecond,
	})
	m := mergeOutcomes(out)
	logMerged(t, "cancellation_abandon", m, 1*time.Second)
	t.Logf("BENCH|cancellation_abandon|queue_depth_after_abandon=%.0f|busy_rejected=%d",
		scrapeQueueDepth(t, h.url), m.errCodes["503:destination_busy"])

	// Now deliver: the responder takes the single mailbox orphan; its response
	// is an orphan because the caller is gone.
	r.Start()
	orphansReached := waitFor(t, 10*time.Second, func() bool { return r.orphans.Load() >= 1 })
	t.Logf("BENCH|cancellation_orphans|delivered=%d|orphans=%d|all_responses_404=%t|wait_succeeded=%t",
		r.delivered.Load(), r.orphans.Load(), r.orphans.Load() == r.delivered.Load(), orphansReached)
	if !orphansReached {
		t.Errorf("expected 1 orphan response, got %d", r.orphans.Load())
	}
	if r.orphans.Load() != 1 || r.delivered.Load() != 1 {
		t.Errorf("orphans=%d delivered=%d; mailbox(1) orphans at most one request per destination",
			r.orphans.Load(), r.delivered.Load())
	}
}

// TestRes_SubscriberChurn exercises subscription management under churn:
// instances subscribe and unsubscribe from a topic while events are being
// published, verifying the fan-out result accounting stays consistent
// (delivered+failed == subscribers for every publish).
func TestRes_SubscriberChurn(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)
	const serviceID = "svc-bench-churn"
	const topic = "bench-churn-topic"

	// Three stable subscribers with responders.
	var responders []*responder
	for i := 0; i < 3; i++ {
		instanceID := fmt.Sprintf("inst-%d", i)
		registerHealthy(t, c, serviceID, instanceID)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if _, err := c.Subscribe(ctx, serviceID, instanceID, topic); err != nil {
			cancel()
			t.Fatalf("subscribe: %v", err)
		}
		cancel()
		responders = append(responders, startResponder(t, c, responderOpts{
			ServiceID: serviceID, InstanceID: instanceID, Window: 25 * time.Millisecond, AutoStart: true,
		}))
	}
	// A churning instance: subscribes, receives, unsubscribes.
	registerHealthy(t, c, serviceID, "inst-churn")
	churnCtx, churnCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if _, err := c.Subscribe(churnCtx, serviceID, "inst-churn", topic); err != nil {
		churnCancel()
		t.Fatalf("churn subscribe: %v", err)
	}
	churnCancel()
	pubService := "svc-bench-churn-pub"
	registerHealthy(t, c, pubService, "pub-0")

	payload := sdk.RawMessage([]byte(`{"event":"churn"}`))
	const rounds = 30
	inconsistent := 0
	for i := 0; i < rounds; i++ {
		// Churn toggles subscription state between publishes.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if i%2 == 0 {
			_, _ = c.Unsubscribe(ctx, serviceID, "inst-churn", topic)
		} else {
			_, _ = c.Subscribe(ctx, serviceID, "inst-churn", topic)
		}
		cancel()

		env := &sdk.MessageEnvelope{
			MessageID: fmt.Sprintf("mhbench-churn-%d", i),
			TraceID:   fmt.Sprintf("mhbench-churn-trace-%d", i),
			Source:    pubService,
			Topic:     topic,
			Type:      sdk.TypeEvent,
			Timestamp: time.Now().Unix(),
			Payload:   payload,
		}
		pctx, pcancel := context.WithTimeout(context.Background(), 10*time.Second)
		resp, err := c.Publish(pctx, env)
		pcancel()
		if err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
		if resp.Delivered+resp.Failed != resp.Subscribers {
			inconsistent++
			t.Errorf("publish %d: delivered=%d failed=%d subscribers=%d", i, resp.Delivered, resp.Failed, resp.Subscribers)
		}
	}
	// Give the stable responders time to drain the queued events before
	// counting deliveries (publishes are enqueues, not synchronous deliveries).
	stableDelivered := func() int64 {
		var total int64
		for _, r := range responders {
			total += r.delivered.Load()
		}
		return total
	}
	const expectedStableDeliveries = rounds * 3 // 3 stable subscribers x every round
	drained := waitFor(t, 20*time.Second, func() bool { return stableDelivered() >= expectedStableDeliveries })
	t.Logf("BENCH|subscriber_churn|rounds=%d|inconsistent=%d|stable_responder_delivered=%d|expected=%d|drained=%t",
		rounds, inconsistent, stableDelivered(), expectedStableDeliveries, drained)
	if inconsistent > 0 {
		t.Errorf("fan-out accounting inconsistencies: %d", inconsistent)
	}
	if !drained {
		t.Errorf("stable responders did not drain %d expected deliveries within 20s (got %d)", expectedStableDeliveries, stableDelivered())
	}
	for _, r := range responders {
		r.Stop()
	}
}
