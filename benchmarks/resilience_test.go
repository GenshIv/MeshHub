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
// sustained-load stability evidence. Under the push model every exchange is
// pushed and answered; there is no per-destination backpressure, so a stable
// run is strictly zero-error.
func TestRes_Sustained_Stability(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	const respInstances = 32
	var responders []*responder
	for i := 0; i < respInstances; i++ {
		instanceID := fmt.Sprintf("inst-%d", i)
		responders = append(responders, startResponder(t, c, responderOpts{
			ServiceID:  "svc-bench-stab-resp",
			InstanceID: instanceID,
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

	var totalOK, totalErr, totalMismatch int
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
			t.Errorf("sustained bucket %d: unexpected error %s: %d", i+1, code, n)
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
	var respDelivered, respErrors int64
	for _, r := range responders {
		respDelivered += r.delivered.Load()
		respErrors += r.errors.Load()
	}
	t.Logf("BENCH|sustained_total|ok=%d|errors=%d|mismatch=%d|responder_delivered=%d|errors_component=%d",
		totalOK, totalErr, totalMismatch, respDelivered, respErrors)
	if totalMismatch != 0 || totalErr != 0 {
		t.Errorf("sustained run had errors=%d mismatch=%d", totalErr, totalMismatch)
	}
}

// TestRes_Burst fires 96 simultaneous requests at an idle hub and compares
// the burst completion time and latency distribution against the expected
// steady-state behavior — the traffic-burst evidence. Under the push model
// each burst request is an independent synchronous exchange; the 96-instance
// provisioning is kept from the mailbox(1) era for comparability, but no
// per-destination contention exists anymore.
func TestRes_Burst(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	const burstWorkers = 96
	var responders []*responder
	for i := 0; i < burstWorkers; i++ {
		instanceID := fmt.Sprintf("inst-%03d", i)
		responders = append(responders, startResponder(t, c, responderOpts{
			ServiceID:  "svc-bench-burst-resp",
			InstanceID: instanceID,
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
	assertCleanRun(t, "burst_96", m)
}

// TestRes_UnevenLoad compares service A under (a) dedicated load and (b)
// skewed shared load (A gets 4 callers, B gets 1). It records whether the
// presence of a second service under load degrades A — evidence for the
// shared-lock interference question (registry lock, logger mutex are global).
func TestRes_UnevenLoad(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	var raResponders []*responder
	for i := 0; i < 5; i++ {
		instanceID := fmt.Sprintf("inst-%d", i)
		raResponders = append(raResponders, startResponder(t, c, responderOpts{ServiceID: "svc-bench-un-a", InstanceID: instanceID}))
	}
	rb := startResponder(t, c, responderOpts{ServiceID: "svc-bench-un-b", InstanceID: "inst-0"})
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
	var aDelivered, aErrors int64
	for _, r := range raResponders {
		aDelivered += r.delivered.Load()
		aErrors += r.errors.Load()
	}
	t.Logf("BENCH|uneven_responders|A_delivered=%d|A_errors=%d|B_delivered=%d|B_errors=%d",
		aDelivered, aErrors, rb.delivered.Load(), rb.errors.Load())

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
// recovery takes. Under the push model an in-flight exchange whose instance
// deregisters is not rewound or requeued — the push either completes or fails
// at the transport layer (delivery_failed/delivery_timeout); new requests to
// the now-empty service fail at routing (no_healthy_instances) until
// re-registration.
func TestRes_InstanceDisconnect_Recovery(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)
	const serviceID = "svc-bench-disc"

	r := startResponder(t, c, responderOpts{ServiceID: serviceID, InstanceID: "inst-0"})
	generation := r.generation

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
	// caller traffic flows. In-flight pushes fail at the transport layer; new
	// requests to the (now empty) service fail at routing.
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
	r2 := startResponder(t, c, responderOpts{ServiceID: serviceID, InstanceID: "inst-1"})
	t.Logf("BENCH|disconnect_recovery|old_generation=%d|new_generation=%d", generation, r2.generation)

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

// TestRes_SubscriberChurn exercises subscription management under churn:
// instances subscribe and unsubscribe from a topic while events are being
// published, verifying the fan-out result accounting stays consistent
// (delivered+failed == subscribers for every publish). Pub/sub is unchanged
// by the push architecture — events drain through the poll loop.
func TestRes_SubscriberChurn(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)
	const serviceID = "svc-bench-churn"
	const topic = "bench-churn-topic"

	// Three stable subscribers with event consumers.
	var consumers []*eventConsumer
	for i := 0; i < 3; i++ {
		instanceID := fmt.Sprintf("inst-%d", i)
		registerHealthy(t, c, serviceID, instanceID)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if _, err := c.Subscribe(ctx, serviceID, instanceID, topic); err != nil {
			cancel()
			t.Fatalf("subscribe: %v", err)
		}
		cancel()
		consumers = append(consumers, startEventConsumer(t, c, serviceID, instanceID, 5*time.Second))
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
	// Give the stable consumers time to drain the queued events before
	// counting deliveries (publishes are enqueues, not synchronous deliveries).
	stableDelivered := func() int64 {
		var total int64
		for _, ec := range consumers {
			total += ec.delivered.Load()
		}
		return total
	}
	const expectedStableDeliveries = rounds * 3 // 3 stable subscribers x every round
	drained := waitFor(t, 20*time.Second, func() bool { return stableDelivered() >= expectedStableDeliveries })
	t.Logf("BENCH|subscriber_churn|rounds=%d|inconsistent=%d|stable_consumer_delivered=%d|expected=%d|drained=%t",
		rounds, inconsistent, stableDelivered(), expectedStableDeliveries, drained)
	if inconsistent > 0 {
		t.Errorf("fan-out accounting inconsistencies: %d", inconsistent)
	}
	if !drained {
		t.Errorf("stable consumers did not drain %d expected deliveries within 20s (got %d)", expectedStableDeliveries, stableDelivered())
	}
	for _, ec := range consumers {
		ec.Stop()
	}
}
