package benchmarks

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	sdk "meshhub/sdk/go"
)

// TestTransport_FullCycle_SinglePair drives the complete documented exchange
// over real HTTP: caller → POST /v1/messages/request → router → synchronous
// push to the responder's registered address (SDK push server) → business
// response returned as the push call's HTTP response → waiting caller. It
// establishes the correctness baseline (payload echoed byte-for-byte, zero
// mismatches) and the single-pair latency distribution.
func TestTransport_FullCycle_SinglePair(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	r := startResponder(t, c, responderOpts{
		ServiceID:  "svc-bench-fc-resp",
		InstanceID: "inst-0",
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
}

// TestTransport_Throughput_ConcurrencySweep measures closed-loop throughput
// and latency percentiles as the number of concurrent callers grows, pairing
// W callers with W responder instances.
//
// Under the push model each exchange is one synchronous HTTP call from the
// hub to the destination instance's push server: a single instance accepts
// concurrent exchanges (net/http serves each push in its own goroutine), so
// there is no per-destination backpressure and no provisioning cliff — the
// 1x pairing is kept for comparability with the historical logs, and the run
// is strictly zero-error. Payload correctness is asserted strictly (zero
// mismatches, zero errors).
func TestTransport_Throughput_ConcurrencySweep(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	for _, workers := range []int{1, 2, 4, 8, 16, 32, 64} {
		t.Run(fmt.Sprintf("C%d", workers), func(t *testing.T) {
			serviceID := fmt.Sprintf("svc-bench-ts-%d", workers)
			for i := 0; i < workers; i++ {
				instanceID := fmt.Sprintf("inst-%02d", i)
				startResponder(t, c, responderOpts{
					ServiceID:  serviceID,
					InstanceID: instanceID,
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
			assertCleanRun(t, label, m)
		})
	}
}

// TestTransport_MultiInstance_Routing runs a fixed 16-caller closed loop
// against responder services of 16, 32 and 64 instances. It reports two
// things: aggregate throughput is caller-bound (it plateaus once instances >=
// callers, because the 16 concurrent callers — not the instance count — cap
// the exchange rate), and round-robin spreads delivery evenly across
// instances, including over-provisioned ones (fairness max/min ≈ 1 even at 64
// instances for 16 callers). Under the push model there is no per-destination
// busy rejection: every routed request is pushed to a healthy instance and
// answered, so the run is strictly zero-error.
func TestTransport_MultiInstance_Routing(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	for _, nInst := range []int{16, 32, 64} {
		t.Run(fmt.Sprintf("I%d", nInst), func(t *testing.T) {
			serviceID := fmt.Sprintf("svc-bench-mi-%d", nInst)
			var responders []*responder
			for i := 0; i < nInst; i++ {
				instanceID := fmt.Sprintf("inst-%02d", i)
				responders = append(responders, startResponder(t, c, responderOpts{
					ServiceID:  serviceID,
					InstanceID: instanceID,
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
			assertCleanRun(t, label, m)
		})
	}
}

// TestTransport_CoreSaturation is the "engage all cores" measurement. Under
// the push model a destination instance accepts concurrent exchanges (each
// push is served in its own HTTP goroutine), and the hub processes each
// request inline in its handler goroutine — parallel CPU work appears as
// soon as several independent exchanges are in flight.
//
// This scenario spreads load across N independent services, each with its own
// responder instance and its own pool of M closed-loop callers. For every N
// in {1,2,4,8,16,32} it records: aggregate RPS, p50/p99 latency, error rate,
// per-service delivery fairness, and process CPU cores-equivalent. The
// question it answers: does aggregate throughput and core utilization scale
// with independent parallelism (toward 32 cores), or does it hit a shared
// wall first — the registry RWMutex on every route, GC, or loopback syscall
// throughput?
//
// M=2 is the provisioning kept from the mailbox(1) era (two callers filled
// handoff+processing); under push it is a conservative offered load, kept for
// comparability with the historical logs.
//
// Run with the default GOMAXPROCS (= nproc). Compare cpu_cores across N: if it
// stays flat regardless of N, the workload is not providing parallel work; if
// it climbs toward the core count, cores are being engaged and the wall (if
// any) is elsewhere.
func TestTransport_CoreSaturation(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	const (
		callersPerSvc = 2
		runDuration   = 6 * time.Second
	)

	for _, nSvc := range []int{1, 2, 4, 8, 16, 32} {
		t.Run(fmt.Sprintf("N%d", nSvc), func(t *testing.T) {
			// N independent services, each with one responder instance. Unique
			// per-level IDs avoid generation/queue reuse across levels.
			responders := make([]*responder, 0, nSvc)
			for g := 0; g < nSvc; g++ {
				svc := fmt.Sprintf("svc-sat-%d-%d", nSvc, g)
				responders = append(responders, startResponder(t, c, responderOpts{
					ServiceID:  svc,
					InstanceID: "inst-0",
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

// TestTransport_Publish_Fanout measures event publication throughput and
// per-subscriber fan-out delivery for 1, 10 and 50 subscriber instances.
// Pub/sub is unchanged by the push architecture: events are enqueued to each
// subscriber's queue and drained by long polling — the consumers below count
// drained events.
func TestTransport_Publish_Fanout(t *testing.T) {
	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)

	for _, nSubs := range []int{1, 10, 50} {
		t.Run(fmt.Sprintf("S%d", nSubs), func(t *testing.T) {
			serviceID := fmt.Sprintf("svc-bench-sub-%d", nSubs)
			topic := fmt.Sprintf("bench-topic-%d", nSubs)
			var consumers []*eventConsumer
			for i := 0; i < nSubs; i++ {
				instanceID := fmt.Sprintf("inst-%02d", i)
				registerHealthy(t, c, serviceID, instanceID)
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				if _, err := c.Subscribe(ctx, serviceID, instanceID, topic); err != nil {
					cancel()
					t.Fatalf("subscribe %s/%s: %v", serviceID, instanceID, err)
				}
				cancel()
				// A 5 s window keeps idle polling cheap; the queue wakeup
				// channel makes delivery latency independent of the window.
				consumers = append(consumers, startEventConsumer(t, c, serviceID, instanceID, 5*time.Second))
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
				for _, ec := range consumers {
					total += ec.delivered.Load()
				}
				return total >= int64(events*nSubs)
			})
			drainElapsed := time.Since(drainStart)

			t.Logf("BENCH|publish_fanout_s%d|published=%d|publish_failed=%d|pub_rps=%.1f|pub_latency_avg=%s|drained=%t|drain_time=%s|subscribers=%d",
				nSubs, published, failed, float64(published)/pubElapsed.Seconds(),
				pubElapsed/time.Duration(max(published, 1)), drained, drainElapsed.Round(time.Millisecond), nSubs)
			logMemDelta(t, fmt.Sprintf("publish_fanout_s%d", nSubs), cpuBefore, cpuSeconds(), memBefore, readMem(), pubElapsed+drainElapsed)
			for _, ec := range consumers {
				ec.Stop()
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

	startResponder(t, c, responderOpts{
		ServiceID:  "svc-bench-ec-resp",
		InstanceID: "inst-0",
	})
	// A service whose only instance registered but never heartbeated: the
	// router's healthy filter finds no target (no_healthy_instances).
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	unhealthyGen, err := c.Register(ctx, sdk.RegisterRequest{
		ServiceID:  "svc-bench-ec-nohealthy",
		InstanceID: "inst-nohb",
		Name:       "svc-bench-ec-nohealthy",
		Version:    "bench",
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
