package benchmarks

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	sdk "meshhub/sdk/go"
)

// TestRes_MultiHub_Sharded measures real horizontal scaling: K separate
// MeshHub processes (the production binary, one per port) sharing one fixed
// topology of 16 services × 8 in-process echo responders, sharded evenly
// across the K hubs, each driven by workersPerHub=32 closed-loop workers
// through its own SDK client. Arms: K=1, 2, 4 (3 s each). Reported per arm:
// aggregate ok RPS, per-hub RPS, total hub-process CPU (from /proc/<pid>/stat
// ticks, calibrated in-arm against exact getrusage seconds — the remote-hub
// scenario's accounting), and scaling efficiency against the K=1 baseline.
//
// MeshHub has no federation: hubs are independent planes with their own
// registries, and a caller must know which hub holds which service (shard-
// aware callers). This scenario measures the aggregate capacity of K
// independent hub processes under fixed per-hub load, and — after the arms —
// demonstrates the federation gap directly: a service registered on hub B is
// invisible to hub A, and a caller on A asking for it gets a clean, instant
// 404 not_found (never a hang, never a queue), while the same request through
// hub B succeeds.
//
// Reading the scaling numbers: every caller, every responder and the
// generator live in ONE test process on ONE machine, and requests rotate
// across 128 instance addresses (the hub push client's connection pool
// re-dials on host switches — the same pathology the capacity ladder
// documents at 1600 hosts). The aggregate therefore saturates on the rig's
// caller side long before the hub processes do: hub cores per message fall
// with K (hubs are nowhere near saturated) while aggregate growth stays
// sub-linear. In production, with callers distributed next to the shards,
// each hub process scales independently on its own machine.
func TestRes_MultiHub_Sharded(t *testing.T) {
	requireBenchEnv(t)

	bin := filepath.Join(t.TempDir(), "meshhub")
	build := exec.Command("go", "build", "-o", bin, "meshhub/cmd/meshhub")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		t.Fatalf("build hub binary: %v", err)
	}

	const (
		numServices     = 16
		instancesPerSvc = 8
		workersPerHub   = 32
		armDuration     = 3 * time.Second
	)
	services := make([]string, numServices)
	for i := range services {
		services[i] = fmt.Sprintf("svc-mh-%d", i)
	}

	var baselineAggRPS float64
	var arm2Clients []*sdk.Client // kept for the federation-gap probe

	for _, k := range []int{1, 2, 4} {
		hubs := make([]*mhHub, k)
		clients := make([]*sdk.Client, k)
		per := numServices / k
		for j := 0; j < k; j++ {
			hubs[j] = startMeshHub(t, bin)
			clients[j] = newClient(t, hubs[j].url)
			shard := services[j*per : (j+1)*per]
			for _, svc := range shard {
				for inst := 0; inst < instancesPerSvc; inst++ {
					startResponder(t, clients[j], responderOpts{
						ServiceID:  svc,
						InstanceID: fmt.Sprintf("inst-%d", inst),
					})
				}
			}
		}
		if k == 2 {
			arm2Clients = clients
		}

		// Discarded warmup for the first arm: the first high-allocation
		// window of the process pays one-time heap-growth costs (see the
		// TLS/direct-vs-hub scenarios); later arms inherit the grown heap.
		if k == 1 {
			runClosedLoop(t, clients[0], loopOpts{
				SourceService:      "svc-mh-warmup",
				DestinationService: services[0],
				Method:             "echo",
				Workers:            workersPerHub,
				Duration:           2 * time.Second,
				DestinationFor: func(w, i int) string {
					return services[(w+i)%numServices]
				},
			})
		}

		label := fmt.Sprintf("multihub_k%d", k)

		// Launch k simultaneous closed loops behind a shared gate; every
		// worker starts within the same instant.
		gate := make(chan struct{})
		type loopRes struct {
			outcomes []callOutcome
			elapsed  time.Duration
		}
		results := make([]loopRes, k)
		var wg sync.WaitGroup
		for j := 0; j < k; j++ {
			wg.Add(1)
			go func(j int) {
				defer wg.Done()
				shard := services[j*per : (j+1)*per]
				start := time.Now()
				out := runClosedLoop(t, clients[j], loopOpts{
					SourceService: fmt.Sprintf("svc-mh-caller-%d", j),
					Method:        "echo",
					Workers:       workersPerHub,
					Duration:      armDuration,
					StartGate:     gate,
					DestinationFor: func(w, i int) string {
						return shard[(w+i)%len(shard)]
					},
				})
				results[j] = loopRes{outcomes: out, elapsed: time.Since(start)}
			}(j)
		}
		time.Sleep(150 * time.Millisecond) // every loop alive, workers gated

		hubTicks0 := make([]float64, k)
		for j := 0; j < k; j++ {
			ticks, err := procRawTicks(hubs[j].pid)
			if err != nil {
				t.Fatalf("%s: hub %d ticks: %v", label, j, err)
			}
			hubTicks0[j] = ticks
		}
		selfTicks0, err := procRawTicks(os.Getpid())
		if err != nil {
			t.Fatalf("%s: self ticks: %v", label, err)
		}
		selfCpu0 := procCpuSeconds(t)

		close(gate)
		wg.Wait()

		hubTicks1 := make([]float64, k)
		for j := 0; j < k; j++ {
			ticks, err := procRawTicks(hubs[j].pid)
			if err != nil {
				t.Fatalf("%s: hub %d ticks: %v", label, j, err)
			}
			hubTicks1[j] = ticks
		}
		selfTicks1, err := procRawTicks(os.Getpid())
		if err != nil {
			t.Fatalf("%s: self ticks: %v", label, err)
		}
		selfCpu1 := procCpuSeconds(t)

		// In-arm tick calibration (remote-hub scenario's method): the arm
		// burns seconds of CPU across many threads, so ΔselfTicks/ΔselfCpu is
		// an exact ticks-per-second rate; each hub's tick delta converts with
		// it.
		dSelfTicks := selfTicks1 - selfTicks0
		dSelfCpu := selfCpu1 - selfCpu0
		if dSelfTicks <= 0 || dSelfCpu <= 0 {
			t.Fatalf("%s: arm produced no measurable CPU delta", label)
		}

		armRPS := make([]float64, k)
		hubCPU := make([]float64, k)
		var totalCPU float64
		var totalOK, totalCompleted, totalMismatch int
		errCodes := map[string]int{}
		var allLat []time.Duration
		for j := 0; j < k; j++ {
			m := mergeOutcomes(results[j].outcomes)
			armRPS[j] = float64(m.ok) / results[j].elapsed.Seconds()
			hubCPU[j] = (hubTicks1[j] - hubTicks0[j]) * dSelfCpu / dSelfTicks
			totalCPU += hubCPU[j]
			totalOK += m.ok
			totalCompleted += m.completed
			totalMismatch += m.mismatch
			for code, n := range m.errCodes {
				errCodes[code] += n
			}
			allLat = append(allLat, m.latencies...)
		}
		sort.Slice(allLat, func(i, j int) bool { return allLat[i] < allLat[j] })
		armElapsed := results[0].elapsed // gated start; per-loop windows ≈ equal
		aggRPS := float64(totalOK) / armElapsed.Seconds()

		if totalMismatch != 0 {
			t.Errorf("%s: payload echo mismatches: %d", label, totalMismatch)
		}
		for code, n := range errCodes {
			t.Errorf("%s: unexpected error %s: %d", label, code, n)
		}
		if totalCompleted != totalOK {
			t.Errorf("%s: completed=%d ok=%d", label, totalCompleted, totalOK)
		}

		perHubP50 := percentile(allLat, 0.50)
		perHubP99 := percentile(allLat, 0.99)
		hubUsPerMsg := totalCPU * 1e6 / float64(max(totalOK, 1))

		scalingAgg, scalingPerHub := 0.0, 0.0
		if k == 1 {
			baselineAggRPS = aggRPS
			t.Logf("BENCH|%s|k=%d|ok_rps=%.0f|p50=%s|p99=%s|hub_cores=%.2f|testproc_cores=%.2f|hub_us_per_msg=%.1f|workers_per_hub=%d|per_hub_rps=%.0f",
				label, k, aggRPS, perHubP50, perHubP99, totalCPU/armElapsed.Seconds(),
				dSelfCpu/armElapsed.Seconds(), hubUsPerMsg, workersPerHub, armRPS[0])
		} else {
			scalingAgg = aggRPS / baselineAggRPS
			var meanPerHub float64
			for j := range armRPS {
				meanPerHub += armRPS[j]
			}
			meanPerHub /= float64(k)
			scalingPerHub = meanPerHub / baselineAggRPS // baseline per-hub = aggregate (k=1)
			t.Logf("BENCH|%s|k=%d|ok_rps=%.0f|p50=%s|p99=%s|hub_cores=%.2f|testproc_cores=%.2f|hub_us_per_msg=%.1f|per_hub_rps=%.0f|scaling_agg=%.2fx|scaling_per_hub=%.2fx",
				label, k, aggRPS, perHubP50, perHubP99, totalCPU/armElapsed.Seconds(),
				dSelfCpu/armElapsed.Seconds(), hubUsPerMsg, meanPerHub, scalingAgg, scalingPerHub)
		}
	}

	// ---- Federation gap probe (hubs from the K=2 arm are still alive) -------
	if arm2Clients == nil {
		t.Fatal("federation probe: K=2 arm clients missing")
	}
	clientA, clientB := arm2Clients[0], arm2Clients[1]

	// Sanity: the canary is registered and healthy on hub B — the same
	// request through B must succeed byte-for-byte.
	startResponder(t, clientB, responderOpts{ServiceID: "svc-mh-canary", InstanceID: "inst-canary"})
	probeCtx, probeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer probeCancel()
	probeEnv := &sdk.MessageEnvelope{
		MessageID:   fmt.Sprintf("mhbench-canary-%d", benchIDSeq.Add(1)),
		Source:      "svc-mh-probe",
		Destination: "svc-mh-canary",
		Method:      "echo",
		Type:        sdk.TypeRequest,
		Payload:     benchPayload,
		TraceID:     "mhbench-canary-trace",
		Timestamp:   time.Now().Unix(),
	}
	respB, errB := clientB.SendRequest(probeCtx, probeEnv)
	if errB != nil {
		t.Fatalf("canary via owning hub B: %v", errB)
	}
	if !bytes.Equal(respB.Payload, probeEnv.Payload) {
		t.Fatal("canary via owning hub B: payload echo mismatch")
	}

	// The gap: hub A does not know hub B's registry. The request must fail
	// with a clean, instant 404 not_found — no hang, no queue, no timeout.
	probeStart := time.Now()
	_, errA := clientA.SendRequest(probeCtx, probeEnv)
	probeLatency := time.Since(probeStart)
	if errA == nil {
		t.Fatal("cross-hub request unexpectedly succeeded — hubs share state?!")
	}
	code := classifyError(errA)
	if code != "404:not_found" {
		t.Errorf("cross-hub request: error %q, want 404:not_found", code)
	}
	if probeLatency > time.Second {
		t.Errorf("cross-hub rejection took %s — expected an instant typed failure", probeLatency)
	}
	var apiErr *sdk.APIError
	if errors.As(errA, &apiErr) {
		t.Logf("BENCH|multihub|federation_gap|status=%d|code=%s|latency=%s|verdict=clean_instant_404_no_federation",
			apiErr.StatusCode, apiErr.Code, probeLatency.Round(time.Microsecond))
	}
	t.Logf("Federation gap: a service registered on hub B is invisible to hub A; the cross-hub request fails fast with %s (%s). MeshHubs do not federate — callers must be shard-aware about which hub holds which service.",
		code, probeLatency.Round(time.Millisecond))
}

// mhHub is one MeshHub binary process: its URL and OS pid (for /proc CPU
// accounting).
type mhHub struct {
	url string
	pid int
}

// startMeshHub launches the production binary on a fresh loopback port with
// production defaults (observe auth, INFO logging discarded), waits for
// /health/ready, and kills it at test cleanup.
func startMeshHub(t *testing.T, bin string) *mhHub {
	t.Helper()
	addr := freeAddr(t)
	cmd := exec.Command(bin)
	cmd.Env = append(os.Environ(), "MESHUB_ADDRESS="+addr)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		t.Fatalf("start hub binary: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	h := &mhHub{url: "http://" + addr, pid: cmd.Process.Pid}

	readyClient := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(15 * time.Second)
	var lastErr error
	for {
		resp, err := readyClient.Get(h.url + "/health/ready")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return h
			}
			lastErr = fmt.Errorf("status %d", resp.StatusCode)
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			t.Fatalf("hub at %s not ready within 15 s: %v", h.url, lastErr)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
