package benchmarks

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"
	"unsafe"

	sj "github.com/GenshIv/silentjson/v2"

	sdk "meshhub/sdk/go"
)

// TestTransport_DirectVsHub isolates MeshHub's own request-path cost by
// running the same exchange two ways against the same echo responder:
//
//	direct: the caller POSTs the envelope JSON straight to the responder's
//	        push endpoint (registered address + sdk.PushPath) — one HTTP
//	        request/response pair.
//	hub:    the caller POSTs the identical envelope to the hub through the
//	        SDK; the hub validates, routes, claims a CAS slot, pushes the
//	        envelope to the same responder endpoint and returns the
//	        responder's response inline — two HTTP request/response pairs.
//
// Both arms share the handler (the SDK PushHandler echo), the payload
// (benchPayload), the pre-built envelope pools, the transport configuration
// (same pool sizes and idle limits), and the same per-call work: serialize
// the envelope (pooled buffer, copy-out — the SDK client's discipline),
// POST, read, parse the response envelope, verify the byte-exact payload
// echo. Latency is measured from before serialization to after parsing in
// both arms, so the difference attributes to MeshHub itself: envelope
// validation, registry routing, the CAS slot claim, the second HTTP hop,
// the response relay, and the middleware/metrics/logging chain.
//
// Points: W=1 (pure per-exchange latency, no queuing) and W=32 (the
// canonical throughput point). Each arm runs 3 s; the hub arm runs after
// the direct arm at every point.
func TestTransport_DirectVsHub(t *testing.T) {
	requireBenchEnv(t)

	h := startHarness(t, harnessOpts{})
	c := newClient(t, h.url)
	r := startResponder(t, c, responderOpts{ServiceID: "svc-echo", InstanceID: "inst-echo"})
	directURL := r.address + sdk.PushPath

	// Transport parity with the SDK client (newClientTransport): same pool
	// sizes, same idle limits, so neither arm is connection-bound by design.
	directClient := &http.Client{Transport: &http.Transport{
		MaxIdleConns:        4096,
		MaxIdleConnsPerHost: 1024,
		IdleConnTimeout:     2 * time.Minute,
	}}
	t.Cleanup(directClient.CloseIdleConnections)

	const pointDuration = 3 * time.Second

	// Warmup: one request per arm so the first point carries no connection
	// setup.
	warm := loopOpts{
		SourceService:      "svc-dvh-caller",
		DestinationService: "svc-echo",
		Method:             "echo",
		Workers:            1,
		RunsPerWorker:      1,
	}
	runClosedLoop(t, c, warm)
	runDirectLoop(t, directClient, directURL, warm)

	// Discarded W=32 warmup window: the first high-allocation window of a
	// process pays one-time heap-growth and page-fault costs (observed on
	// this machine as a throughput dip for whichever W=32 window runs
	// first). Without it the first measured arm would be charged the growth
	// cost and the arm delta would measure the allocator, not MeshHub.
	runClosedLoop(t, c, loopOpts{
		SourceService:      "svc-dvh-caller",
		DestinationService: "svc-echo",
		Method:             "echo",
		Workers:            32,
		Duration:           2 * time.Second,
	})

	for _, w := range []int{1, 32} {
		// ---- direct arm ----------------------------------------------------
		directLabel := fmt.Sprintf("direct_vs_hub_w%d_direct", w)
		directCPU0 := cpuSeconds()
		directMem0 := readMem()
		directStart := time.Now()
		directOut := runDirectLoop(t, directClient, directURL, loopOpts{
			SourceService:      "svc-dvh-caller",
			DestinationService: "svc-echo",
			Method:             "echo",
			Workers:            w,
			Duration:           pointDuration,
		})
		directElapsed := time.Since(directStart)
		directCPU1 := cpuSeconds()
		directMem1 := readMem()
		dm := mergeOutcomes(directOut)
		assertCleanRun(t, directLabel, dm)
		logMerged(t, directLabel, dm, directElapsed)
		logMemDelta(t, directLabel, directCPU0, directCPU1, directMem0, directMem1, directElapsed)

		// ---- hub arm ---------------------------------------------------------
		hubLabel := fmt.Sprintf("direct_vs_hub_w%d_hub", w)
		hubCPU0 := cpuSeconds()
		hubMem0 := readMem()
		hubStart := time.Now()
		hubOut := runClosedLoop(t, c, loopOpts{
			SourceService:      "svc-dvh-caller",
			DestinationService: "svc-echo",
			Method:             "echo",
			Workers:            w,
			Duration:           pointDuration,
		})
		hubElapsed := time.Since(hubStart)
		hubCPU1 := cpuSeconds()
		hubMem1 := readMem()
		hm := mergeOutcomes(hubOut)
		assertCleanRun(t, hubLabel, hm)
		logMerged(t, hubLabel, hm, hubElapsed)
		logMemDelta(t, hubLabel, hubCPU0, hubCPU1, hubMem0, hubMem1, hubElapsed)

		// ---- delta: MeshHub's own price --------------------------------------
		directSecs := directElapsed.Seconds()
		hubSecs := hubElapsed.Seconds()
		directMsgS := float64(dm.ok) / directSecs
		hubMsgS := float64(hm.ok) / hubSecs
		directCPUUsPerMsg := (directCPU1 - directCPU0) * 1e6 / float64(dm.completed)
		hubCPUUsPerMsg := (hubCPU1 - hubCPU0) * 1e6 / float64(hm.completed)
		directAllocPerMsg := float64(directMem1.allocBytes-directMem0.allocBytes) / float64(dm.completed)
		hubAllocPerMsg := float64(hubMem1.allocBytes-hubMem0.allocBytes) / float64(hm.completed)

		dLatP50 := percentile(hm.latencies, 0.50) - percentile(dm.latencies, 0.50)
		dLatP95 := percentile(hm.latencies, 0.95) - percentile(dm.latencies, 0.95)
		dLatP99 := percentile(hm.latencies, 0.99) - percentile(dm.latencies, 0.99)

		t.Logf("BENCH|direct_vs_hub|w=%d|delta|lat_p50_direct=%s|lat_p50_hub=%s|lat_p50_delta=%s|lat_p95_delta=%s|lat_p99_delta=%s|msg_s_direct=%.0f|msg_s_hub=%.0f|cpu_us_per_msg_direct=%.1f|cpu_us_per_msg_hub=%.1f|cpu_us_per_msg_delta=%.1f|alloc_bytes_per_msg_direct=%.0f|alloc_bytes_per_msg_hub=%.0f",
			w,
			percentile(dm.latencies, 0.50), percentile(hm.latencies, 0.50), dLatP50, dLatP95, dLatP99,
			directMsgS, hubMsgS,
			directCPUUsPerMsg, hubCPUUsPerMsg, hubCPUUsPerMsg-directCPUUsPerMsg,
			directAllocPerMsg, hubAllocPerMsg)
		t.Logf("MeshHub own cost at w=%d: +%s p50 latency (direct %s → hub %s), %+.1f µs·core/msg, %+.0f B/msg",
			w, dLatP50, percentile(dm.latencies, 0.50), percentile(hm.latencies, 0.50),
			hubCPUUsPerMsg-directCPUUsPerMsg, hubAllocPerMsg-directAllocPerMsg)
	}
}

// directMarshalPool mirrors the SDK client's pooled serialization buffers so
// the direct arm pays the same per-call marshal cost (pooled scratch +
// copy-out) as the hub arm's SDK client.
var directMarshalPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4096)
		return &b
	},
}

// marshalEnvelopeForDirect serializes env through the same SilentJSON
// envelope registry the SDK uses (stubEnvelopeRegistry is built from
// reflect.TypeOf(sdk.MessageEnvelope{}) — wire-identical output).
func marshalEnvelopeForDirect(env *sdk.MessageEnvelope) []byte {
	p := directMarshalPool.Get().(*[]byte)
	buf := (*p)[:0]
	result := sj.Marshal(env, stubEnvelopeRegistry, buf)
	out := make([]byte, len(result))
	copy(out, result)
	directMarshalPool.Put(p)
	return out
}

// runDirectLoop is runClosedLoop's wire-level twin: the same pre-built
// envelope pools, the same worker structure and the same latency window
// (serialize → POST → read → parse → verify), but the POST goes straight to
// the responder's push endpoint instead of through the hub. Errors are
// labeled "direct:*" (transport, status, invalid_response) so a mixed run
// can never be mistaken for a hub-arm error.
func runDirectLoop(t *testing.T, hc *http.Client, url string, o loopOpts) []callOutcome {
	t.Helper()
	if o.Workers <= 0 {
		t.Fatalf("workers must be > 0")
	}
	if o.Payload == nil {
		o.Payload = benchPayload
	}
	if o.Duration <= 0 && o.RunsPerWorker <= 0 {
		t.Fatalf("either Duration or RunsPerWorker must be set")
	}

	// Identical pool construction to runClosedLoop (same MessageID bases,
	// same fixed timestamp, same cycling): the two arms exchange the same
	// wire envelopes.
	const poolSize = 64
	runTS := time.Now().Unix()
	pools := make([][]*sdk.MessageEnvelope, o.Workers)
	for wk := 0; wk < o.Workers; wk++ {
		base := benchIDSeq.Add(poolSize)
		pool := make([]*sdk.MessageEnvelope, poolSize)
		for i := range pool {
			pool[i] = &sdk.MessageEnvelope{
				MessageID:   fmt.Sprintf("mhbench-%d-%d", base+int64(i), wk),
				Source:      o.SourceService,
				Destination: o.DestinationService,
				Method:      o.Method,
				Type:        sdk.TypeRequest,
				Payload:     o.Payload,
				TraceID:     fmt.Sprintf("mhbench-trace-%d", wk),
				Timestamp:   runTS,
			}
		}
		pools[wk] = pool
	}

	outcomes := make([]callOutcome, o.Workers)
	var wg sync.WaitGroup
	for wk := 0; wk < o.Workers; wk++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			out := &outcomes[workerID]
			out.errCodes = make(map[string]int)
			ctx := context.Background()

			pool := pools[workerID]
			n := 0
			deadline := time.Now().Add(o.Duration)
			for {
				if o.RunsPerWorker > 0 {
					if n >= o.RunsPerWorker {
						return
					}
				} else if time.Now().After(deadline) {
					return
				}
				env := pool[n&(poolSize-1)]

				start := time.Now()
				code, mismatch := directExchange(hc, url, env, o.Payload, ctx)
				latency := time.Since(start)
				if code == "" {
					out.ok++
					out.latencies = append(out.latencies, latency)
					if mismatch {
						out.mismatch++
					}
				} else {
					out.errCodes[code]++
					out.failLatencies = append(out.failLatencies, latency)
				}
				n++
			}
		}(wk)
	}
	wg.Wait()
	return outcomes
}

// directExchange performs one direct push: marshal, POST, read, parse,
// verify. It returns "" on success (with the payload-echo mismatch flag),
// or a "direct:*" error label.
func directExchange(hc *http.Client, url string, env *sdk.MessageEnvelope, wantPayload sdk.RawMessage, ctx context.Context) (errCode string, mismatch bool) {
	body := marshalEnvelopeForDirect(env)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return "direct:transport", false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := hc.Do(req)
	if err != nil {
		return "direct:transport", false
	}
	respBody, readErr := io.ReadAll(resp.Body)
	resp.Body.Close()
	if readErr != nil {
		return "direct:read", false
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Sprintf("direct:%d", resp.StatusCode), false
	}
	rEnv := new(sdk.MessageEnvelope)
	if err := sj.ParseObject(respBody, stubEnvelopeRegistry, unsafe.Pointer(rEnv)); err != nil {
		return "direct:invalid_response", false
	}
	return "", !bytes.Equal(rEnv.Payload, wantPayload)
}
