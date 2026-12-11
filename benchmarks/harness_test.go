// Package benchmarks contains reproducible load-test and benchmark scenarios
// for MeshHub. Every scenario drives the real server stack end to end:
// core.NewCore() + the real HTTP transport (internal/transport/http) + the
// real SDK client (sdk/go) over loopback TCP. No component is mocked and no
// wire contract is bypassed; serialization stays on SilentJSON everywhere
// (the SDK and the server both use SilentJSON registries).
//
// Scenarios are gated behind MESHBENCH=1 so the standard `go test ./...`
// check stays fast:
//
//	MESHBENCH=1 go test ./benchmarks -run TestTransport -v -timeout 30m
//
// Baseline configuration: the harness logger writes to io.Discard and no
// observability processor is attached. This isolates transport/core cost;
// the logging/observability price is measured separately by the A/B
// scenarios in observability_cost_test.go (which wire the logger and the
// processor exactly as cmd/meshhub/main.go does).
//
// Server configuration is DefaultServerConfig() (WriteTimeout 30s, poll
// default 30s, event-queue capacity 1000 — the request path never queues,
// it hands off into a mailbox(1) per instance — memory budget 512 MB,
// pending bound 10000, registry caps 1000 services / 100 instances per
// service / 10000 total). Caller-side HTTP clients use a tuned transport (idle connections
// raised from the SDK default of 2 per host) so connection churn is a client
// artifact, not a measured one; the server side is untouched.
package benchmarks

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"runtime"
	"runtime/metrics"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"meshhub/internal/core"
	"meshhub/internal/logging"
	"meshhub/internal/observability"
	httptransport "meshhub/internal/transport/http"
	sdk "meshhub/sdk/go"
)

// benchEnvVar gates every scenario. Scenarios skip (not fail) when unset.
const benchEnvVar = "MESHBENCH"

// benchPayload is the fixed request payload used across scenarios: 256 bytes
// of JSON-shaped content, shared read-only by all workers.
var benchPayload = sdk.RawMessage([]byte(`{"bench":true,"pad":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}`))

// benchIDSeq reserves globally unique MessageID ranges across every scenario.
// The server keys pending requests by MessageID alone (PendingRegistry.Register
// overwrites duplicates), so concurrently running caller loops — e.g. the
// uneven-load test, where two loops both build worker-0 pools — would
// otherwise emit identical IDs and silently clobber each other's correlation
// entries. Each pool takes one atomic base reservation.
var benchIDSeq atomic.Int64

func requireBenchEnv(t *testing.T) {
	t.Helper()
	if os.Getenv(benchEnvVar) != "1" {
		t.Skipf("set %s=1 to run MeshHub benchmark scenarios", benchEnvVar)
	}
}

// freeAddr reserves an ephemeral loopback port and returns it as a host:port
// string. The listener is closed immediately; the server binds the port
// afterwards (a negligible race window, mitigated by sequential test runs).
func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatalf("close reserved port: %v", err)
	}
	return addr
}

// harnessOpts configures startHarness. The zero value gives the baseline
// configuration: logger to io.Discard, no observability processor, default
// server timeouts.
type harnessOpts struct {
	// LogWriter receives every log record. nil means io.Discard.
	LogWriter io.Writer
	// WithProcessor mirrors cmd/meshhub/main.go: a processor is attached to
	// the logger as a sink and to the server config (observability routes).
	WithProcessor bool
	// WriteTimeout overrides the server write timeout when > 0.
	WriteTimeout time.Duration
}

type harness struct {
	url       string
	core      *core.CoreImpl
	server    *httptransport.Server
	processor *observability.Processor // nil unless WithProcessor
}

// startHarness boots a full MeshHub instance (core + HTTP transport) on a
// fresh loopback port and registers cleanup that stops both.
func startHarness(t *testing.T, opts harnessOpts) *harness {
	t.Helper()
	requireBenchEnv(t)

	logWriter := opts.LogWriter
	if logWriter == nil {
		logWriter = io.Discard
	}
	logger := logging.New(logWriter, logging.LevelInfo)

	cfg := httptransport.DefaultServerConfig()
	cfg.Address = freeAddr(t)
	if opts.WriteTimeout > 0 {
		cfg.WriteTimeout = opts.WriteTimeout
	}

	var processor *observability.Processor
	if opts.WithProcessor {
		processor = observability.NewProcessor(0)
		logger.SetSink(processor.Add)
		cfg.Processor = processor
	}

	coreInstance := core.NewCore()
	startCtx, startCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer startCancel()
	if err := coreInstance.Start(startCtx); err != nil {
		t.Fatalf("core start: %v", err)
	}

	srv := httptransport.NewServer(coreInstance, cfg, logger)
	startErr := make(chan error, 1)
	go func() { startErr <- srv.Start() }()

	h := &harness{
		url:       "http://" + cfg.Address,
		core:      coreInstance,
		server:    srv,
		processor: processor,
	}
	waitReady(t, h.url)

	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = srv.Stop(stopCtx)
		_ = coreInstance.Stop(stopCtx)
		select {
		case err := <-startErr:
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				t.Logf("server stopped with error: %v", err)
			}
		default:
		}
	})
	return h
}

// waitReady polls /health/ready until the server answers or the deadline
// passes.
func waitReady(t *testing.T, baseURL string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	client := &http.Client{Timeout: 2 * time.Second}
	for time.Now().Before(deadline) {
		resp, err := client.Get(baseURL + "/health/ready")
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
			_ = body
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("server at %s not ready within 15s", baseURL)
}

// newClient builds an SDK client with a connection-pool-tuned transport.
// The SDK default (&http.Client{} → http.DefaultTransport) keeps only 2 idle
// connections per host, which would add connection churn at benchmark
// concurrency levels; raising the pool isolates server behavior.
func newClient(t *testing.T, baseURL string) *sdk.Client {
	t.Helper()
	transport := &http.Transport{
		MaxIdleConns:        4096,
		MaxIdleConnsPerHost: 1024,
		IdleConnTimeout:     2 * time.Minute,
	}
	c, err := sdk.NewClient(baseURL, sdk.WithHTTPClient(&http.Client{Transport: transport}))
	if err != nil {
		t.Fatalf("sdk client: %v", err)
	}
	return c
}

// registerHealthy registers an instance, sends the immediate heartbeat (the
// router only selects StateHealthy instances), and keeps the instance healthy
// with periodic heartbeats until the test ends.
func registerHealthy(t *testing.T, c *sdk.Client, serviceID, instanceID string, methods ...string) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := c.Register(ctx, sdk.RegisterRequest{
		ServiceID:  serviceID,
		InstanceID: instanceID,
		Name:       serviceID,
		Version:    "bench",
		Address:    "bench://localhost",
		Methods:    methods,
	})
	if err != nil {
		t.Fatalf("register %s/%s: %v", serviceID, instanceID, err)
	}
	generation := resp.Generation

	hbCtx, hbCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if _, err := c.Heartbeat(hbCtx, serviceID, instanceID, generation); err != nil {
		hbCancel()
		t.Fatalf("initial heartbeat %s/%s: %v", serviceID, instanceID, err)
	}
	hbCancel()

	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				hbCtx, hbCancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, _ = c.Heartbeat(hbCtx, serviceID, instanceID, generation)
				hbCancel()
			}
		}
	}()
	return generation
}

// ---------------------------------------------------------------------------
// Responder: the receiver side of a real request/response exchange. It runs
// the documented SDK poll loop, echoes every delivered request back as a
// response envelope, and counts outcomes.
// ---------------------------------------------------------------------------

type responderOpts struct {
	ServiceID  string
	InstanceID string
	// Window is the SDK poll window passed to every Poll call. It must be
	// explicit: the scenario semantics depend on it (see the long-poll
	// latency scenario for why).
	Window time.Duration
	// AutoStart, when false, delays the poll loop until Start() is called
	// (used to let handed-off requests wait in the mailbox and observe
	// delivery/orphan behavior).
	AutoStart bool
	// EnqueueMark, when non-nil, is stamped by the test just before it sends
	// a request; the responder records receipt lag against it (single
	// in-flight probe scenarios).
	EnqueueMark *atomic.Int64
}

type responder struct {
	serviceID  string
	instanceID string

	delivered    atomic.Int64
	orphans      atomic.Int64 // responses that came back 404 unknown_pending
	pollTimeouts atomic.Int64 // polls that returned 408 (normal idle outcome)
	errors       atomic.Int64 // any other poll/delivery failure
	lastPollNs   atomic.Int64 // duration of the most recent poll, nanoseconds
	receiptLagNs atomic.Int64 // lag of the most recent receipt against EnqueueMark
	stopOnce     sync.Once
	startOnce    sync.Once
	stopCh       chan struct{}
	startCh      chan struct{}
	doneCh       chan struct{}
	// pollBaseCtx bounds every in-flight Poll. Stop cancels it: a poller
	// parked server-side waits out the full window (up to 25 s) for a message
	// that will never come, and without the cancel, test cleanup blocks for
	// the window duration per responder.
	pollBaseCtx    context.Context
	pollBaseCancel context.CancelFunc
}

func startResponder(t *testing.T, c *sdk.Client, o responderOpts) *responder {
	t.Helper()
	if o.Window <= 0 {
		t.Fatalf("responder window must be explicit")
	}
	r := &responder{
		serviceID:  o.ServiceID,
		instanceID: o.InstanceID,
		stopCh:     make(chan struct{}),
		startCh:    make(chan struct{}),
		doneCh:     make(chan struct{}),
	}
	r.pollBaseCtx, r.pollBaseCancel = context.WithCancel(context.Background())
	go r.run(c, o)
	if o.AutoStart {
		r.Start()
	}
	t.Cleanup(r.Stop)
	return r
}

// Start releases a responder created with AutoStart=false. It is idempotent;
// combining AutoStart=true with an explicit Start() call is safe.
func (r *responder) Start() {
	r.startOnce.Do(func() { close(r.startCh) })
}

// Stop halts the poll loop and waits for it to exit. It cancels the
// in-flight poll so a responder parked server-side for the full window is
// released immediately instead of blocking cleanup for the window duration.
func (r *responder) Stop() {
	r.stopOnce.Do(func() {
		close(r.stopCh)
		r.pollBaseCancel()
	})
	select {
	case <-r.doneCh:
	case <-time.After(15 * time.Second):
	}
}

func (r *responder) run(c *sdk.Client, o responderOpts) {
	select {
	case <-r.startCh:
	case <-r.stopCh:
		return
	}
	defer close(r.doneCh)

	// Pre-built response envelope: allocated once, per-delivery work is field
	// copies only. MessageID is a static constant — the hub correlates
	// responses by ParentID alone (internal/messaging/impl.go DeliverResponse)
	// and the SDK only requires message_id to be non-empty; the Timestamp is
	// fixed at construction for the same reason (the hub does not validate
	// response timestamps, the SDK only requires non-zero).
	respEnv := &sdk.MessageEnvelope{
		MessageID: "mhbench-resp",
		Source:    r.serviceID,
		Type:      sdk.TypeResponse,
		Timestamp: time.Now().Unix(),
	}

	for {
		select {
		case <-r.stopCh:
			return
		default:
		}

		// No client-side deadlines: the poll runs on the stop-cancelable base
		// context; the server bounds the long-poll window itself (and answers
		// 408 when it expires). Stop cancels the base context, releasing any
		// parked poll immediately.
		pollStart := time.Now()
		env, err := c.Poll(r.pollBaseCtx, r.serviceID, r.instanceID, o.Window)
		r.lastPollNs.Store(time.Since(pollStart).Nanoseconds())

		if err != nil {
			// Stop cancels the base context: the in-flight Poll aborts with
			// an error — exit quietly instead of counting it.
			select {
			case <-r.stopCh:
				return
			default:
			}
			var apiErr *sdk.APIError
			if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusRequestTimeout {
				// 408 is the documented normal idle outcome.
				r.pollTimeouts.Add(1)
				continue
			}
			r.errors.Add(1)
			select {
			case <-r.stopCh:
				return
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}

		r.delivered.Add(1)
		if o.EnqueueMark != nil {
			if mark := o.EnqueueMark.Load(); mark > 0 {
				r.receiptLagNs.Store(time.Now().UnixNano() - mark)
			}
		}

		// ParentID is the hub's pending key — the one field a response must
		// carry per delivery. Everything else is a zero-allocation field copy
		// from the delivered request; no concatenation, no clock reads.
		respEnv.ParentID = env.MessageID
		respEnv.TraceID = env.TraceID
		respEnv.Destination = env.Source
		respEnv.Method = env.Method
		respEnv.Payload = env.Payload
		_, derr := c.DeliverResponse(r.pollBaseCtx, respEnv)
		if derr != nil {
			var apiErr *sdk.APIError
			if errors.As(derr, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
				// The matching pending request is gone (caller timed out or
				// cancelled): the response is an orphan.
				r.orphans.Add(1)
				continue
			}
			r.errors.Add(1)
		}
	}
}

// ---------------------------------------------------------------------------
// Closed-loop callers: each worker sends one request at a time and records
// per-request latency in its own slice (no shared mutation on the hot path).
// ---------------------------------------------------------------------------

type loopOpts struct {
	SourceService      string
	DestinationService string
	Method             string
	Workers            int
	// Duration bounds the run; runsPerWorker=0 means time-bounded.
	Duration      time.Duration
	RunsPerWorker int
	// CallTimeout, when > 0, bounds calls with a context deadline. Every load
	// scenario leaves it zero and runs on a plain context.Background(); only
	// the fault-injection scenarios that measure caller abandonment set it.
	CallTimeout time.Duration
	Payload     sdk.RawMessage
	// StartGate, when non-nil, is closed to release all workers at once
	// (burst scenarios).
	StartGate chan struct{}
	// DestinationFor, when non-nil, selects the destination per call
	// instead of the fixed DestinationService (fan-out scenarios): it is
	// called with the worker ID and the call index within that worker.
	DestinationFor func(workerID, callIndex int) string
}

type callOutcome struct {
	latencies     []time.Duration
	failLatencies []time.Duration
	ok            int
	mismatch      int // payload echo verification failures
	errCodes      map[string]int
}

// classifyError maps a SendRequest error onto a stable benchmark label.
func classifyError(err error) string {
	var apiErr *sdk.APIError
	if errors.As(err, &apiErr) {
		return fmt.Sprintf("%d:%s", apiErr.StatusCode, apiErr.Code)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "client:deadline"
	}
	if errors.Is(err, context.Canceled) {
		return "client:cancelled"
	}
	return "client:other"
}

func runClosedLoop(t *testing.T, c *sdk.Client, o loopOpts) []callOutcome {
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

	// Requests are fully pre-built here, before any worker starts: a
	// per-worker pool of ready-to-send envelopes carrying pre-assigned unique
	// MessageIDs, destinations, trace IDs and one fixed timestamp. The
	// measured loop below contains no generation of any kind — no Sprintf, no
	// integer formatting, no clock reads beyond the run-window check — it
	// only picks the next envelope from the pool and sends it. Pool cycling
	// is safe: each worker is strictly sequential (one in-flight request),
	// the hub removes the pending entry when a request completes or fails,
	// and MessageID bases are reserved atomically so concurrently running
	// loops never collide.
	const poolSize = 64
	runTS := time.Now().Unix()
	pools := make([][]*sdk.MessageEnvelope, o.Workers)
	for w := 0; w < o.Workers; w++ {
		base := benchIDSeq.Add(poolSize)
		pool := make([]*sdk.MessageEnvelope, poolSize)
		for i := range pool {
			dest := o.DestinationService
			if o.DestinationFor != nil {
				dest = o.DestinationFor(w, i)
			}
			pool[i] = &sdk.MessageEnvelope{
				MessageID:   fmt.Sprintf("mhbench-%d-%d", base+int64(i), w),
				Source:      o.SourceService,
				Destination: dest,
				Method:      o.Method,
				Type:        sdk.TypeRequest,
				Payload:     o.Payload,
				TraceID:     fmt.Sprintf("mhbench-trace-%d", w),
				Timestamp:   runTS,
			}
		}
		pools[w] = pool
	}

	outcomes := make([]callOutcome, o.Workers)
	var wg sync.WaitGroup
	for w := 0; w < o.Workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			if o.StartGate != nil {
				<-o.StartGate
			}
			out := &outcomes[workerID]
			out.errCodes = make(map[string]int)

			// Plain context, no deadlines: CallTimeout is set only by the
			// fault-injection scenarios that measure caller abandonment
			// (the hub has no server-side pending reaper, so without a
			// client deadline an abandoned request would block forever).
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
				if o.RunsPerWorker > 0 {
					if n >= o.RunsPerWorker {
						return
					}
				} else if time.Now().After(deadline) {
					return
				}
				env := pool[n&(poolSize-1)]

				start := time.Now()
				resp, err := c.SendRequest(ctx, env)
				latency := time.Since(start)
				if err == nil {
					out.ok++
					out.latencies = append(out.latencies, latency)
					// Echo verification without the []byte→string copies:
					// bytes.Equal compares in place, allocation-free.
					if !bytes.Equal(resp.Payload, o.Payload) {
						out.mismatch++
					}
				} else {
					out.errCodes[classifyError(err)]++
					out.failLatencies = append(out.failLatencies, latency)
				}
				n++
			}
		}(w)
	}
	wg.Wait()
	return outcomes
}

type mergedStats struct {
	completed     int
	ok            int
	mismatch      int
	errCodes      map[string]int
	latencies     []time.Duration // successful requests only
	failLatencies []time.Duration
}

func mergeOutcomes(outcomes []callOutcome) mergedStats {
	m := mergedStats{errCodes: make(map[string]int)}
	for i := range outcomes {
		m.completed += len(outcomes[i].latencies) + len(outcomes[i].failLatencies)
		m.ok += outcomes[i].ok
		m.mismatch += outcomes[i].mismatch
		m.latencies = append(m.latencies, outcomes[i].latencies...)
		m.failLatencies = append(m.failLatencies, outcomes[i].failLatencies...)
		for code, n := range outcomes[i].errCodes {
			m.errCodes[code] += n
		}
	}
	sort.Slice(m.latencies, func(i, j int) bool { return m.latencies[i] < m.latencies[j] })
	sort.Slice(m.failLatencies, func(i, j int) bool { return m.failLatencies[i] < m.failLatencies[j] })
	return m
}

func percentile(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(q * float64(len(sorted)-1))
	return sorted[idx]
}

// logMerged emits the BENCH| result lines consumed when writing the
// benchmark report.
func logMerged(t *testing.T, label string, m mergedStats, elapsed time.Duration) {
	t.Helper()
	if elapsed <= 0 {
		elapsed = time.Nanosecond
	}
	total := float64(m.completed) / elapsed.Seconds()
	okRPS := float64(m.ok) / elapsed.Seconds()
	t.Logf("BENCH|%s|completed=%d|ok=%d|mismatch=%d|elapsed=%s|rps=%.1f|ok_rps=%.1f",
		label, m.completed, m.ok, m.mismatch, elapsed.Round(time.Millisecond), total, okRPS)
	if len(m.latencies) > 0 {
		t.Logf("BENCH|%s|ok_latency|p50=%s|p95=%s|p99=%s|max=%s",
			label,
			percentile(m.latencies, 0.50), percentile(m.latencies, 0.95),
			percentile(m.latencies, 0.99), m.latencies[len(m.latencies)-1])
	}
	if len(m.failLatencies) > 0 {
		t.Logf("BENCH|%s|fail_latency|p50=%s|p95=%s|p99=%s|max=%s",
			label,
			percentile(m.failLatencies, 0.50), percentile(m.failLatencies, 0.95),
			percentile(m.failLatencies, 0.99), m.failLatencies[len(m.failLatencies)-1])
	}
	for _, code := range sortedKeys(m.errCodes) {
		t.Logf("BENCH|%s|err|%s|%d", label, code, m.errCodes[code])
	}
}

// assertCleanRun enforces the correctness contract of a measured run: zero
// payload mismatches and zero non-busy errors. Sporadic destination_busy is
// tolerated up to maxBusyRate of completed requests and logged with its exact
// rate: at 4x provisioning a sustained closed loop still measures 0.0001-0.023%
// busy (RR drift — completion order diverges from handoff order — plus
// scheduler latency on a loaded machine), so a strict zero-error assertion is
// not robust over multi-hundred-thousand-request runs. The guard catches
// provisioning regressions (1x provisioning measures 0.2-9% busy) and real
// faults, not ordinary drift variance.
func assertCleanRun(t *testing.T, label string, m mergedStats, maxBusyRate float64) {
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
	if busy > 0 {
		rate := float64(busy) / float64(max(m.completed, 1))
		t.Logf("BENCH|%s|busy_rejected=%d|busy_rate=%.4f%%", label, busy, 100*rate)
		if rate > maxBusyRate {
			t.Errorf("%s: destination_busy rate %.4f%% exceeds %.2f%% (provisioning regression?)",
				label, 100*rate, 100*maxBusyRate)
		}
	}
}

func sortedKeys(m map[string]int) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// ---------------------------------------------------------------------------
// Process-level measurement helpers (CPU time via runtime/metrics, memory
// and GC via runtime.ReadMemStats).
// ---------------------------------------------------------------------------

var cpuSamples = []metrics.Sample{
	{Name: "/cpu/classes/user:cpu-seconds"},
	{Name: "/cpu/classes/system:cpu-seconds"},
}

// cpuSeconds sums user+system CPU seconds across the process. Returns 0 when
// the runtime does not expose the samples (the report notes the Go version).
func cpuSeconds() float64 {
	metrics.Read(cpuSamples)
	var total float64
	for _, s := range cpuSamples {
		if s.Value.Kind() == metrics.KindFloat64 {
			total += s.Value.Float64()
		}
	}
	return total
}

type memSnapshot struct {
	allocBytes   uint64 // cumulative bytes allocated
	heapAlloc    uint64 // bytes of allocated heap objects
	numGC        uint32
	pauseTotalNs uint64
	goroutines   int
	heapObjects  uint64
	sysBytes     uint64
}

func readMem() memSnapshot {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return memSnapshot{
		allocBytes:   ms.TotalAlloc,
		heapAlloc:    ms.HeapAlloc,
		numGC:        ms.NumGC,
		pauseTotalNs: ms.PauseTotalNs,
		goroutines:   runtime.NumGoroutine(),
		heapObjects:  ms.HeapObjects,
		sysBytes:     ms.Sys,
	}
}

// logMemDelta emits CPU and memory/GC deltas for a labeled measurement
// window. cpuBefore/cpuAfter come from cpuSeconds(); before/after from
// readMem().
func logMemDelta(t *testing.T, label string, cpuBefore, cpuAfter float64, before, after memSnapshot, elapsed time.Duration) {
	t.Helper()
	secs := elapsed.Seconds()
	if secs <= 0 {
		secs = 1e-9
	}
	cpuSecs := cpuAfter - cpuBefore
	t.Logf("BENCH|%s|cpu_seconds=%.3f|cpu_cores_equiv=%.2f", label, cpuSecs, cpuSecs/secs)
	t.Logf("BENCH|%s|alloc_total_gb=%.2f|alloc_per_s=%.0f|heap_alloc_mb=%.1f|heap_delta_mb=%.1f|gc_cycles=%d|gc_pause_total_ms=%.1f|goroutines=%d",
		label,
		float64(after.allocBytes-before.allocBytes)/1e9,
		float64(after.allocBytes-before.allocBytes)/secs,
		float64(after.heapAlloc)/1e6,
		float64(int64(after.heapAlloc)-int64(before.heapAlloc))/1e6,
		after.numGC-before.numGC,
		float64(after.pauseTotalNs-before.pauseTotalNs)/1e6,
		after.goroutines)
}

// scrapeQueueDepth reads meshhub_queue_depth from /metrics. Returns -1 when
// the metric line is absent.
func scrapeQueueDepth(t *testing.T, baseURL string) float64 {
	t.Helper()
	resp, err := http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("scrape /metrics: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	for _, line := range strings.Split(string(body), "\n") {
		if strings.HasPrefix(line, "meshhub_queue_depth") {
			fields := strings.Fields(line)
			if len(fields) == 2 {
				v, err := strconv.ParseFloat(fields[1], 64)
				if err == nil {
					return v
				}
			}
		}
	}
	return -1
}

// scrapeCounter reads a Prometheus counter/gauge value by metric name from
// /metrics. Returns -1 when absent.
func scrapeCounter(t *testing.T, baseURL, metric string) float64 {
	t.Helper()
	resp, err := http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("scrape /metrics: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	for _, line := range strings.Split(string(body), "\n") {
		if strings.HasPrefix(line, metric+" ") || strings.HasPrefix(line, metric+"{") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
				if err == nil {
					return v
				}
			}
		}
	}
	return -1
}
