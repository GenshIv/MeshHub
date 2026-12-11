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
// Server configuration is DefaultServerConfig() (WriteTimeout 30s, event-poll
// default 30s, event-queue capacity 1000 — the request path never queues:
// each request is pushed synchronously to the destination instance's
// registered address, bounded by the in-flight capacity array — memory budget
// 512 MB, registry caps 1000 services / 100 instances per service / 10000
// total). Caller-side HTTP clients use a tuned transport (idle connections
// raised from the SDK default of 2 per host) so connection churn is a client
// artifact, not a measured one; the server side is untouched.
//
// NOTE (2026-12-11): the request/response delivery model changed from pull
// (mailbox(1) + long-poll handoff + DeliverResponse) to synchronous push.
// Scenarios that measured the old model's per-destination backpressure
// (destination_busy), orphan responses, or blocked-poll delivery latency were
// removed with the mechanisms; capacity shedding is now the fixed CAS slot
// array (capacity_exhausted), covered by unit tests rather than load
// simulation. This suite was re-baselined for the push architecture —
// canonical medians of 3 full-suite runs (21/21 PASS each) are in
// docs/07-performance.md, which also keeps the mailbox/queue-era numbers as
// historical baselines.
package benchmarks

import (
	"bytes"
	"context"
	"crypto/tls"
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
// MessageIDs are informational under the push architecture (correlation
// happens through the synchronous push call, not through any registry key),
// but unique IDs keep logs and traces distinguishable when scenarios run
// concurrently. Each pool takes one atomic base reservation.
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
	// CoreOpts are forwarded to core.NewCore (request-path knobs, push
	// client injection). The zero value gives production defaults.
	CoreOpts []core.CoreOption
	// TLS, when non-nil, serves the hub's handler chain on a TLS listener
	// instead of plain HTTP. The harness URL becomes https://.
	TLS *tls.Config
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

	coreInstance := core.NewCore(opts.CoreOpts...)
	startCtx, startCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer startCancel()
	if err := coreInstance.Start(startCtx); err != nil {
		t.Fatalf("core start: %v", err)
	}

	srv := httptransport.NewServer(coreInstance, cfg, logger)
	startErr := make(chan error, 1)
	scheme := "http"
	var tlsSrv *http.Server
	if opts.TLS != nil {
		ln, err := net.Listen("tcp", cfg.Address)
		if err != nil {
			t.Fatalf("tls listen: %v", err)
		}
		tlsSrv = &http.Server{Handler: srv.Handler(), TLSConfig: opts.TLS, ReadHeaderTimeout: 5 * time.Second}
		go func() { startErr <- tlsSrv.ServeTLS(ln, "", "") }()
		scheme = "https"
	} else {
		go func() { startErr <- srv.Start() }()
	}

	h := &harness{
		url:       scheme + "://" + cfg.Address,
		core:      coreInstance,
		server:    srv,
		processor: processor,
	}
	waitReady(t, h.url, opts.TLS)

	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if tlsSrv != nil {
			_ = tlsSrv.Shutdown(stopCtx)
		}
		_ = srv.Stop(stopCtx) // nil-safe: no-op when Start was never called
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
// passes. tlsCfg, when non-nil, marks the endpoint as self-signed TLS (the
// probe trusts any certificate — scenario plumbing, not a security choice).
func waitReady(t *testing.T, baseURL string, tlsCfg *tls.Config) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	client := &http.Client{Timeout: 2 * time.Second}
	if tlsCfg != nil {
		client.Transport = &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	}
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
	return newClientTransport(t, baseURL, nil)
}

// newClientTransport is newClient with an optional TLS trust override: a
// non-nil tlsCfg makes the client accept the scenarios' self-signed loopback
// certificates, so TLS measurements cover crypto cost, not certificate
// plumbing.
func newClientTransport(t *testing.T, baseURL string, tlsCfg *tls.Config) *sdk.Client {
	t.Helper()
	transport := &http.Transport{
		MaxIdleConns:        4096,
		MaxIdleConnsPerHost: 1024,
		IdleConnTimeout:     2 * time.Minute,
	}
	if tlsCfg != nil {
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	}
	c, err := sdk.NewClient(baseURL, sdk.WithHTTPClient(&http.Client{Transport: transport}))
	if err != nil {
		t.Fatalf("sdk client: %v", err)
	}
	return c
}

// registerInstance registers an instance, sends the immediate heartbeat (the
// router only selects StateHealthy instances), and keeps the instance healthy
// with periodic heartbeats until the test ends. It returns the
// server-assigned generation. address is the push target advertised to the
// hub — the base URL the hub POSTs routed requests to; pass "" for instances
// that receive no request traffic (publishers, event-only subscribers).
func registerInstance(t *testing.T, c *sdk.Client, serviceID, instanceID, address string, methods []string) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := c.Register(ctx, sdk.RegisterRequest{
		ServiceID:  serviceID,
		InstanceID: instanceID,
		Name:       serviceID,
		Version:    "bench",
		Address:    address,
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

// registerHealthy registers an instance that receives no pushed request
// traffic (publishers, event-only subscribers, routing-failure probes).
func registerHealthy(t *testing.T, c *sdk.Client, serviceID, instanceID string, methods ...string) int64 {
	t.Helper()
	return registerInstance(t, c, serviceID, instanceID, "", methods)
}

// ---------------------------------------------------------------------------
// Responder: the receiver side of a real request/response exchange. Under
// the push architecture the hub delivers each request to the instance's
// registered address over one synchronous HTTP call, so the responder is an
// SDK push server (sdk.PushHandler) on a loopback port: it processes the
// request and the business response IS that call's HTTP response. It counts
// processed requests and handler errors.
// ---------------------------------------------------------------------------

type responderOpts struct {
	ServiceID  string
	InstanceID string
	// Methods advertised for routing (default ["echo"]).
	Methods []string
	// Handler, when non-nil, processes each pushed request and returns the
	// response payload. When nil, the request payload is echoed back
	// verbatim (byte-for-byte — the closed loop verifies the echo).
	Handler func(*sdk.IncomingRequest) (sdk.RawMessage, error)
	// TLS, when non-nil, serves the push endpoint over TLS and advertises
	// the registered address as https://.
	TLS *tls.Config
}

type responder struct {
	serviceID  string
	instanceID string
	// address is the push target advertised to the hub.
	address    string
	generation int64

	delivered atomic.Int64 // requests processed (handler invoked)
	errors    atomic.Int64 // handler failures

	srv      *http.Server
	stopOnce sync.Once
	doneCh   chan struct{}
}

// startResponder boots a push server on a fresh loopback port, registers the
// instance with that address (so the hub routes requests to it), keeps it
// healthy, and returns the responder. Cleanup stops the server at test end.
func startResponder(t *testing.T, c *sdk.Client, o responderOpts) *responder {
	t.Helper()
	methods := o.Methods
	if len(methods) == 0 {
		methods = []string{"echo"}
	}
	appHandler := o.Handler
	if appHandler == nil {
		appHandler = func(req *sdk.IncomingRequest) (sdk.RawMessage, error) {
			return req.Payload, nil // echo
		}
	}

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("responder listen: %v", err)
	}
	scheme := "http"
	if o.TLS != nil {
		scheme = "https"
	}
	r := &responder{
		serviceID:  o.ServiceID,
		instanceID: o.InstanceID,
		address:    scheme + "://" + l.Addr().String(),
		doneCh:     make(chan struct{}),
	}

	push := sdk.PushHandler(o.ServiceID, func(ctx context.Context, req *sdk.IncomingRequest) (sdk.RawMessage, error) {
		r.delivered.Add(1)
		payload, err := appHandler(req)
		if err != nil {
			r.errors.Add(1)
			return nil, err
		}
		return payload, nil
	})
	mux := http.NewServeMux()
	mux.Handle(sdk.PushPath, push)
	r.srv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, TLSConfig: o.TLS}
	go func() {
		var err error
		if o.TLS != nil {
			err = r.srv.ServeTLS(l, "", "")
		} else {
			err = r.srv.Serve(l)
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Logf("responder %s/%s server: %v", o.ServiceID, o.InstanceID, err)
		}
		close(r.doneCh)
	}()

	// Register with the push address so the hub can deliver requests here.
	r.generation = registerInstance(t, c, o.ServiceID, o.InstanceID, r.address, methods)
	t.Cleanup(r.Stop)
	return r
}

// Stop shuts the push server down and waits for it to exit.
func (r *responder) Stop() {
	r.stopOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = r.srv.Shutdown(ctx)
	})
	select {
	case <-r.doneCh:
	case <-time.After(10 * time.Second):
	}
}

// ---------------------------------------------------------------------------
// Event consumer: the pub/sub receive side. Events still flow through the
// per-instance queue and are consumed by long polling (the request path no
// longer polls). The consumer drains a topic's events and counts them.
// ---------------------------------------------------------------------------

type eventConsumer struct {
	delivered atomic.Int64
	errors    atomic.Int64

	stopCh   chan struct{}
	stopOnce sync.Once
	doneCh   chan struct{}
	cancel   context.CancelFunc
}

// startEventConsumer runs a poll loop for the instance's event queue until
// Stop is called (or the test ends). window is the long-poll window; a 408
// idle answer is normal and not counted as an error.
func startEventConsumer(t *testing.T, c *sdk.Client, serviceID, instanceID string, window time.Duration) *eventConsumer {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ec := &eventConsumer{stopCh: make(chan struct{}), doneCh: make(chan struct{}), cancel: cancel}
	go func() {
		defer close(ec.doneCh)
		for {
			select {
			case <-ec.stopCh:
				return
			default:
			}
			_, err := c.Poll(ctx, serviceID, instanceID, window)
			if err != nil {
				select {
				case <-ec.stopCh:
					return
				default:
				}
				var apiErr *sdk.APIError
				if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusRequestTimeout {
					continue // idle window — normal
				}
				ec.errors.Add(1)
				select {
				case <-ec.stopCh:
					return
				case <-time.After(50 * time.Millisecond):
				}
				continue
			}
			ec.delivered.Add(1)
		}
	}()
	t.Cleanup(ec.Stop)
	return ec
}

// Stop halts the poll loop, cancelling any in-flight poll, and waits for exit.
func (ec *eventConsumer) Stop() {
	ec.stopOnce.Do(func() {
		close(ec.stopCh)
		ec.cancel()
	})
	select {
	case <-ec.doneCh:
	case <-time.After(15 * time.Second):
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
	// the hub holds no per-request state across a push (the exchange lives
	// and dies within the synchronous call), and MessageID bases are reserved
	// atomically so concurrently running loops never collide.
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
			// (an abandoned push is cancelled through the sender's context;
			// without a client deadline the call would otherwise run to the
			// hub's delivery-timeout backstop).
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
// payload mismatches and zero errors. Under the push architecture there is no
// per-destination backpressure (no mailbox(1)): every request is either
// pushed and answered or fails with a typed transport/routing error. The only
// load-shedding signal is capacity_exhausted (503) from the in-flight CAS
// slot array, and benchmark workloads run far below the 65536-slot capacity,
// so a clean run is strictly zero-error.
func assertCleanRun(t *testing.T, label string, m mergedStats) {
	t.Helper()
	if m.mismatch != 0 {
		t.Errorf("%s: payload echo mismatches: %d", label, m.mismatch)
	}
	for code, n := range m.errCodes {
		t.Errorf("%s: unexpected error %s: %d", label, code, n)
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
