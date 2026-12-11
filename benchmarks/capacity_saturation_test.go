package benchmarks

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"meshhub/internal/core"
	"meshhub/internal/messaging"
	sdk "meshhub/sdk/go"
)

// TestRes_CapacitySaturation verifies the in-flight capacity array under real
// load and both slot-release paths:
//
//  1. fill + instant rejection: `capacity` concurrent requests are pushed to
//     a black-hole destination (a TCP listener that accepts and never
//     answers), holding every slot. A second wave of `overflow` requests is
//     then fired: every one must be rejected instantly with
//     503 capacity_exhausted — rejection never waits for a free slot. The
//     exact counts (wave A fully held, wave B fully rejected) pin the
//     configured capacity: any drift or leak changes the numbers.
//  2. release by cancel: wave A's callers cancel; every held push must die
//     through the sender's context and free its slot. An echo probe afterwards
//     must succeed completely (a leaked slot would surface as a 503).
//  3. release by timeout: a fresh wave is filled and left alone; the
//     delivery-timeout backstop (20 s here, 30 s in production) must expire
//     every held push with 504 delivery_timeout and free its slot. The echo
//     probe must succeed again.
//
// Scale. The scenario runs at capacity = 16 384 (override via
// MESHBENCH_CAPSAT_N), not at the production default of 65 536, because a
// full-scale concurrent hold does not fit this machine: each held request
// occupies two TCP connections (caller→hub, hub→destination; four socket
// ends) plus goroutine stacks and buffers — measured here at ≈1.6 GiB peak
// RSS for 16 384 held requests (≈100 KB per hold), which extrapolates to
// ≈6 GiB for 65 536 against the ≈3.3 GB available; and the ephemeral port
// range (1024–65535 = 64 512 ports) is per 4-tuple, so a single caller→hub
// or hub→destination tuple cannot carry 65 536 concurrent connections even
// with unlimited memory. The slot semantics (instant 503, no waiting, exact
// release on cancel/timeout) are size-independent — the same CAS array at
// any capacity. The production default itself is asserted below
// (messaging.DefaultInflightCapacity == 65 536) and covered by the
// messaging-layer unit tests.
//
// Waves are launched in staggered chunks (2 048 callers per 25 ms): a single
// tens-of-thousands-caller dial storm can exhaust the black-hole listener's
// accept backlog within the push client's 5 s dial timeout, turning held legs
// into typed 502s and blurring the exact counts. The stagger keeps dials
// flowing; the assertions still demand exact outcomes.
func TestRes_CapacitySaturation(t *testing.T) {
	requireBenchEnv(t)

	const (
		backstop   = 20 * time.Second
		overflow   = 256
		probeCount = 128
	)
	capacity := capsatScale(t)
	peakStart := readPeakRSS(t)

	// Production default must still be the documented 65 536 even though the
	// scenario itself runs at a reduced capacity (see doc comment).
	if messaging.DefaultInflightCapacity != 65536 {
		t.Errorf("messaging.DefaultInflightCapacity = %d, want 65536", messaging.DefaultInflightCapacity)
	}

	h := startHarness(t, harnessOpts{
		CoreOpts: []core.CoreOption{
			core.WithMaxInflightRequests(capacity),
			core.WithPushDeliveryTimeout(backstop),
		},
	})
	c := newClient(t, h.url)

	blackholeAddr, blackhole := startBlackhole(t)
	registerInstance(t, c, "svc-blackhole", "inst-blackhole", blackholeAddr, []string{"echo"})
	startResponder(t, c, responderOpts{ServiceID: "svc-echo", InstanceID: "inst-echo"})

	t.Logf("capacity saturation: capacity=%d (production default %d) overflow=%d backstop=%s",
		capacity, messaging.DefaultInflightCapacity, overflow, backstop)

	// ---- Phase 1: fill, instant rejection, release by cancel ---------------
	t.Log("phase 1: fill + instant rejection + cancel-release")
	stA := newSatWaveStats()
	cancelsA, doneA := fireWave(t, c, stA, "svc-blackhole", capacity)

	// Deterministic settle: every wave-A caller acquires its slot before its
	// push dials, so once the black hole has accepted exactly `capacity`
	// connections and the count has been quiescent for a second, every slot
	// is provably held. A fixed sleep is not enough — under the dial storm a
	// straggler connection (SYN retransmit) can arrive seconds late.
	if !blackhole.waitEquals(capacity, 20*time.Second) {
		t.Fatalf("phase 1: black hole accepted %d connections, want %d (wave A: %v)",
			blackhole.count(), capacity, stA.snapshot())
	}
	blackhole.waitQuiescent(time.Second)

	stB := newSatWaveStats()
	cancelsB, doneB := fireWave(t, c, stB, "svc-blackhole", overflow)

	rejectStart := time.Now()
	if !stB.waitCodes(map[string]int{"503:capacity_exhausted": overflow}, 15*time.Second) {
		t.Fatalf("phase 1: overflow wave not fully rejected within 15 s: %v (wave A: %v)",
			stB.snapshot(), stA.snapshot())
	}
	rejectWindow := time.Since(rejectStart)
	snapB := stB.snapshot()
	if len(snapB) != 1 || snapB["503:capacity_exhausted"] != overflow {
		t.Errorf("phase 1: rejection wave outcomes = %v, want exactly %d × 503:capacity_exhausted", snapB, overflow)
	}
	rejP50, rejP99, rejMax := stB.rejectionLatency()
	t.Logf("phase 1: all %d overflow requests rejected instantly (window %s), reject latency p50=%s p99=%s max=%s",
		overflow, rejectWindow.Round(time.Millisecond),
		rejP50.Round(time.Microsecond), rejP99.Round(time.Microsecond), rejMax.Round(time.Microsecond))

	for _, cancel := range cancelsB {
		cancel()
	}
	<-doneB // overflow wave already complete (all 503); drain is immediate

	// Cancel wave A and wait for it to drain: every held leg must end through
	// the sender's context (cancelled), freeing its slot.
	for _, cancel := range cancelsA {
		cancel()
	}
	select {
	case <-doneA:
	case <-time.After(30 * time.Second):
		t.Fatalf("phase 1: wave A did not drain after cancel: %v", stA.snapshot())
	}
	snapA := stA.snapshot()
	if snapA["client:cancelled"] != capacity {
		t.Errorf("phase 1: cancelled = %d, want exactly %d held slots released by cancel (snapshot %v)",
			snapA["client:cancelled"], capacity, snapA)
	}
	// Release proof: the echo probe must complete with zero rejections.
	echoProbe(t, c, "svc-echo", probeCount)
	t.Logf("BENCH|capacity_saturation|phase=cancel|capacity=%d|rejected_overflow=%d|reject_latency_p50=%s|reject_latency_p99=%s|reject_latency_max=%s|held_released_by_cancel=%d|probe=%d/%d|peak_rss_delta=%s",
		capacity, overflow,
		rejP50.Round(time.Microsecond), rejP99.Round(time.Microsecond), rejMax.Round(time.Microsecond),
		snapA["client:cancelled"], probeCount, probeCount, rssGB(readPeakRSS(t)-peakStart))

	// ---- Phase 2: fill, release by backstop timeout ------------------------
	t.Log("phase 2: fill + timeout-release (no cancels)")
	stC := newSatWaveStats()
	cancelsC, doneC := fireWave(t, c, stC, "svc-blackhole", capacity)
	defer func() {
		for _, cancel := range cancelsC {
			cancel()
		}
	}()

	select {
	case <-doneC:
	case <-time.After(backstop + 30*time.Second):
		t.Fatalf("phase 2: wave did not drain after backstop: %v", stC.snapshot())
	}
	snapC := stC.snapshot()
	if snapC["504:delivery_timeout"] != capacity {
		t.Errorf("phase 2: 504 delivery_timeout = %d, want exactly %d (snapshot %v)",
			snapC["504:delivery_timeout"], capacity, snapC)
	}
	for code, n := range snapC {
		if code != "504:delivery_timeout" {
			t.Errorf("phase 2: unexpected outcome %s = %d", code, n)
		}
	}
	echoProbe(t, c, "svc-echo", probeCount)
	t.Logf("BENCH|capacity_saturation|phase=timeout|capacity=%d|timeouts=%d|backstop=%s|probe=%d/%d|peak_rss_delta=%s",
		capacity, snapC["504:delivery_timeout"], backstop, probeCount, probeCount,
		rssGB(readPeakRSS(t)-peakStart))
}

// capsatScale reads the scenario capacity (MESHBENCH_CAPSAT_N), defaulting to
// 16 384 — see the doc comment for why not the 65 536 production default.
func capsatScale(t *testing.T) int {
	t.Helper()
	if v := os.Getenv("MESHBENCH_CAPSAT_N"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			t.Fatalf("MESHBENCH_CAPSAT_N=%q: not a positive integer", v)
		}
		return n
	}
	return 16384
}

func rssGB(kb int64) string { return fmt.Sprintf("%.2fGiB", float64(kb)/(1024*1024)) }

// readPeakRSS returns the process peak RSS (VmHWM, KiB) from /proc/self/status.
func readPeakRSS(t *testing.T) int64 {
	t.Helper()
	f, err := os.Open("/proc/self/status")
	if err != nil {
		t.Logf("peak RSS sampler unavailable: %v", err)
		return 0
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "VmHWM:") {
			fields := strings.Fields(line)
			kiB, err := strconv.ParseInt(fields[1], 10, 64)
			if err != nil {
				return 0
			}
			return kiB
		}
	}
	return 0
}

// ---------------------------------------------------------------------------
// Wave driver and helpers.
// ---------------------------------------------------------------------------

type satWaveStats struct {
	mu     sync.Mutex
	codes  map[string]int
	rejLat []time.Duration
}

func newSatWaveStats() *satWaveStats {
	return &satWaveStats{codes: make(map[string]int)}
}

func (w *satWaveStats) snapshot() map[string]int {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make(map[string]int, len(w.codes))
	for k, v := range w.codes {
		out[k] = v
	}
	return out
}

func (w *satWaveStats) waitCodes(want map[string]int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		snap := w.snapshot()
		done := true
		for code, n := range want {
			if snap[code] < n {
				done = false
				break
			}
		}
		if done {
			return true
		}
		time.Sleep(25 * time.Millisecond)
	}
	return false
}

func (w *satWaveStats) rejectionLatency() (p50, p99, max time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	lat := append([]time.Duration(nil), w.rejLat...)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	if len(lat) == 0 {
		return 0, 0, 0
	}
	return percentile(lat, 0.50), percentile(lat, 0.99), lat[len(lat)-1]
}

const (
	satChunk      = 2048 // callers launched per stagger step
	satChunkPause = 25   // ms between chunks
)

// fireWave launches n concurrent one-shot requests at dest in staggered
// chunks and returns the per-caller cancel functions plus a channel closed
// when every caller has finished. Caller contexts carry a 30 s deadline —
// above the scenario backstop, so a held leg always ends through cancel or
// timeout, never through the client deadline.
func fireWave(t *testing.T, c *sdk.Client, st *satWaveStats, dest string, n int) ([]context.CancelFunc, <-chan struct{}) {
	t.Helper()
	cancels := make([]context.CancelFunc, n)
	done := make(chan struct{})
	var wg sync.WaitGroup
	launch := func(i int) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		cancels[i] = cancel
		env := &sdk.MessageEnvelope{
			MessageID:   fmt.Sprintf("mhbench-capsat-%d", benchIDSeq.Add(1)),
			Source:      "svc-capsat-caller",
			Destination: dest,
			Method:      "echo",
			Type:        sdk.TypeRequest,
			Payload:     benchPayload,
			TraceID:     fmt.Sprintf("mhbench-capsat-trace-%d", i%256),
			Timestamp:   time.Now().Unix(),
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer cancel()
			start := time.Now()
			_, err := c.SendRequest(ctx, env)
			code := classifyError(err)
			st.mu.Lock()
			st.codes[code]++
			if strings.HasPrefix(code, "503:") {
				st.rejLat = append(st.rejLat, time.Since(start))
			}
			st.mu.Unlock()
		}()
	}
	for i := 0; i < n; i += satChunk {
		end := min(i+satChunk, n)
		for j := i; j < end; j++ {
			launch(j)
		}
		time.Sleep(satChunkPause * time.Millisecond)
	}
	go func() { wg.Wait(); close(done) }()
	return cancels, done
}

// echoProbe fires n concurrent requests at a healthy echo responder and
// fails the test unless every one succeeds with a byte-exact payload echo.
// After a capacity wave this is the leak check: a slot that was never
// released would surface here as a 503 capacity_exhausted.
func echoProbe(t *testing.T, c *sdk.Client, svc string, n int) {
	t.Helper()
	var wg sync.WaitGroup
	var ok, bad atomic.Int64
	var mu sync.Mutex
	var problems []string
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			env := &sdk.MessageEnvelope{
				MessageID:   fmt.Sprintf("mhbench-probe-%d", benchIDSeq.Add(1)),
				Source:      "svc-capsat-caller",
				Destination: svc,
				Method:      "echo",
				Type:        sdk.TypeRequest,
				Payload:     benchPayload,
				TraceID:     fmt.Sprintf("mhbench-probe-trace-%d", i%64),
				Timestamp:   time.Now().Unix(),
			}
			resp, err := c.SendRequest(ctx, env)
			if err != nil {
				bad.Add(1)
				mu.Lock()
				if len(problems) < 5 {
					problems = append(problems, classifyError(err))
				}
				mu.Unlock()
				return
			}
			if !bytes.Equal(resp.Payload, env.Payload) {
				bad.Add(1)
				mu.Lock()
				if len(problems) < 5 {
					problems = append(problems, "payload mismatch")
				}
				mu.Unlock()
				return
			}
			ok.Add(1)
		}(i)
	}
	wg.Wait()
	if ok.Load() != int64(n) || bad.Load() != 0 {
		t.Fatalf("echo probe after capacity wave: ok=%d bad=%d (%v) — slots were not fully released",
			ok.Load(), bad.Load(), problems)
	}
}

// satBlackhole is the accepted-connection counter of the black-hole
// listener: the scenario's deterministic settle signal (a push connection is
// accepted only after its slot was acquired).
type satBlackhole struct {
	accepted atomic.Int64
}

func (b *satBlackhole) count() int64 { return b.accepted.Load() }

// waitEquals waits until exactly n connections have been accepted.
func (b *satBlackhole) waitEquals(n int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		if b.accepted.Load() == int64(n) {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// waitQuiescent returns once no new connection has been accepted for dur.
func (b *satBlackhole) waitQuiescent(dur time.Duration) {
	last := int64(-1)
	for {
		cur := b.accepted.Load()
		if cur == last {
			return
		}
		last = cur
		time.Sleep(dur)
	}
}

// startBlackhole opens a TCP listener that accepts connections and never
// answers: the hub's push writes its envelope and then waits for a response
// that never comes, holding the capacity slot until the sender cancels or
// the backstop expires. Each accepted connection is consumed with a single
// read (so the hub's write completes) and then held open by reference — an
// unreferenced net.Conn is closed by its finalizer, which would surface to
// the hub as a connection reset (502) and blur the slot accounting. All
// connections are closed at cleanup.
func startBlackhole(t *testing.T) (string, *satBlackhole) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("blackhole listen: %v", err)
	}
	bh := &satBlackhole{}
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return // listener closed at cleanup
			}
			bh.accepted.Add(1)
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
			go func() {
				buf := make([]byte, 8192)
				_, _ = conn.Read(buf) // consume the push, never answer
			}()
		}
	}()
	t.Cleanup(func() {
		_ = l.Close()
		mu.Lock()
		for _, conn := range conns {
			_ = conn.Close()
		}
		mu.Unlock()
	})
	return "http://" + l.Addr().String(), bh
}
