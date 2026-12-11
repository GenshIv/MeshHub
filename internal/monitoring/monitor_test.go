package monitoring

import (
	"context"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"meshhub/internal/logging"
	"meshhub/internal/observability"
)

// --- test sinks ---------------------------------------------------------------

// recordingSink collects emitted signals. Safe for concurrent use (Run-based
// tests emit on the Monitor's goroutine while the test goroutine reads).
type recordingSink struct {
	mu      sync.Mutex
	signals []MonitoringSignal
}

func (s *recordingSink) Emit(signal MonitoringSignal) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.signals = append(s.signals, signal)
}

func (s *recordingSink) all() []MonitoringSignal {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]MonitoringSignal(nil), s.signals...)
}

func (s *recordingSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.signals)
}

// panickingSink counts Emit attempts, then panics — the Monitor must recover
// and keep running (design §7).
type panickingSink struct {
	attempts atomic.Int64
}

func (s *panickingSink) Emit(MonitoringSignal) {
	s.attempts.Add(1)
	panic("sink failure")
}

// slowSink blocks inside Emit for the configured delay, counting calls.
type slowSink struct {
	mu    sync.Mutex
	delay time.Duration
	calls int
}

func (s *slowSink) Emit(MonitoringSignal) {
	time.Sleep(s.delay)
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
}

func (s *slowSink) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// --- fixtures -----------------------------------------------------------------

// addExchange adds one completed-exchange record as the transport logs it:
// Event http.request with a trace ID, carrying source/destination, duration,
// and the response status.
func addExchange(p *observability.Processor, source, destination, traceID string, timestamp, durationMs int64, status int) {
	p.Add(logging.LogRecord{
		Event:       "http.request",
		TraceID:     traceID,
		Timestamp:   timestamp,
		Source:      source,
		Destination: destination,
		DurationMs:  durationMs,
		Status:      status,
	})
}

// addPoll adds a non-exchange record (http.poll): it extends the window
// bounds but participates in no exchange statistics.
func addPoll(p *observability.Processor, timestamp int64) {
	p.Add(logging.LogRecord{Event: "http.poll", Timestamp: timestamp})
}

// testConfig builds a Config with a valid interval; the caller sets the
// thresholds under test.
func testConfig(interval time.Duration, errorThreshold int64, durationThresholdMs int64, quietPeriodMs int64) Config {
	return Config{
		EvaluationInterval:  interval,
		ErrorThreshold:      int(errorThreshold),
		DurationThresholdMs: durationThresholdMs,
		QuietPeriodMs:       quietPeriodMs,
	}
}

// --- construction validation ---------------------------------------------------

func TestNewMonitor_RejectsInvalidConstruction(t *testing.T) {
	p := observability.NewProcessor(0)
	sink := &recordingSink{}

	if _, err := NewMonitor(nil, DefaultConfig(), sink); err == nil {
		t.Error("nil processor must be rejected")
	}
	if _, err := NewMonitor(p, DefaultConfig(), nil); err == nil {
		t.Error("nil sink must be rejected")
	}

	bad := []Config{
		{EvaluationInterval: 0, ErrorThreshold: 1},
		{EvaluationInterval: -time.Second, ErrorThreshold: 1},
		{EvaluationInterval: time.Second, ErrorThreshold: 0},
		{EvaluationInterval: time.Second, ErrorThreshold: -1},
		{EvaluationInterval: time.Second, ErrorThreshold: 1, DurationThresholdMs: -1},
		{EvaluationInterval: time.Second, ErrorThreshold: 1, QuietPeriodMs: -1},
	}
	for i, cfg := range bad {
		if _, err := NewMonitor(p, cfg, sink); err == nil {
			t.Errorf("bad config %d must be rejected", i)
		}
	}

	if _, err := NewMonitor(p, DefaultConfig(), sink); err != nil {
		t.Errorf("DefaultConfig must be valid: %v", err)
	}
}

func TestDefaultConfig_ProvisionalDefaults(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.EvaluationInterval != 5*time.Second {
		t.Errorf("EvaluationInterval = %s, want 5s", cfg.EvaluationInterval)
	}
	if cfg.ErrorThreshold != 1 {
		t.Errorf("ErrorThreshold = %d, want 1 (errors appearing is a required signal)", cfg.ErrorThreshold)
	}
	if cfg.DurationThresholdMs != 0 {
		t.Errorf("DurationThresholdMs = %d, want 0 (disabled)", cfg.DurationThresholdMs)
	}
	if cfg.QuietPeriodMs != 60000 {
		t.Errorf("QuietPeriodMs = %d, want 60000", cfg.QuietPeriodMs)
	}
}

// --- empty-window contract ------------------------------------------------------

func TestMonitor_EmptyWindowEmitsNothing(t *testing.T) {
	p := observability.NewProcessor(0)
	sink := &recordingSink{}
	mon, err := NewMonitor(p, testConfig(time.Second, 1, 0, 0), sink)
	if err != nil {
		t.Fatalf("NewMonitor: %v", err)
	}
	mon.tick()
	mon.tick()
	if n := sink.count(); n != 0 {
		t.Fatalf("empty window must emit nothing, got %d signals: %+v", n, sink.all())
	}
}

// --- deviation detection --------------------------------------------------------

func TestMonitor_DeviationSignalForwardedVerbatim(t *testing.T) {
	p := observability.NewProcessor(0)
	// Three exchanges in the earlier window half, then a poll extending the
	// window to t=10000 (midpoint 5500): svc-a→svc-b shows 3 earlier, 0 later
	// exchanges — exchange_disappearance fires (and the two services'
	// service_disappearance fire with it).
	addExchange(p, "svc-a", "svc-b", "tr-1", 1000, 100, 0)
	addExchange(p, "svc-a", "svc-b", "tr-2", 2000, 100, 0)
	addExchange(p, "svc-a", "svc-b", "tr-3", 3000, 100, 0)
	addPoll(p, 10000)

	sink := &recordingSink{}
	mon, err := NewMonitor(p, testConfig(time.Second, 1, 0, 0), sink)
	if err != nil {
		t.Fatalf("NewMonitor: %v", err)
	}
	mon.tick()

	devs := p.Behavior().Deviations
	signals := sink.all()
	if len(signals) != len(devs) {
		t.Fatalf("every deviation must be forwarded exactly once: %d signals vs %d deviations", len(signals), len(devs))
	}
	for _, sig := range signals {
		if sig.Kind != SignalDeviationDetected {
			t.Fatalf("signal kind = %q, want deviation_detected", sig.Kind)
		}
		if sig.Threshold != "" {
			t.Errorf("deviation signal must carry no Threshold text, got %q", sig.Threshold)
		}
		if sig.FirstObservedMs != 1000 || sig.LastObservedMs != 10000 {
			t.Errorf("signal bounds = [%d, %d], want window bounds [1000, 10000]", sig.FirstObservedMs, sig.LastObservedMs)
		}
		// Every field must match a current deviation verbatim — kind, scope,
		// and evidence (caveats included).
		found := false
		for _, d := range devs {
			if d.Kind == sig.DeviationKind && d.Source == sig.Source &&
				d.Destination == sig.Destination && d.Service == sig.Service &&
				d.TraceID == sig.TraceID && d.Evidence == sig.Observed {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("signal %+v does not match any current deviation verbatim", sig)
		}
	}
	// The exchange-level deviation specifically.
	var exchangeDev *MonitoringSignal
	for i := range signals {
		if signals[i].DeviationKind == observability.DeviationExchangeDisappearance {
			exchangeDev = &signals[i]
			break
		}
	}
	if exchangeDev == nil {
		t.Fatal("exchange_disappearance deviation was not forwarded")
	}
	if exchangeDev.Source != "svc-a" || exchangeDev.Destination != "svc-b" {
		t.Errorf("deviation scope = %s→%s, want svc-a→svc-b", exchangeDev.Source, exchangeDev.Destination)
	}

	// A persisting deviation stays silent on the next tick (edge semantics).
	mon.tick()
	if n := sink.count(); n != len(devs) {
		t.Fatalf("persisting deviation must not re-fire, got %d signals total", n)
	}
}

func TestMonitor_DeviationReDetectionAfterDisappearance(t *testing.T) {
	p := observability.NewProcessor(0)
	addExchange(p, "svc-a", "svc-b", "tr-1", 1000, 100, 0)
	addExchange(p, "svc-a", "svc-b", "tr-2", 2000, 100, 0)
	addExchange(p, "svc-a", "svc-b", "tr-3", 3000, 100, 0)
	addPoll(p, 10000)

	sink := &recordingSink{}
	mon, err := NewMonitor(p, testConfig(time.Second, 1, 0, 0), sink) // quiet 0: re-firing allowed
	if err != nil {
		t.Fatalf("NewMonitor: %v", err)
	}

	// Tick 1: the deviation is new — it fires.
	mon.tick()
	first := sink.count()
	if first == 0 {
		t.Fatal("tick 1 must fire the new deviation")
	}

	// The deviation disappears: two later-half exchanges (window bounds
	// unchanged, midpoint still 5500) make LaterExchanges ≥ 2.
	addExchange(p, "svc-a", "svc-b", "tr-4", 8000, 100, 0)
	addExchange(p, "svc-a", "svc-b", "tr-5", 9000, 100, 0)
	if len(p.Behavior().Deviations) != 0 {
		t.Fatalf("fixture error: expected no deviations, got %+v", p.Behavior().Deviations)
	}
	// Tick 2: disappearance produces no signal; the previous-tick set empties.
	mon.tick()
	if n := sink.count(); n != first {
		t.Fatalf("disappearance must produce no signal, got %d signals total", n)
	}

	// The deviation reappears: a poll at t=20000 moves the midpoint to 10500,
	// so all five exchanges fall in the earlier half again (Later = 0).
	addPoll(p, 20000)
	if len(p.Behavior().Deviations) == 0 {
		t.Fatal("fixture error: expected the deviation to reappear")
	}
	// Tick 3: re-detection after disappearance fires again.
	mon.tick()
	if n := sink.count(); n <= first {
		t.Fatalf("re-detected deviation must fire again, still %d signals", n)
	}
	// Exactly one exchange_disappearance signal per firing episode.
	exchangeFires := 0
	for _, sig := range sink.all() {
		if sig.DeviationKind == observability.DeviationExchangeDisappearance {
			exchangeFires++
		}
	}
	if exchangeFires != 2 {
		t.Fatalf("exchange_disappearance fired %d times, want 2 (fire, then re-detection)", exchangeFires)
	}
}

// --- error-status threshold -----------------------------------------------------

func TestMonitor_ErrorThresholdSignal(t *testing.T) {
	p := observability.NewProcessor(0)
	sink := &recordingSink{}
	mon, err := NewMonitor(p, testConfig(time.Second, 2, 0, 0), sink) // ErrorThreshold=2
	if err != nil {
		t.Fatalf("NewMonitor: %v", err)
	}

	// One error record: below the threshold — no signal.
	addExchange(p, "svc-a", "svc-b", "tr-e1", 1000, 50, 500)
	mon.tick()
	if n := sink.count(); n != 0 {
		t.Fatalf("1 error record with ErrorThreshold=2 must not fire, got %d signals", n)
	}

	// The second error record reaches the threshold — the transition to active
	// is the appearance moment, so it fires now.
	addExchange(p, "svc-a", "svc-b", "tr-e2", 2000, 50, 404)
	mon.tick()
	signals := sink.all()
	if len(signals) != 1 {
		t.Fatalf("want exactly 1 signal at the threshold transition, got %d", len(signals))
	}
	sig := signals[0]
	if sig.Kind != SignalThresholdExceeded {
		t.Errorf("signal kind = %q, want threshold_exceeded", sig.Kind)
	}
	if sig.Threshold != "ErrorThreshold=2" {
		t.Errorf("Threshold = %q, want %q", sig.Threshold, "ErrorThreshold=2")
	}
	if sig.FirstObservedMs != 1000 || sig.LastObservedMs != 2000 {
		t.Errorf("signal bounds = [%d, %d], want window bounds [1000, 2000]", sig.FirstObservedMs, sig.LastObservedMs)
	}
	if sig.EmittedAtMs <= 0 {
		t.Error("EmittedAtMs must be set")
	}

	// A persisting condition does not re-fire (edge-triggered).
	mon.tick()
	if n := sink.count(); n != 1 {
		t.Fatalf("persisting condition must not re-fire, got %d signals", n)
	}
}

func TestMonitor_ThresholdReArmAndReFire(t *testing.T) {
	// Capacity 4: the error record can be evicted by later records, making the
	// stateless condition false again — the expected loss of detection over
	// the lossy window, and the only way the condition clears.
	p := observability.NewProcessor(4)
	sink := &recordingSink{}
	mon, err := NewMonitor(p, testConfig(time.Second, 1, 0, 0), sink)
	if err != nil {
		t.Fatalf("NewMonitor: %v", err)
	}

	addExchange(p, "svc-a", "svc-b", "tr-e1", 1000, 50, 500)
	addPoll(p, 2000)
	addPoll(p, 3000)
	mon.tick() // error count 1 >= 1 → fires
	if n := sink.count(); n != 1 {
		t.Fatalf("want 1 signal after the first error record, got %d", n)
	}

	// Evict the error record: two more records fill the window, then the
	// error record drops out (drop-oldest).
	addPoll(p, 4000)
	addPoll(p, 5000)
	mon.tick() // count 0 → re-arm, no signal
	if n := sink.count(); n != 1 {
		t.Fatalf("re-armed condition must not fire, got %d signals", n)
	}

	// A new error record re-arms the transition — it fires again (quiet 0).
	addExchange(p, "svc-a", "svc-b", "tr-e2", 6000, 50, 503)
	mon.tick()
	if n := sink.count(); n != 2 {
		t.Fatalf("re-armed condition must re-fire, got %d signals", n)
	}
}

// --- duration threshold ----------------------------------------------------------

func TestMonitor_DurationThreshold(t *testing.T) {
	// Fires when the direction's latest duration reaches the threshold.
	p := observability.NewProcessor(0)
	addExchange(p, "svc-a", "svc-b", "tr-d1", 1000, 500, 0)
	addExchange(p, "svc-a", "svc-b", "tr-d2", 2000, 2000, 0)
	sink := &recordingSink{}
	mon, err := NewMonitor(p, testConfig(time.Second, 1, 1000, 0), sink)
	if err != nil {
		t.Fatalf("NewMonitor: %v", err)
	}
	mon.tick()
	signals := sink.all()
	if len(signals) != 1 {
		t.Fatalf("want 1 duration signal, got %d: %+v", len(signals), signals)
	}
	sig := signals[0]
	if sig.Kind != SignalThresholdExceeded || sig.Source != "svc-a" || sig.Destination != "svc-b" {
		t.Errorf("signal = %+v, want threshold_exceeded svc-a→svc-b", sig)
	}
	if sig.Threshold != "DurationThresholdMs=1000" {
		t.Errorf("Threshold = %q, want DurationThresholdMs=1000", sig.Threshold)
	}
	if sig.FirstObservedMs != 1000 || sig.LastObservedMs != 2000 {
		t.Errorf("signal bounds = [%d, %d], want direction bounds [1000, 2000]", sig.FirstObservedMs, sig.LastObservedMs)
	}
	// Persisting condition: no re-fire.
	mon.tick()
	if n := sink.count(); n != 1 {
		t.Fatalf("persisting duration condition must not re-fire, got %d", n)
	}

	// Below the threshold: no signal.
	p2 := observability.NewProcessor(0)
	addExchange(p2, "svc-a", "svc-b", "tr-d1", 1000, 500, 0)
	addExchange(p2, "svc-a", "svc-b", "tr-d2", 2000, 800, 0)
	sink2 := &recordingSink{}
	mon2, err := NewMonitor(p2, testConfig(time.Second, 1, 1000, 0), sink2)
	if err != nil {
		t.Fatalf("NewMonitor: %v", err)
	}
	mon2.tick()
	if n := sink2.count(); n != 0 {
		t.Fatalf("latest duration below threshold must not fire, got %d signals", n)
	}

	// Disabled (0): never fires, however large the durations.
	p3 := observability.NewProcessor(0)
	addExchange(p3, "svc-a", "svc-b", "tr-d1", 1000, 99999, 0)
	sink3 := &recordingSink{}
	mon3, err := NewMonitor(p3, testConfig(time.Second, 1, 0, 0), sink3)
	if err != nil {
		t.Fatalf("NewMonitor: %v", err)
	}
	mon3.tick()
	if n := sink3.count(); n != 0 {
		t.Fatalf("disabled duration threshold must not fire, got %d signals", n)
	}
}

// --- quiet period -----------------------------------------------------------------

func TestMonitor_QuietPeriodSuppressesReFire(t *testing.T) {
	// Capacity 4 with a short quiet period: fire, evict, re-arm, re-set within
	// the quiet period (suppressed), then after expiry clear and re-set again
	// (fires). The suppressed firing is not retried — re-firing requires the
	// condition to clear and the quiet period to expire (design §4.4, §11.5).
	p := observability.NewProcessor(4)
	sink := &recordingSink{}
	const quiet = 50
	mon, err := NewMonitor(p, testConfig(time.Second, 1, 0, quiet), sink)
	if err != nil {
		t.Fatalf("NewMonitor: %v", err)
	}

	addExchange(p, "svc-a", "svc-b", "tr-e1", 1000, 50, 500)
	addPoll(p, 2000)
	addPoll(p, 3000)
	mon.tick() // fires (signal 1)
	if n := sink.count(); n != 1 {
		t.Fatalf("want 1 signal after the first fire, got %d", n)
	}

	// Evict the error record (condition clears).
	addPoll(p, 4000)
	addPoll(p, 5000)
	addPoll(p, 6000)
	mon.tick() // re-arm, no signal
	if n := sink.count(); n != 1 {
		t.Fatalf("re-arm must not fire, got %d signals", n)
	}

	// Re-set within the quiet period: suppressed (the transition is consumed).
	addExchange(p, "svc-a", "svc-b", "tr-e2", 7000, 50, 500)
	mon.tick()
	if n := sink.count(); n != 1 {
		t.Fatalf("re-fire within the quiet period must be suppressed, got %d signals", n)
	}

	// Let the quiet period expire, then clear and re-set once more.
	time.Sleep(60 * time.Millisecond)
	addPoll(p, 8000)
	addPoll(p, 9000)
	addPoll(p, 10000)
	addPoll(p, 11000) // evicts tr-e2's record (window keeps the last 4)
	mon.tick()        // condition false → re-arm
	if n := sink.count(); n != 1 {
		t.Fatalf("re-arm after quiet expiry must not fire, got %d signals", n)
	}
	addExchange(p, "svc-a", "svc-b", "tr-e3", 12000, 50, 503)
	mon.tick() // condition true, quiet expired → fires
	signals := sink.all()
	if len(signals) != 2 {
		t.Fatalf("want 2 signals after quiet expiry, got %d", len(signals))
	}
	if gap := signals[1].EmittedAtMs - signals[0].EmittedAtMs; gap < quiet {
		t.Errorf("re-fire gap = %d ms, want >= quiet period %d ms", gap, quiet)
	}
}

// --- isolation ---------------------------------------------------------------------

func TestMonitor_PanickingSinkIsolation(t *testing.T) {
	// A panicking Emit must not kill the Monitor: both firing attempts are
	// recovered and the Monitor keeps running between them.
	p := observability.NewProcessor(4)
	sink := &panickingSink{}
	mon, err := NewMonitor(p, testConfig(time.Second, 1, 0, 0), sink)
	if err != nil {
		t.Fatalf("NewMonitor: %v", err)
	}

	addExchange(p, "svc-a", "svc-b", "tr-e1", 1000, 50, 500)
	addPoll(p, 2000)
	addPoll(p, 3000)
	mon.tick() // Emit panics — recovered
	if got := sink.attempts.Load(); got != 1 {
		t.Fatalf("first Emit attempts = %d, want 1", got)
	}

	// Clear and re-set so a second firing attempt happens.
	addPoll(p, 4000)
	addPoll(p, 5000)
	mon.tick() // re-arm, no Emit
	addExchange(p, "svc-a", "svc-b", "tr-e2", 6000, 50, 503)
	mon.tick() // Emit panics again — recovered; the Monitor survived
	if got := sink.attempts.Load(); got != 2 {
		t.Fatalf("second Emit attempts = %d, want 2 (Monitor must keep running after a panic)", got)
	}
}

func TestMonitor_DoesNotMutateProcessor(t *testing.T) {
	// The Monitor is a pure reader: ticks over firing conditions must not
	// change the retained window, the drop count, or any record.
	p := observability.NewProcessor(0)
	addExchange(p, "svc-a", "svc-b", "tr-e1", 1000, 50, 500)
	addExchange(p, "svc-a", "svc-b", "tr-e2", 2000, 50, 404)
	addPoll(p, 3000)

	beforeLen, beforeDropped, beforeWindow := p.Len(), p.Dropped(), p.Window()
	beforeEvents := p.Events()

	sink := &recordingSink{}
	mon, err := NewMonitor(p, testConfig(time.Second, 1, 0, 0), sink)
	if err != nil {
		t.Fatalf("NewMonitor: %v", err)
	}
	mon.tick()
	mon.tick()
	mon.tick()

	if p.Len() != beforeLen || p.Dropped() != beforeDropped {
		t.Errorf("processor mutated: Len %d→%d, Dropped %d→%d", beforeLen, p.Len(), beforeDropped, p.Dropped())
	}
	if p.Window() != beforeWindow {
		t.Errorf("window mutated: %+v → %+v", beforeWindow, p.Window())
	}
	if !reflect.DeepEqual(beforeEvents, p.Events()) {
		t.Error("retained records changed under monitoring")
	}
	if sink.count() == 0 {
		t.Error("fixture error: expected the error threshold to fire during the ticks")
	}
}

func TestMonitor_RunStopsOnContextCancel(t *testing.T) {
	p := observability.NewProcessor(0)
	sink := &recordingSink{}
	mon, err := NewMonitor(p, testConfig(20*time.Millisecond, 1, 0, 0), sink)
	if err != nil {
		t.Fatalf("NewMonitor: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		mon.Run(ctx)
		close(done)
	}()

	time.Sleep(50 * time.Millisecond) // at least two ticks over an empty window
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after context cancellation")
	}
	if n := sink.count(); n != 0 {
		t.Fatalf("empty window must emit nothing, got %d signals", n)
	}
}

func TestMonitor_RunIsolatedFromMainFlow(t *testing.T) {
	// While the Monitor runs with a slow Sink, the Processor must stay fully
	// usable from other goroutines (writes, Behavior, Len, Window all
	// complete), and Run must stop on cancellation. Run under -race to
	// verify the single-goroutine Monitor state is race-free.
	p := observability.NewProcessor(0)
	addExchange(p, "svc-a", "svc-b", "tr-e1", 1000, 50, 500) // fires on the first tick
	sink := &slowSink{delay: 10 * time.Millisecond}
	mon, err := NewMonitor(p, testConfig(5*time.Millisecond, 1, 0, 0), sink)
	if err != nil {
		t.Fatalf("NewMonitor: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		mon.Run(ctx)
		close(done)
	}()

	deadline := time.Now().Add(100 * time.Millisecond)
	for time.Now().Before(deadline) {
		addPoll(p, time.Now().UnixMilli())
		_ = p.Behavior()
		_ = p.Len()
		_ = p.Window()
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after context cancellation")
	}
	if p.Len() == 0 {
		t.Error("processor must retain records while monitoring runs")
	}
	if sink.callCount() < 1 {
		t.Error("the firing condition should have produced at least one Emit attempt")
	}
}
