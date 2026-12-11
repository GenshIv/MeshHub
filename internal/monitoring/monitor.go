package monitoring

import (
	"context"
	"fmt"
	"time"

	"meshhub/internal/observability"
)

// Threshold-target identifiers carried in signal keys and in the Threshold
// text. The condition set is fixed code — there is no authoring.
const (
	thresholdErrorStatus = "error_status"
	thresholdDuration    = "duration"
)

// signalKey identifies one firing unit: a deviation (category
// deviation_detected, kind plus the full observed scope) or a threshold
// condition (category threshold_exceeded, target plus scope). It is the
// Monitor's only addressing scheme for firing state.
type signalKey struct {
	category    SignalKind
	kind        string // deviation kind or threshold target
	source      string
	destination string
	service     string
	traceID     string
}

// keyState is the per-key firing state: whether the condition is currently
// active (fired and not re-armed) and when it last fired (the quiet-period
// guard). Deviation keys use lastFiredMs only — their novelty comes from the
// previous-tick key set, not from active.
type keyState struct {
	active      bool
	lastFiredMs int64
}

// Monitor evaluates a fixed condition set against an observability.Processor
// on a fixed cadence and pushes best-effort signals to a Sink.
//
// All Monitor state (the previous-tick deviation key set and the per-key
// firing-state map) is owned by the goroutine running Run and is not
// synchronized — only that goroutine touches it. Processor reads are
// internally synchronized. The state is derived data only: no records, no
// payloads, no counters, no watermarks, no error-specific storage (design
// §4.5).
type Monitor struct {
	processor *observability.Processor
	sink      Sink
	cfg       Config

	// prevDeviationKeys holds the deviation keys present in the previous
	// tick's snapshot; it is replaced every tick.
	prevDeviationKeys map[signalKey]bool
	// firingState holds the per-key {active, lastFiredMs} firing state. It is
	// pruned every tick to the keys present in the current snapshot, plus
	// entries whose last firing is still inside the quiet period — so a quiet
	// suppression survives a short gap in which the key vanishes from the
	// snapshot (the deviation re-detection timeline, design §4.1). Both maps
	// are naturally bounded by the retained window.
	firingState map[signalKey]*keyState
}

// NewMonitor creates a Monitor. It rejects a nil processor, a nil sink, and
// invalid config values — no silent clamping. The Monitor is inert until Run
// is started; nothing is polled or emitted before then.
func NewMonitor(processor *observability.Processor, cfg Config, sink Sink) (*Monitor, error) {
	if processor == nil {
		return nil, fmt.Errorf("monitoring: processor must not be nil")
	}
	if sink == nil {
		return nil, fmt.Errorf("monitoring: sink must not be nil")
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &Monitor{
		processor:         processor,
		sink:              sink,
		cfg:               cfg,
		prevDeviationKeys: make(map[signalKey]bool),
		firingState:       make(map[signalKey]*keyState),
	}, nil
}

// Run ticks every EvaluationInterval until ctx is cancelled. It blocks and
// must be called from a goroutine. Conditions are evaluated in a fixed order
// (deviations → thresholds) and signals are emitted in that order.
func (m *Monitor) Run(ctx context.Context) {
	ticker := time.NewTicker(m.cfg.EvaluationInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.tick()
		}
	}
}

// tick performs one evaluation pass over the current Processor snapshots.
// Production code reaches it only through Run's goroutine; this package's
// tests drive it directly from the test goroutine (single-goroutine state,
// no locks needed — design §3).
func (m *Monitor) tick() {
	now := time.Now().UnixMilli()
	behavior := m.processor.Behavior()
	reqRecs := m.processor.ByEvent("http.request")
	window := m.processor.Window()

	// Keys present in this tick's snapshot — the pruning scope for the firing
	// state (step 4 below).
	present := make(map[signalKey]bool)

	// 1. deviation_detected — forward newly detected analytical findings.
	// A key present now but absent from the previous tick's set is new and
	// fires; a persisting deviation stays silent; a deviation that disappeared
	// and later reappears fires again. Disappearance itself produces no
	// signal — the Monitor reports findings present in the window, never
	// absences. Kind, scope, and Evidence travel verbatim.
	currentDevKeys := make(map[signalKey]bool, len(behavior.Deviations))
	for _, dev := range behavior.Deviations {
		key := signalKey{
			category:    SignalDeviationDetected,
			kind:        string(dev.Kind),
			source:      dev.Source,
			destination: dev.Destination,
			service:     dev.Service,
			traceID:     dev.TraceID,
		}
		currentDevKeys[key] = true
		present[key] = true
		if m.prevDeviationKeys[key] {
			continue // persisting from the previous tick — not new
		}
		state := m.stateFor(key)
		if !m.allowFire(state, now) {
			// Quiet period suppresses the firing; best-effort loss, not
			// retried (the novelty moment is consumed, exactly as the design's
			// deviation timeline defines it).
			continue
		}
		m.emit(MonitoringSignal{
			Kind:            SignalDeviationDetected,
			DeviationKind:   dev.Kind,
			Source:          dev.Source,
			Destination:     dev.Destination,
			Service:         dev.Service,
			TraceID:         dev.TraceID,
			Observed:        dev.Evidence, // verbatim, caveats included
			FirstObservedMs: window.OldestTimestamp,
			LastObservedMs:  window.NewestTimestamp,
			EmittedAtMs:     now,
		})
		state.lastFiredMs = now
	}
	m.prevDeviationKeys = currentDevKeys

	// 2. threshold_exceeded — error response statuses currently retained in
	// the window. A stateless count over the existing ByEvent("http.request")
	// view — never a monitor-side counter or watermark. Status 0 ("no status
	// recorded" on the clean path) is never counted; the non-standard 499
	// (client-cancelled) counts as a non-success outcome. Eviction of
	// error-carrying records makes the condition false again — the expected
	// loss of detection over the lossy window.
	errorCount := 0
	for _, rec := range reqRecs {
		if rec.Status >= 400 {
			errorCount++
		}
	}
	errorKey := signalKey{category: SignalThresholdExceeded, kind: thresholdErrorStatus}
	present[errorKey] = true
	m.evalThreshold(errorKey, errorCount >= m.cfg.ErrorThreshold, now, func() MonitoringSignal {
		return MonitoringSignal{
			Kind:            SignalThresholdExceeded,
			Observed:        fmt.Sprintf("%d request records with an error response status (Status >= 400) are currently retained in the window", errorCount),
			Threshold:       fmt.Sprintf("ErrorThreshold=%d", m.cfg.ErrorThreshold),
			FirstObservedMs: window.OldestTimestamp,
			LastObservedMs:  window.NewestTimestamp,
			EmittedAtMs:     now,
		}
	})

	// 3. threshold_exceeded — per-direction latest exchange duration, when the
	// threshold is enabled (> 0; default 0 = disabled).
	if m.cfg.DurationThresholdMs > 0 {
		for _, dir := range behavior.ByDirection {
			key := signalKey{
				category:    SignalThresholdExceeded,
				kind:        thresholdDuration,
				source:      dir.Source,
				destination: dir.Destination,
			}
			present[key] = true
			m.evalThreshold(key, dir.LastDurationMs >= m.cfg.DurationThresholdMs, now, func() MonitoringSignal {
				return MonitoringSignal{
					Kind:        SignalThresholdExceeded,
					Source:      dir.Source,
					Destination: dir.Destination,
					Observed: fmt.Sprintf("latest exchange duration for direction %s -> %s is %d ms",
						dir.Source, dir.Destination, dir.LastDurationMs),
					Threshold:       fmt.Sprintf("DurationThresholdMs=%d", m.cfg.DurationThresholdMs),
					FirstObservedMs: dir.FirstObserved,
					LastObservedMs:  dir.LastObserved,
					EmittedAtMs:     now,
				}
			})
		}
	}

	// 4. Prune the firing state to this tick's snapshot keys, retaining
	// entries whose last firing is still inside the quiet period so a
	// suppression survives a short gap in which the key vanishes from the
	// snapshot. Memory stays naturally bounded by the window.
	for key, state := range m.firingState {
		if present[key] {
			continue
		}
		if state.lastFiredMs > 0 && now-state.lastFiredMs < m.cfg.QuietPeriodMs {
			continue
		}
		delete(m.firingState, key)
	}
}

// evalThreshold applies the shared firing semantics to one threshold
// condition (design §4.4): fire on the inactive→active transition; while it
// stays active it does not re-fire; when new observations bring it back below
// the threshold the key re-arms. A fire attempt during the quiet period is
// suppressed and not retried (the transition is consumed) — re-firing then
// requires the condition to clear and the quiet period to expire.
func (m *Monitor) evalThreshold(key signalKey, condition bool, now int64, build func() MonitoringSignal) {
	state := m.stateFor(key)
	if !condition {
		state.active = false // re-arm
		return
	}
	if state.active {
		return // persisting — edge-triggered, no re-fire
	}
	if !m.allowFire(state, now) {
		state.active = true // suppressed transition; not retried
		return
	}
	m.emit(build())
	state.lastFiredMs = now
	state.active = true
}

// allowFire reports whether the key may fire at now under the quiet period.
func (m *Monitor) allowFire(state *keyState, now int64) bool {
	return state.lastFiredMs == 0 || now-state.lastFiredMs >= m.cfg.QuietPeriodMs
}

// stateFor returns the key's firing state, creating it on first touch.
func (m *Monitor) stateFor(key signalKey) *keyState {
	state, ok := m.firingState[key]
	if !ok {
		state = &keyState{}
		m.firingState[key] = state
	}
	return state
}

// emit hands one signal to the Sink synchronously. A panicking Emit is
// recovered so a broken recipient cannot kill the Monitor; the signal is
// lost — best-effort by design, never retried.
func (m *Monitor) emit(signal MonitoringSignal) {
	defer func() {
		// Recovered by design (design §7): the Monitor keeps running.
		_ = recover()
	}()
	m.sink.Emit(signal)
}
