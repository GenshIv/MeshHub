// Package monitoring implements MeshHub's minimal operational monitoring
// (Stage 9.9) over the data observability.Processor already retains, per the
// approved design docs/stage9-8-operational-monitoring-design.md.
//
// The Monitor is a pure, read-only poller: on its own goroutine it evaluates
// a fixed set of conditions against Processor snapshots and pushes best-effort
// notifications to a Sink. It never mutates the Processor, never touches
// transport or logging, never stores records, and never reacts to a signal
// itself — monitoring is notification, not control.
//
// Delivery is best-effort by explicit constraint: no delivery guarantee, no
// acknowledgment queue, no retry, no persistence. Signals may be lost at the
// Sink boundary, at the lossy window, or between discrete ticks.
//
// The Monitor is opt-in and inert: nothing runs unless a deployment supplies a
// Sink and Config and starts Run. MeshHub ships no Sink adapter — concrete
// recipients are a deployment choice (design §12).
package monitoring

import (
	"fmt"
	"time"

	"meshhub/internal/observability"
)

// SignalKind distinguishes the two operational signal categories. There is no
// rule engine and no per-deployment condition authoring: the condition set is
// code, the tunables are numbers in Config.
type SignalKind string

const (
	// SignalDeviationDetected forwards an analytical deviation the Processor
	// reported in its current Behavior() snapshot — kind, scope, and evidence
	// verbatim. The Monitor recomputes nothing and adds no interpretation.
	SignalDeviationDetected SignalKind = "deviation_detected"
	// SignalThresholdExceeded reports a configured threshold condition firing
	// over observed window values (error response statuses, per-direction
	// latest duration).
	SignalThresholdExceeded SignalKind = "threshold_exceeded"
)

// MonitoringSignal is one operational notification. Every field is a copy of
// an observed value or a configured threshold — the signal stores no records.
// All fields are scalars/strings, so a future transport adapter can marshal
// the signal with SilentJSON without registries over maps.
type MonitoringSignal struct {
	// Kind is the signal category.
	Kind SignalKind `json:"kind"`
	// DeviationKind is the Processor's deviation kind, verbatim — set only for
	// deviation_detected signals.
	DeviationKind observability.DeviationKind `json:"deviation_kind,omitempty"`
	// Source, Destination, Service, TraceID carry the scope as observed; empty
	// when not applicable to the condition or deviation kind.
	Source      string `json:"source,omitempty"`
	Destination string `json:"destination,omitempty"`
	Service     string `json:"service,omitempty"`
	TraceID     string `json:"trace_id,omitempty"`
	// Observed is a human-readable statement of the observed quantities; for
	// deviation signals it is the Processor's Evidence verbatim (caveats like
	// "preliminary window-half split" travel with the signal).
	Observed string `json:"observed"`
	// Threshold is the configured condition that fired, as observed text; empty
	// for deviation signals (deviations are findings, not thresholds).
	Threshold string `json:"threshold,omitempty"`
	// FirstObservedMs and LastObservedMs are the window/observation bounds
	// underlying the signal.
	FirstObservedMs int64 `json:"first_observed_ms,omitempty"`
	LastObservedMs  int64 `json:"last_observed_ms,omitempty"`
	// EmittedAtMs is the tick time at which the signal was emitted (UnixMilli).
	EmittedAtMs int64 `json:"emitted_at_ms"`
}

// Sink delivers a signal to an external recipient. Contract:
//   - Emit is called synchronously on the Monitor's goroutine, once per fired
//     signal, and must return promptly;
//   - the Monitor never retries, never buffers beyond the in-flight call,
//     never persists, and never blocks the transport or logging paths;
//   - a panicking Emit is recovered (the Monitor keeps running); a failing or
//     slow Sink loses signals — by design, not by accident.
type Sink interface {
	Emit(signal MonitoringSignal)
}

// Config holds the Monitor's tunables — one flat struct, no config language,
// no nesting, no dynamic reload, no per-signal rules. Validation happens at
// construction (NewMonitor); there is no runtime mutation — changing a
// threshold means restarting with new values.
type Config struct {
	// EvaluationInterval is the tick period. Default 5s; must be > 0.
	EvaluationInterval time.Duration
	// ErrorThreshold is the number of request records carrying an error
	// response status (Status >= 400) the retained window must currently hold
	// for threshold_exceeded to fire at or above it. It is compared against
	// the existing ByEvent("http.request") view values — never a monitor-side
	// counter or watermark. Default 1 (any error outcome in the window).
	ErrorThreshold int
	// DurationThresholdMs fires threshold_exceeded when a direction's latest
	// observed exchange duration reaches it. Default 0 = disabled.
	DurationThresholdMs int64
	// QuietPeriodMs is the minimum interval between firings of the same
	// signal key (flapping guard). Default 60000.
	QuietPeriodMs int64
}

// DefaultConfig returns the provisional out-of-the-box defaults: a 5s tick,
// the error condition enabled at 1 (reacting to errors appearing is a required
// signal), the duration threshold disabled, and a 60s quiet period. Every
// default is provisional and an owner decision, exactly like
// observability.DefaultCapacity.
func DefaultConfig() Config {
	return Config{
		EvaluationInterval:  5 * time.Second,
		ErrorThreshold:      1,
		DurationThresholdMs: 0,
		QuietPeriodMs:       60000,
	}
}

// validate rejects invalid values with no silent clamping (design §6).
func (c Config) validate() error {
	if c.EvaluationInterval <= 0 {
		return fmt.Errorf("monitoring: EvaluationInterval must be > 0, got %s", c.EvaluationInterval)
	}
	if c.ErrorThreshold < 1 {
		return fmt.Errorf("monitoring: ErrorThreshold must be >= 1, got %d", c.ErrorThreshold)
	}
	if c.DurationThresholdMs < 0 {
		return fmt.Errorf("monitoring: DurationThresholdMs must be >= 0, got %d", c.DurationThresholdMs)
	}
	if c.QuietPeriodMs < 0 {
		return fmt.Errorf("monitoring: QuietPeriodMs must be >= 0, got %d", c.QuietPeriodMs)
	}
	return nil
}
