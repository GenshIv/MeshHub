// Package observability provides a minimal in-process data-processing
// foundation over MeshHub's existing structured log records.
//
// The existing MeshHub logging is the source of facts. This package consumes
// those records — it does not generate, intercept, or emit any transport events,
// it is not wired into any transport path, and it is never a dependency of
// transport correctness. Records are preserved exactly as received: identifiers,
// timestamps, and levels are never rewritten, corrected, or rejected.
//
// In cmd/meshhub/main.go the processor is attached to the logger as a passive
// sink (internal/logging.Logger.SetSink). The handoff is asynchronous and
// bounded: the logger hands each emitted record to a dedicated drain goroutine
// through a bounded queue and never blocks on the sink. Records may be lost —
// when the queue is full (the oldest pending record is discarded to make room
// for the newest), or when the process exits before queued records are
// forwarded. This is not a guaranteed-delivery channel.
//
// The handoff queue and the processor's own retained window are separate
// bounded buffers; both discard the oldest record when full (drop-oldest) and
// both are lossy — neither provides a delivery guarantee.
//
// # The analytical model
//
// The core unit of analysis in this package is ONE completed transport request
// together with the response it received — an exchange. It is never split,
// reassembled out of multiple records, or re-derived from the response
// endpoint. The only record of an exchange is the `http.request` record emitted
// by the request handler after the transport processing completes; the response
// is part of the exchange and is NEVER treated as a separate analytical entity.
//
// A record is a completed exchange only when all of the following hold:
//   - Event == "http.request" — the exchange's single authoritative record.
//   - TraceID is not empty — correlation is mandatory for an analytical
//     exchange; records without a trace ID never participate in exchange
//     statistics. Trace IDs are grouping keys, never unique request
//     identifiers, and never a causal chain.
//
// The HTTP Status carried on the record is NEVER used for admission. A
// record is counted as a completed exchange regardless of the status it
// carries — a 4xx or 5xx obtained as the result of a completed transport
// exchange is the exchange's result, not an exclusion.
//
// Records that fail any of these checks are never counted as exchanges. They
// are reported separately in BehaviorAnalysis.Exclusions — never silently
// dropped, never counted as errors-in-stats.
//
// Explicitly excluded from the analytical model:
//   - http.response — the response is part of the original request's exchange,
//     never a standalone entity; the response endpoint's record carries no
//     Status at all.
//   - http.poll — an internal delivery mechanism, not a transport exchange.
//   - http.publish and every other event type — no publish/poll/separate
//     response is a transport request.
//   - Any `To → From` direction derived from a response record — direction is
//     always From → To as the envelope carries it.
//
// Everything in Behavior() is computed from completed exchanges only:
// the count of completed exchanges, the count by direction (From → To), the
// time range of exchange observations, exchange durations, intervals between
// requests, per-direction and per-service and per-trace views, and statistical
// deviations from ordinary values. Per-trace computation uses only completed
// exchanges with a non-empty TraceID. Per-service views are an overlay on the
// exchange statistics — never an independent data source, and never presented
// as lifecycle state (no registration, deregistration, health, generation, or
// availability fact is derivable from any existing record).
//
// A deviation is an analytical finding about the retained window, never a
// diagnosis. It is never presented as a cause, a confirmation of any root
// cause, or evidence of any internal state. It is equally never a proof of
// disappearance — absence of observed exchanges is reported as an unobserved
// view, never asserted as stopped, unhealthy, or crashed.
//
// Earlier/later window-half comparisons are PRELIMINARY OBSERVATIONS only —
// never established baselines. Interval statistics are reported as meaningful
// only when enough observations exist (>= minBaselineIntervals); otherwise the
// view is explicitly reported as insufficient history.
//
// Nothing in this package inspects or parses message payloads, and no fields
// are invented beyond the concrete logging.LogRecord schema.
package observability

import (
	"fmt"
	"sort"
	"sync"

	"meshhub/internal/logging"
)

// DefaultCapacity is the provisional default retained-record capacity.
//
// The exact number is an owner decision; it is NOT an approved production
// sizing decision and must not be treated as one. The default exists only to
// make the foundation usable. With the drop-oldest policy below, the retained
// window is a trailing sample of the most recent activity — the oldest
// retained record is evicted when the window is full.
const DefaultCapacity = 4096

// Window describes the retained record window of a Processor.
type Window struct {
	// OldestTimestamp is the timestamp of the oldest retained record (UnixMilli).
	// It is 0 when the retained window is empty.
	OldestTimestamp int64
	// NewestTimestamp is the timestamp of the newest retained record (UnixMilli).
	// It is 0 when the retained window is empty.
	NewestTimestamp int64
	// Retained is the number of records currently retained.
	Retained int
	// Dropped is the total number of records evicted from the retained window
	// due to retention limits (drop-oldest behavior). It counts every record
	// evicted because the window was full — the record that arrived first into
	// the window is evicted to make room for the newest record.
	Dropped int
}

// Gap is an idle interval between two retained records. It reports the observed
// interval between the last record before the interval and the first record
// after it — it is NOT a claim that operations happened or were missed between
// the two. Gaps are only reported for records carrying a non-zero timestamp and
// for intervals at or above the requested threshold.
type Gap struct {
	// Start is the timestamp of the last record before the gap (UnixMilli).
	Start int64
	// End is the timestamp of the first record after the gap (UnixMilli).
	End int64
	// DurationMs is End - Start.
	DurationMs int64
}

// entry is the internal retained-window record: the caller-supplied record plus
// a stable arrival sequence used to order records with equal timestamps.
type entry struct {
	rec logging.LogRecord
	seq int
}

// Processor is a bounded in-memory processor for MeshHub log records.
//
// It is append-only: records are preserved as received and never mutated,
// re-sorted internally, or enriched. Capacity-exhaustion behavior is drop-oldest
// (the oldest retained record is evicted to make room for the newest — the
// retained window is a trailing sample of recent activity, not a complete
// history); the default capacity is provisional and is an owner decision.
// Every method is safe for concurrent use.
type Processor struct {
	mu       sync.Mutex
	capacity int
	entries  []entry
	dropped  int
	nextSeq  int
}

// NewProcessor creates a Processor retaining at most capacity records.
// A capacity <= 0 selects DefaultCapacity.
func NewProcessor(capacity int) *Processor {
	if capacity <= 0 {
		capacity = DefaultCapacity
	}
	return &Processor{
		capacity: capacity,
		entries:  make([]entry, 0, capacity),
	}
}

// Add preserves a record in the retained window. When the window is full, the
// oldest retained record — the one that arrived first into the window — is
// evicted to make room for the newest record (drop-oldest), and the dropped
// counter is incremented. Eviction is by processor arrival order, never by
// Timestamp: records may arrive out of timestamp order. The caller owns its
// record; Add takes a copy under the mutex.
func (p *Processor) Add(rec logging.LogRecord) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.entries = append(p.entries, entry{rec: rec, seq: p.nextSeq})
	p.nextSeq++
	if len(p.entries) > p.capacity {
		p.entries = p.entries[1:] // evict the oldest retained record
		p.dropped++
	}
}

// Len returns the number of records currently retained.
func (p *Processor) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.entries)
}

// Dropped returns the total number of records evicted from the retained
// window because it was full (drop-oldest). It counts every record evicted
// due to retention limits — never a record rejected or silently lost, since
// every record passed to Add is retained until the window overflows.
func (p *Processor) Dropped() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.dropped
}

// windowLocked computes the retained window bounds. The caller must hold p.mu.
func (p *Processor) windowLocked() Window {
	if len(p.entries) == 0 {
		return Window{Dropped: p.dropped}
	}
	oldest, newest := p.entries[0].rec.Timestamp, p.entries[0].rec.Timestamp
	for _, e := range p.entries {
		if e.rec.Timestamp < oldest {
			oldest = e.rec.Timestamp
		}
		if e.rec.Timestamp > newest {
			newest = e.rec.Timestamp
		}
	}
	return Window{
		OldestTimestamp: oldest,
		NewestTimestamp: newest,
		Retained:        len(p.entries),
		Dropped:         p.dropped,
	}
}

// Window reports the retained window bounds and the total dropped count.
func (p *Processor) Window() Window {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.windowLocked()
}

// Events returns the retained records in observed order: sorted ascending by
// Timestamp, with equal timestamps ordered by arrival sequence (records with a
// zero timestamp group at the start, as received). The returned slice is a copy.
func (p *Processor) Events() []logging.LogRecord {
	p.mu.Lock()
	defer p.mu.Unlock()
	ordered := make([]entry, len(p.entries))
	copy(ordered, p.entries)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].rec.Timestamp != ordered[j].rec.Timestamp {
			return ordered[i].rec.Timestamp < ordered[j].rec.Timestamp
		}
		return ordered[i].seq < ordered[j].seq
	})
	out := make([]logging.LogRecord, len(ordered))
	for i, e := range ordered {
		out[i] = e.rec
	}
	return out
}

// Traces returns the distinct non-empty trace IDs observed in the retained
// window, ordered by first occurrence (chronological). A trace ID is returned
// as received — including one that appears in unrelated executions. It is never
// treated as a unique execution or business-process key.
//
// This is a chronological view over the retained window, not an exchange-level
// statistic: records without a trace ID never appear, and exchanges that are
// excluded from exchange statistics still contribute their trace ID here as
// received. Behavior() is the source of exchange-level statistics.
func (p *Processor) Traces() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	type first struct {
		ts  int64
		seq int
	}
	type traceInfo struct {
		trace string
		ts    int64
		seq   int
	}
	seen := map[string]first{}
	for _, e := range p.entries {
		t := e.rec.TraceID
		if t == "" {
			continue
		}
		if prev, ok := seen[t]; !ok || e.rec.Timestamp < prev.ts ||
			(e.rec.Timestamp == prev.ts && e.seq < prev.seq) {
			seen[t] = first{e.rec.Timestamp, e.seq}
		}
	}
	traces := make([]traceInfo, 0, len(seen))
	for t, f := range seen {
		traces = append(traces, traceInfo{t, f.ts, f.seq})
	}
	sort.SliceStable(traces, func(i, j int) bool {
		if traces[i].ts != traces[j].ts {
			return traces[i].ts < traces[j].ts
		}
		return traces[i].seq < traces[j].seq
	})
	out := make([]string, 0, len(traces))
	for _, t := range traces {
		out = append(out, t.trace)
	}
	return out
}

// ByTrace returns the retained records carrying the given trace ID, in
// observed order. The observed chain is returned as received — it may contain
// records excluded from exchange statistics (rejected attempts, non-request
// events) — it is a chronological view, never an exchange-level statistic.
// ByTrace("") returns the retained records that carry no trace ID (unassociated
// observations), as received.
func (p *Processor) ByTrace(traceID string) []logging.LogRecord {
	p.mu.Lock()
	defer p.mu.Unlock()
	var matches []entry
	for _, e := range p.entries {
		if e.rec.TraceID == traceID {
			matches = append(matches, e)
		}
	}
	sort.SliceStable(matches, func(i, j int) bool {
		if matches[i].rec.Timestamp != matches[j].rec.Timestamp {
			return matches[i].rec.Timestamp < matches[j].rec.Timestamp
		}
		return matches[i].seq < matches[j].seq
	})
	out := make([]logging.LogRecord, len(matches))
	for i, e := range matches {
		out[i] = e.rec
	}
	return out
}

// ByEvent returns the retained records carrying the given event string
// (e.g. "http.request"), in observed order. Unknown events yield an empty slice.
func (p *Processor) ByEvent(event string) []logging.LogRecord {
	p.mu.Lock()
	defer p.mu.Unlock()
	var matches []entry
	for _, e := range p.entries {
		if e.rec.Event == event {
			matches = append(matches, e)
		}
	}
	sort.SliceStable(matches, func(i, j int) bool {
		if matches[i].rec.Timestamp != matches[j].rec.Timestamp {
			return matches[i].rec.Timestamp < matches[j].rec.Timestamp
		}
		return matches[i].seq < matches[j].seq
	})
	out := make([]logging.LogRecord, len(matches))
	for i, e := range matches {
		out[i] = e.rec
	}
	return out
}

// LevelStats returns the count of retained records per Level string
// (e.g. "info", "warn", "error"), preserved as received. Unknown levels are
// reported as-is. It is a chronological level breakdown, not an exchange
// statistic.
func (p *Processor) LevelStats() map[string]int {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := map[string]int{}
	for _, e := range p.entries {
		out[e.rec.Level] = out[e.rec.Level] + 1
	}
	return out
}

// Errors returns the retained records with Level "error" or a non-empty
// Error field, in observed order. Records with only an error-ish Level (e.g.
// "warn") but no error text are NOT included; use LevelStats for level counts.
func (p *Processor) Errors() []logging.LogRecord {
	p.mu.Lock()
	defer p.mu.Unlock()
	var matches []entry
	for _, e := range p.entries {
		if e.rec.Level == "error" || e.rec.Error != "" {
			matches = append(matches, e)
		}
	}
	sort.SliceStable(matches, func(i, j int) bool {
		if matches[i].rec.Timestamp != matches[j].rec.Timestamp {
			return matches[i].rec.Timestamp < matches[j].rec.Timestamp
		}
		return matches[i].seq < matches[j].seq
	})
	out := make([]logging.LogRecord, len(matches))
	for i, e := range matches {
		out[i] = e.rec
	}
	return out
}

// Gaps returns the idle intervals between consecutive retained records
// (in observed order) whose length is at or above minDurationMs. Records with
// a zero timestamp are excluded from gap detection. A returned gap reports the
// observed interval only — it is not a claim that operations happened, were
// missed, or failed in between. The result is ordered by Start.
func (p *Processor) Gaps(minDurationMs int64) []Gap {
	p.mu.Lock()
	defer p.mu.Unlock()
	ordered := make([]entry, len(p.entries))
	copy(ordered, p.entries)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].rec.Timestamp != ordered[j].rec.Timestamp {
			return ordered[i].rec.Timestamp < ordered[j].rec.Timestamp
		}
		return ordered[i].seq < ordered[j].seq
	})
	var gaps []Gap
	for i := 1; i < len(ordered); i++ {
		prev, cur := ordered[i-1].rec, ordered[i].rec
		if prev.Timestamp <= 0 || cur.Timestamp <= 0 {
			continue
		}
		delta := cur.Timestamp - prev.Timestamp
		if delta >= minDurationMs {
			gaps = append(gaps, Gap{
				Start:      prev.Timestamp,
				End:        cur.Timestamp,
				DurationMs: delta,
			})
		}
	}
	return gaps
}

// Behavior-analysis thresholds. These are analysis heuristics — comparisons
// between observed quantities — not correctness parameters and not registry
// or transport semantics. They are deliberately simple, documented, and never
// presented as proof of any root cause. A fired deviation is an analytical
// finding about the retained window, never a diagnosis. They are provisional
// and provisional-only: they are NOT approved production rules.
const (
	// minBaselineIntervals is the minimum number of inter-exchange
	// intervals required for a view's interval statistics to be reported as
	// a baseline. Below this, the view is reported as insufficient history.
	minBaselineIntervals = 3
	// intervalIncreaseFactor is the factor by which the most recent
	// inter-exchange interval may exceed the mean interval before an
	// interval_increase deviation is reported.
	intervalIncreaseFactor = 3.0
	// intervalIncreaseFloorMs is the minimum absolute last-interval size
	// (ms) required for an interval_increase deviation — a 3x-of-a-tiny-mean
	// is not a meaningful signal.
	intervalIncreaseFloorMs = 100
	// durationIncreaseFactor is the factor by which the most recent observed
	// exchange duration may exceed the mean duration before a
	// duration_increase deviation is reported.
	durationIncreaseFactor = 3.0
	// durationIncreaseFloorMs is the minimum absolute most-recent-duration
	// size (ms) required for a duration_increase deviation.
	durationIncreaseFloorMs = 100
	// volumeDropRatio is the ratio (later / earlier) below which an observed
	// view's later-half exchange count is reported as a volume_drop.
	volumeDropRatio = 0.25
	// traceDelayFloorMs is the minimum absolute max inter-record gap (ms)
	// required for a trace_delay deviation.
	traceDelayFloorMs = 10
)

// isCompletedExchange reports whether the record is a completed transport
// exchange under the documented semantics: Event == "http.request" and a
// non-empty TraceID. The HTTP Status the record carries is never consulted —
// 4xx and 5xx results are counted exactly like successful ones.
//
// All records that fail these checks — every record without a TraceID and
// every record with a non-request event — carry no completed-exchange
// semantics and are reported separately, never counted.
func isCompletedExchange(rec logging.LogRecord) bool {
	return rec.Event == "http.request" && rec.TraceID != ""
}

// ExchangeObservation is the derived per-(Source, Destination) view over
// completed exchanges — the From → To directional relationship, computed from
// the exchange record exactly as the envelope carries it.
//
// Source is the From (origin), Destination is the To (target). No reverse
// direction is ever reported; a response record never creates a second
// exchange in the reverse direction.
type ExchangeObservation struct {
	// Source is the origin service as received on the exchanges (From).
	Source string
	// Destination is the target service as received on the exchanges (To).
	Destination string
	// Total is the number of completed exchanges for this direction, including
	// exchanges with a zero timestamp or a zero duration.
	Total int
	// WithDuration is the number of those exchanges carrying a non-zero DurationMs.
	WithDuration int
	// TimestampedRecords is the number of those exchanges carrying a non-zero
	// timestamp.
	TimestampedRecords int
	// FirstObserved is the earliest non-zero timestamp among the direction's
	// exchanges (UnixMilli). It is 0 when no exchange carries a non-zero
	// timestamp.
	FirstObserved int64
	// LastObserved is the latest non-zero timestamp among the direction's
	// exchanges (UnixMilli). It is 0 when no exchange carries a non-zero
	// timestamp.
	LastObserved int64
	// SpanMs is LastObserved - FirstObserved (0 when fewer than two
	// non-zero-timestamp exchanges exist).
	SpanMs int64
	// TotalDurationMs is the sum of DurationMs over exchanges with a non-zero
	// DurationMs.
	TotalDurationMs int64
	// MeanDurationMs is TotalDurationMs / WithDuration (0 when WithDuration == 0).
	MeanDurationMs float64
	// MedianDurationMs is the median of non-zero DurationMs values (0 when
	// WithDuration == 0).
	MedianDurationMs float64
	// MinDurationMs is the smallest non-zero DurationMs (0 when WithDuration == 0).
	MinDurationMs int64
	// MaxDurationMs is the largest non-zero DurationMs (0 when WithDuration == 0).
	MaxDurationMs int64
	// LastDurationMs is the DurationMs of the most recently timestamped
	// exchange carrying a non-zero DurationMs (0 when none).
	LastDurationMs int64
	// Intervals is the number of observed inter-exchange intervals — the
	// count of consecutive non-zero-timestamp exchanges minus one.
	Intervals int
	// MeanIntervalMs is the arithmetic mean of the observed intervals. It is
	// NOT a reliable baseline statistic below minBaselineIntervals; use
	// EnoughForBaseline to check.
	MeanIntervalMs float64
	// MedianIntervalMs is the median of the observed intervals — more robust
	// than the mean when the distribution is skewed by a single long interval.
	MedianIntervalMs float64
	// MinIntervalMs is the smallest observed interval (0 when Intervals == 0).
	MinIntervalMs int64
	// MaxIntervalMs is the largest observed interval (0 when Intervals == 0).
	MaxIntervalMs int64
	// LastIntervalMs is the most recent observed interval (0 when
	// Intervals == 0).
	LastIntervalMs int64
	// EnoughForBaseline reports whether Intervals >= minBaselineIntervals.
	// Only then are the interval statistics meaningful baselines; below the
	// threshold the view is treated as insufficient history.
	EnoughForBaseline bool
	// EarlierExchanges is the number of timestamped exchanges at or before
	// the window's midpoint (Oldest+Newest)/2. It is 0 when no timestamped
	// exchanges exist or the window is degenerate
	// (OldestTimestamp == NewestTimestamp). This is a PRELIMINARY OBSERVATION —
	// never an established baseline.
	EarlierExchanges int
	// LaterExchanges is the number of timestamped exchanges after the
	// window's midpoint. It is 0 under the same conditions as
	// EarlierExchanges. This is a PRELIMINARY OBSERVATION — never an
	// established baseline.
	LaterExchanges int
}

// ServiceObservation is the derived per-service overlay over completed exchanges
// where the service appears as either Source (From) or Destination (To). It is
// an overlay on exchange statistics — never an independent data source, never
// an http.poll-derived view, and never a lifecycle state.
//
// Service identity is preserved as received — MeshHub never rewrites or
// validates client-supplied values. A record where the service is both From
// and To (self-communication) is counted once in Exchanges but contributes to
// both roles.
type ServiceObservation struct {
	// Service is the service identity as received (as From or To).
	Service string
	// Exchanges is the number of completed exchanges where the service appears
	// as either Source or Destination (each record counted once).
	Exchanges int
	// AsSource is the number of those exchanges where the service is the From.
	AsSource int
	// AsDestination is the number of those exchanges where the service is the To.
	AsDestination int
	// Counterparties maps each distinct counterparty service (the other endpoint
	// on an exchange, or the service itself on a self-communication exchange)
	// to the number of exchanges matching that counterparty.
	Counterparties map[string]int
	// DistinctCounterparties is the number of distinct keys in Counterparties.
	DistinctCounterparties int
	// TimestampedRecords is the number of those exchanges carrying a non-zero
	// timestamp.
	TimestampedRecords int
	// FirstObserved is the earliest non-zero timestamp among the service's
	// exchanges (UnixMilli). It is 0 when no exchange carries a non-zero
	// timestamp.
	FirstObserved int64
	// LastObserved is the latest non-zero timestamp among the service's
	// exchanges (UnixMilli). It is 0 when no exchange carries a non-zero
	// timestamp.
	LastObserved int64
	// SpanMs is LastObserved - FirstObserved (0 when fewer than two
	// non-zero-timestamp exchanges exist).
	SpanMs int64
	// TotalDurationMs is the sum of DurationMs over exchanges with a non-zero
	// DurationMs.
	TotalDurationMs int64
	// MeanDurationMs is TotalDurationMs / WithDuration.
	MeanDurationMs float64
	// Intervals is the number of observed inter-exchange intervals — the
	// count of consecutive non-zero-timestamp exchanges minus one.
	Intervals int
	// MeanIntervalMs is the arithmetic mean of the observed intervals.
	// NOT a reliable baseline below minBaselineIntervals.
	MeanIntervalMs float64
	// MedianIntervalMs is the median of the observed intervals.
	MedianIntervalMs float64
	// MinIntervalMs is the smallest observed interval (0 when Intervals == 0).
	MinIntervalMs int64
	// MaxIntervalMs is the largest observed interval (0 when Intervals == 0).
	MaxIntervalMs int64
	// LastIntervalMs is the most recent observed interval (0 when
	// Intervals == 0).
	LastIntervalMs int64
	// EnoughForBaseline reports whether Intervals >= minBaselineIntervals.
	EnoughForBaseline bool
	// EarlierExchanges is the number of timestamped exchanges at or before the
	// window's midpoint. PRELIMINARY — never an established baseline.
	EarlierExchanges int
	// LaterExchanges is the number of timestamped exchanges after the window's
	// midpoint. PRELIMINARY — never an established baseline.
	LaterExchanges int
}

// TracePair preserves the endpoint information of the completed exchanges
// sharing a TraceID, per distinct (Source, Destination) pair. Records sharing
// a trace ID are never merged into a fabricated continuous chain; the pair is
// a fact about the records observed under that trace ID.
type TracePair struct {
	// Source is the Source (From) as received on the exchanges in this pair.
	Source string
	// Destination is the Destination (To) as received on the exchanges in
	// this pair.
	Destination string
	// Records is the number of completed exchanges in this pair.
	Records int
	// FirstObserved is the earliest non-zero timestamp among the pair's
	// exchanges (UnixMilli). It is 0 when no exchange carries a non-zero
	// timestamp.
	FirstObserved int64
	// LastObserved is the latest non-zero timestamp among the pair's
	// exchanges (UnixMilli). It is 0 when no exchange carries a non-zero
	// timestamp.
	LastObserved int64
}

// TraceObservation is the derived per-trace observation over completed exchanges
// carrying the same TraceID. The trace ID is a client-provided value used only
// as the grouping key it already is — the same ID may appear in unrelated
// executions, and the records may be incomplete (missing events, a reused ID).
// The view introduces no causal claim beyond "records sharing this ID were
// observed in this window." The only exchanges that enter this view are
// completed ones; records without a trace ID never participate and are not
// invented as a trace.
type TraceObservation struct {
	// TraceID is the trace ID as received (never rewritten or rejected).
	TraceID string
	// Records is the number of completed exchanges carrying this trace ID.
	Records int
	// TimestampedRecords is the number of those exchanges carrying a non-zero
	// timestamp. Zero-timestamp exchanges are counted in Records but contribute
	// no timestamps, spans, or gaps.
	TimestampedRecords int
	// FirstObserved is the earliest non-zero timestamp among the trace's
	// exchanges (UnixMilli). It is 0 when no exchange carries a non-zero
	// timestamp.
	FirstObserved int64
	// LastObserved is the latest non-zero timestamp among the trace's
	// exchanges (UnixMilli). It is 0 when no exchange carries a non-zero
	// timestamp.
	LastObserved int64
	// SpanMs is LastObserved - FirstObserved (0 when fewer than two
	// non-zero-timestamp exchanges exist).
	SpanMs int64
	// MaxGapMs is the largest gap between consecutive timestamped exchanges
	// within the trace (0 when fewer than two non-zero-timestamp exchanges
	// exist).
	MaxGapMs int64
	// MedianGapMs is the median of the gaps between consecutive timestamped
	// exchanges within the trace (0 when fewer than two non-zero-timestamp
	// exchanges exist). A median is used rather than the mean so a single
	// outlier cannot distort the baseline.
	MedianGapMs float64
	// TotalDurationMs is the sum of DurationMs over exchanges with a non-zero
	// DurationMs.
	TotalDurationMs int64
	// MeanDurationMs is TotalDurationMs / WithDuration.
	MeanDurationMs float64
	// MinDurationMs is the smallest non-zero DurationMs (0 when none).
	MinDurationMs int64
	// MaxDurationMs is the largest non-zero DurationMs (0 when none).
	MaxDurationMs int64
	// Pairs is the per-(Source, Destination) endpoint breakdown of the
	// exchanges carrying this trace ID — distinct pairs, never merged into a
	// fabricated continuous chain. Ordered by (Source, Destination).
	Pairs []TracePair
}

// ExchangeExclusions is the honest breakdown of retained records that did NOT
// participate in exchange statistics. It is never a silent drop: every
// retained record is either counted as a completed exchange or reported here.
type ExchangeExclusions struct {
	// NonRequestEvents is the number of retained records whose event is not
	// "http.request" (http.response, http.poll, http.publish, startup, and
	// every other event type). They are excluded from the analytical model
	// entirely — the response is part of the request's exchange, and
	// publishing/polling are never transport exchanges.
	NonRequestEvents int
	// NoTraceID is the number of http.request records carrying no trace ID.
	// Correlation is mandatory for an analytical exchange, so these records
	// never participate in exchange statistics. This bucket covers the
	// pre-parse rejections (method/content-type/body-read/parse failures),
	// which cannot carry any trace ID.
	NoTraceID int
}

// Total returns the number of retained records that did not participate in
// exchange statistics (the sum of the two buckets above).
func (e ExchangeExclusions) Total() int {
	return e.NonRequestEvents + e.NoTraceID
}

// DeviationKind identifies the analytical heuristic that fired. A deviation
// is an analytical finding about the retained window — never a diagnosis,
// never proof of any root cause, and never evidence of a lifecycle state.
// Exchange-scope deviations describe completed exchanges; service-scope and
// trace-scope deviations describe the service overlay and the trace view, both
// computed from completed exchanges only.
type DeviationKind string

const (
	// DeviationExchangeDisappearance reports that a From/To direction showed at
	// least two timestamped exchanges in the earlier half of the window and
	// none in the later half — previously observed communication that no longer
	// appears. This is a PRELIMINARY observation about the window split, never
	// an established finding of disappearance. It is NOT evidence that a
	// service stopped, crashed, or was deregistered.
	DeviationExchangeDisappearance DeviationKind = "exchange_disappearance"
	// DeviationExchangeVolumeDrop reports that the direction's later-half
	// exchange count is below volumeDropRatio of its earlier-half count (with
	// at least three earlier exchanges).
	DeviationExchangeVolumeDrop DeviationKind = "exchange_volume_drop"
	// DeviationExchangeVolumeIncrease reports that the direction's later-half
	// exchange count is at least 3x its earlier-half count (with at least two
	// earlier exchanges).
	DeviationExchangeVolumeIncrease DeviationKind = "exchange_volume_increase"
	// DeviationExchangeIntervalIncrease reports that the direction's most
	// recent inter-exchange interval exceeds intervalIncreaseFactor times its
	// mean interval (and is at least intervalIncreaseFloorMs).
	DeviationExchangeIntervalIncrease DeviationKind = "exchange_interval_increase"
	// DeviationExchangeDurationIncrease reports that the direction's most
	// recent exchange duration exceeds durationIncreaseFactor times its mean
	// duration (and is at least durationIncreaseFloorMs).
	DeviationExchangeDurationIncrease DeviationKind = "exchange_duration_increase"
	// DeviationServiceDisappearance reports that a service showed at least
	// two timestamped exchanges in the earlier half of the window and none in
	// the later half. This is a PRELIMINARY observation, never a lifecycle
	// finding.
	DeviationServiceDisappearance DeviationKind = "service_disappearance"
	// DeviationServiceVolumeDrop reports that the service's later-half
	// exchange count is below volumeDropRatio of its earlier-half count (with
	// at least three earlier exchanges).
	DeviationServiceVolumeDrop DeviationKind = "service_volume_drop"
	// DeviationTraceDelay reports that the trace's largest inter-exchange gap
	// exceeds 3x its median gap (and is at least traceDelayFloorMs).
	DeviationTraceDelay DeviationKind = "trace_delay"
)

// Deviation is a single analytical finding. The populated scope fields
// depend on the kind: Source/Destination for exchange-level deviations, Service
// for service-level deviations, TraceID for trace-level deviations. Evidence is
// a human-readable statement of the observed quantities — never a cause,
// never an internal state, never a lifecycle transition.
type Deviation struct {
	// Kind is the heuristic that fired.
	Kind DeviationKind
	// Source is the origin service (From) — exchange-level deviations.
	Source string
	// Destination is the target service (To) — exchange-level deviations.
	Destination string
	// Service is the service identity — service-level deviations.
	Service string
	// TraceID is the trace ID as received — trace-level deviations only.
	TraceID string
	// Evidence is a human-readable statement of the observed quantities
	// that triggered the deviation. It never claims a cause.
	Evidence string
}

// BehaviorAnalysis is the derived exchange-centric analysis over the retained
// window. It is built from completed transport exchanges only — nothing else.
//
// The layered views are: (1) the window bounds and the exchange-wide
// statistics (count, time range, durations); (2) per-direction From → To
// observations and a per-service overlay on the same exchanges; (3) per-trace
// observation over completed exchanges with a non-empty trace ID; (4) the
// deviation findings. Retained records that did not participate in exchange
// statistics are reported in Exclusions, never silently dropped.
type BehaviorAnalysis struct {
	// Window is the retained window bounds and the total drop-oldest count,
	// over all retained records (not just completed exchanges).
	Window Window
	// Exchanges is the total number of completed exchanges in the retained
	// window.
	Exchanges int
	// WithDuration is the number of completed exchanges carrying a non-zero
	// DurationMs.
	WithDuration int
	// TotalDurationMs is the sum of DurationMs over completed exchanges with a
	// non-zero DurationMs.
	TotalDurationMs int64
	// MeanDurationMs is TotalDurationMs / WithDuration (0 when WithDuration == 0).
	MeanDurationMs float64
	// MedianDurationMs is the median of non-zero DurationMs over completed
	// exchanges (0 when WithDuration == 0).
	MedianDurationMs float64
	// MinDurationMs is the smallest non-zero DurationMs (0 when WithDuration == 0).
	MinDurationMs int64
	// MaxDurationMs is the largest non-zero DurationMs (0 when WithDuration == 0).
	MaxDurationMs int64
	// ExchangeOldestTimestamp is the earliest non-zero timestamp among completed
	// exchanges (UnixMilli). It is 0 when no completed exchange carries a
	// non-zero timestamp.
	ExchangeOldestTimestamp int64
	// ExchangeNewestTimestamp is the latest non-zero timestamp among completed
	// exchanges (UnixMilli). It is 0 when no completed exchange carries a
	// non-zero timestamp.
	ExchangeNewestTimestamp int64
	// ExchangeSpanMs is ExchangeNewestTimestamp - ExchangeOldestTimestamp (0
	// when fewer than two timestamped exchanges exist).
	ExchangeSpanMs int64
	// ByDirection is the per-(From, To) observation view over completed
	// exchanges, ordered by (Source, Destination) for deterministic output.
	// Records are never paired in the reverse direction.
	ByDirection []ExchangeObservation
	// Services is the per-service overlay over completed exchanges, ordered by
	// Service for deterministic output. It is an overlay on the exchange
	// statistics — never an independent data source.
	Services []ServiceObservation
	// Traces is the per-trace observation view over completed exchanges with a
	// non-empty trace ID, ordered by (FirstObserved, TraceID) for deterministic
	// output. Traces sharing an ID appear exactly once — with the union of all
	// completed exchanges carrying that ID, never merged, split, or rejected.
	Traces []TraceObservation
	// Exclusions is the honest breakdown of retained records that did not
	// participate in exchange statistics (see ExchangeExclusions). Every
	// retained record is either a completed exchange or counted here.
	Exclusions ExchangeExclusions
	// Deviations is the sorted list of analytical findings over the retained
	// window, ordered by (Kind, Source, Destination, Service, TraceID). An
	// empty slice means no heuristic fired — never "no deviation possible".
	Deviations []Deviation
}

// medianFloat returns the median of a non-empty slice of values.
func medianFloat(values []int64) float64 {
	sorted := make([]int64, len(values))
	copy(sorted, values)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	n := len(sorted)
	if n%2 == 1 {
		return float64(sorted[n/2])
	}
	return float64(sorted[n/2-1]+sorted[n/2]) / 2.0
}

// Behavior computes the derived exchange-centric analysis over the retained
// window. It is read-only, deterministic (given the retained window), and
// never mutates the processor or the records. It is never fed back into
// transport, logging, or the registry.
func (p *Processor) Behavior() BehaviorAnalysis {
	p.mu.Lock()
	defer p.mu.Unlock()

	ordered := make([]entry, len(p.entries))
	copy(ordered, p.entries)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].rec.Timestamp != ordered[j].rec.Timestamp {
			return ordered[i].rec.Timestamp < ordered[j].rec.Timestamp
		}
		return ordered[i].seq < ordered[j].seq
	})

	window := p.windowLocked()

	// The window-wide midpoint splits the window into earlier and later halves.
	// It is only meaningful when the window contains more than one distinct
	// timestamp; otherwise no distribution assessment is possible and the
	// halves are left at zero (never faked). This is a PRELIMINARY OBSERVATION
	// for pattern inspection — never an established baseline.
	midpoint := int64(0)
	distributionPossible := window.NewestTimestamp > window.OldestTimestamp
	if distributionPossible {
		midpoint = (window.OldestTimestamp + window.NewestTimestamp) / 2
	}

	// Completed exchanges grouped by (From, To) and by service.
	type pairKey struct{ source, destination string }
	type group struct {
		source, destination string
		records             []entry
	}
	byPair := map[pairKey]*group{}
	byService := map[string]*group{}
	type traceGroup struct {
		trace   string
		records []entry
	}
	byTrace := map[string]*traceGroup{}

	var exclusions ExchangeExclusions
	var exchangeCount, withDuration int
	var totalDurationMs int64
	var durations []int64
	var exchangeTs []int64
	for _, e := range ordered {
		rec := e.rec
		if rec.Event != "http.request" {
			exclusions.NonRequestEvents++
			continue
		}
		if rec.TraceID == "" {
			exclusions.NoTraceID++
			continue
		}
		// Completed exchange — the only record admitted into the exchange view.
		// The HTTP Status the record carries is never consulted: 4xx and 5xx
		// results are counted exactly like successful ones.
		exchangeCount++
		if rec.DurationMs > 0 {
			withDuration++
			totalDurationMs += rec.DurationMs
			durations = append(durations, rec.DurationMs)
		}
		if rec.Timestamp > 0 {
			exchangeTs = append(exchangeTs, rec.Timestamp)
		}

		src, dst := rec.Source, rec.Destination
		// Group by direction — From → To only. No reverse direction is ever
		// derived from any record.
		k := pairKey{src, dst}
		g, ok := byPair[k]
		if !ok {
			g = &group{source: src, destination: dst}
			byPair[k] = g
		}
		g.records = append(g.records, e)

		// Service overlay: each record appears once per service — as From and
		// (when different) as To. A self-communication record is counted in the
		// service's exchanges once but contributes to both roles at read time.
		if src != "" {
			sg, ok := byService[src]
			if !ok {
				sg = &group{source: src}
				byService[src] = sg
			}
			sg.records = append(sg.records, e)
		}
		if dst != "" && dst != src {
			sg, ok := byService[dst]
			if !ok {
				sg = &group{source: dst}
				byService[dst] = sg
			}
			sg.records = append(sg.records, e)
		}

		tg, ok := byTrace[rec.TraceID]
		if !ok {
			tg = &traceGroup{trace: rec.TraceID}
			byTrace[rec.TraceID] = tg
		}
		tg.records = append(tg.records, e)
	}

	var exchangeOldest, exchangeNewest int64
	if len(exchangeTs) > 0 {
		exchangeOldest = exchangeTs[0]
		exchangeNewest = exchangeTs[len(exchangeTs)-1]
	}

	// --- per-direction observations ---
	byDirection := make([]ExchangeObservation, 0, len(byPair))
	for _, g := range byPair {
		obs := ExchangeObservation{
			Source:      g.source,
			Destination: g.destination,
			Total:       len(g.records),
		}
		var ts []int64
		var dts []int64
		var lastDuration int64
		var totalDur int64
		var withDur int
		for _, e := range g.records {
			rec := e.rec
			if rec.DurationMs > 0 {
				withDur++
				totalDur += rec.DurationMs
				dts = append(dts, rec.DurationMs)
				lastDuration = rec.DurationMs
			}
			if rec.Timestamp > 0 {
				ts = append(ts, rec.Timestamp)
				obs.TimestampedRecords++
			}
		}
		obs.WithDuration = withDur
		obs.TotalDurationMs = totalDur
		if withDur > 0 {
			obs.MeanDurationMs = float64(totalDur) / float64(withDur)
			obs.MedianDurationMs = medianFloat(dts)
			obs.MinDurationMs = dts[0]
			obs.MaxDurationMs = dts[0]
			for _, d := range dts {
				if d < obs.MinDurationMs {
					obs.MinDurationMs = d
				}
				if d > obs.MaxDurationMs {
					obs.MaxDurationMs = d
				}
			}
		}
		obs.LastDurationMs = lastDuration
		if len(ts) > 0 {
			obs.FirstObserved = ts[0]
			obs.LastObserved = ts[len(ts)-1]
			obs.SpanMs = ts[len(ts)-1] - ts[0]
			obs.Intervals = len(ts) - 1
			if obs.Intervals > 0 {
				intervals := make([]int64, 0, len(ts)-1)
				for i := 1; i < len(ts); i++ {
					intervals = append(intervals, ts[i]-ts[i-1])
				}
				obs.MinIntervalMs = intervals[0]
				obs.MaxIntervalMs = intervals[0]
				var sum float64
				for _, d := range intervals {
					if d < obs.MinIntervalMs {
						obs.MinIntervalMs = d
					}
					if d > obs.MaxIntervalMs {
						obs.MaxIntervalMs = d
					}
					sum += float64(d)
				}
				obs.MeanIntervalMs = sum / float64(len(intervals))
				obs.MedianIntervalMs = medianFloat(intervals)
				obs.LastIntervalMs = intervals[len(intervals)-1]
				obs.EnoughForBaseline = obs.Intervals >= minBaselineIntervals
			}
			if distributionPossible {
				for _, t := range ts {
					if t <= midpoint {
						obs.EarlierExchanges++
					} else {
						obs.LaterExchanges++
					}
				}
			}
		}
		byDirection = append(byDirection, obs)
	}
	sort.Slice(byDirection, func(i, j int) bool {
		if byDirection[i].Source != byDirection[j].Source {
			return byDirection[i].Source < byDirection[j].Source
		}
		return byDirection[i].Destination < byDirection[j].Destination
	})

	// --- per-service overlay (exchanges only) ---
	services := make([]ServiceObservation, 0, len(byService))
	for _, g := range byService {
		obs := ServiceObservation{
			Service:        g.source,
			Exchanges:      len(g.records),
			Counterparties: map[string]int{},
		}
		var ts []int64
		var dts []int64
		var totalDur int64
		var withDur int
		for _, e := range g.records {
			rec := e.rec
			if rec.Source == g.source {
				obs.AsSource++
			}
			if rec.Destination == g.source {
				obs.AsDestination++
			}
			// Counterparty = the other endpoint (or the service itself on a
			// self-communication exchange).
			if rec.Source == g.source && rec.Destination != "" {
				obs.Counterparties[rec.Destination]++
			} else if rec.Destination == g.source && rec.Source != "" {
				obs.Counterparties[rec.Source]++
			}
			if rec.DurationMs > 0 {
				withDur++
				totalDur += rec.DurationMs
				dts = append(dts, rec.DurationMs)
			}
			if rec.Timestamp > 0 {
				ts = append(ts, rec.Timestamp)
				obs.TimestampedRecords++
			}
		}
		obs.DistinctCounterparties = len(obs.Counterparties)
		obs.TotalDurationMs = totalDur
		if withDur > 0 {
			obs.MeanDurationMs = float64(totalDur) / float64(withDur)
		}
		if len(ts) > 0 {
			obs.FirstObserved = ts[0]
			obs.LastObserved = ts[len(ts)-1]
			obs.SpanMs = ts[len(ts)-1] - ts[0]
			obs.Intervals = len(ts) - 1
			if obs.Intervals > 0 {
				intervals := make([]int64, 0, len(ts)-1)
				for i := 1; i < len(ts); i++ {
					intervals = append(intervals, ts[i]-ts[i-1])
				}
				obs.MinIntervalMs = intervals[0]
				obs.MaxIntervalMs = intervals[0]
				var sum float64
				for _, d := range intervals {
					if d < obs.MinIntervalMs {
						obs.MinIntervalMs = d
					}
					if d > obs.MaxIntervalMs {
						obs.MaxIntervalMs = d
					}
					sum += float64(d)
				}
				obs.MeanIntervalMs = sum / float64(len(intervals))
				obs.MedianIntervalMs = medianFloat(intervals)
				obs.LastIntervalMs = intervals[len(intervals)-1]
				obs.EnoughForBaseline = obs.Intervals >= minBaselineIntervals
			}
			if distributionPossible {
				for _, t := range ts {
					if t <= midpoint {
						obs.EarlierExchanges++
					} else {
						obs.LaterExchanges++
					}
				}
			}
		}
		services = append(services, obs)
	}
	sort.Slice(services, func(i, j int) bool {
		return services[i].Service < services[j].Service
	})

	// --- per-trace observations (completed exchanges only) ---
	traces := make([]TraceObservation, 0, len(byTrace))
	for _, w := range byTrace {
		obs := TraceObservation{
			TraceID: w.trace,
			Records: len(w.records),
		}
		pairWork := map[pairKey]*TracePair{}
		var ts []int64
		var dts []int64
		var totalDur int64
		var withDur int
		for _, e := range w.records {
			rec := e.rec
			if rec.DurationMs > 0 {
				withDur++
				totalDur += rec.DurationMs
				dts = append(dts, rec.DurationMs)
			}
			if rec.Timestamp > 0 {
				ts = append(ts, rec.Timestamp)
				obs.TimestampedRecords++
			}
			src, dst := rec.Source, rec.Destination
			k := pairKey{src, dst}
			pw, ok := pairWork[k]
			if !ok {
				pw = &TracePair{Source: src, Destination: dst}
				pairWork[k] = pw
			}
			pw.Records++
			if rec.Timestamp > 0 {
				if pw.FirstObserved == 0 || rec.Timestamp < pw.FirstObserved {
					pw.FirstObserved = rec.Timestamp
				}
				if rec.Timestamp > pw.LastObserved {
					pw.LastObserved = rec.Timestamp
				}
			}
		}
		obs.TotalDurationMs = totalDur
		if withDur > 0 {
			obs.MeanDurationMs = float64(totalDur) / float64(withDur)
			obs.MinDurationMs = dts[0]
			obs.MaxDurationMs = dts[0]
			for _, d := range dts {
				if d < obs.MinDurationMs {
					obs.MinDurationMs = d
				}
				if d > obs.MaxDurationMs {
					obs.MaxDurationMs = d
				}
			}
		}
		if len(ts) > 0 {
			obs.FirstObserved = ts[0]
			obs.LastObserved = ts[len(ts)-1]
			obs.SpanMs = ts[len(ts)-1] - ts[0]
			var gaps []int64
			for i := 1; i < len(ts); i++ {
				d := ts[i] - ts[i-1]
				gaps = append(gaps, d)
				if d > obs.MaxGapMs {
					obs.MaxGapMs = d
				}
			}
			if len(gaps) > 0 {
				obs.MedianGapMs = medianFloat(gaps)
			}
		}
		// Preserve pairs deterministically.
		for _, pw := range pairWork {
			obs.Pairs = append(obs.Pairs, *pw)
		}
		sort.Slice(obs.Pairs, func(i, j int) bool {
			if obs.Pairs[i].Source != obs.Pairs[j].Source {
				return obs.Pairs[i].Source < obs.Pairs[j].Source
			}
			return obs.Pairs[i].Destination < obs.Pairs[j].Destination
		})
		traces = append(traces, obs)
	}
	sort.Slice(traces, func(i, j int) bool {
		if traces[i].FirstObserved != traces[j].FirstObserved {
			return traces[i].FirstObserved < traces[j].FirstObserved
		}
		return traces[i].TraceID < traces[j].TraceID
	})

	// --- deviations (analytical findings, never causes) ---
	deviations := make([]Deviation, 0)

	// Exchange-scope deviations (per direction).
	for _, ex := range byDirection {
		if ex.EarlierExchanges >= 2 && ex.LaterExchanges == 0 {
			deviations = append(deviations, Deviation{
				Kind:        DeviationExchangeDisappearance,
				Source:      ex.Source,
				Destination: ex.Destination,
				Evidence: fmt.Sprintf(
					"%d timestamped exchanges in the earlier half of the window, 0 in the later half (preliminary window-half split)",
					ex.EarlierExchanges),
			})
		}
		if ex.EarlierExchanges >= 3 && ex.LaterExchanges >= 1 &&
			float64(ex.LaterExchanges) < volumeDropRatio*float64(ex.EarlierExchanges) {
			deviations = append(deviations, Deviation{
				Kind:        DeviationExchangeVolumeDrop,
				Source:      ex.Source,
				Destination: ex.Destination,
				Evidence: fmt.Sprintf(
					"earlier half: %d exchanges, later half: %d exchanges (%.0f%%, preliminary window-half split)",
					ex.EarlierExchanges, ex.LaterExchanges,
					100*float64(ex.LaterExchanges)/float64(ex.EarlierExchanges)),
			})
		}
		if ex.EarlierExchanges >= 2 && ex.LaterExchanges >= 3*ex.EarlierExchanges {
			deviations = append(deviations, Deviation{
				Kind:        DeviationExchangeVolumeIncrease,
				Source:      ex.Source,
				Destination: ex.Destination,
				Evidence: fmt.Sprintf(
					"earlier half: %d exchanges, later half: %d exchanges (%.1fx, preliminary window-half split)",
					ex.EarlierExchanges, ex.LaterExchanges,
					float64(ex.LaterExchanges)/float64(ex.EarlierExchanges)),
			})
		}
		if ex.EnoughForBaseline && ex.LastIntervalMs >= intervalIncreaseFloorMs &&
			float64(ex.LastIntervalMs) >= intervalIncreaseFactor*ex.MeanIntervalMs {
			deviations = append(deviations, Deviation{
				Kind:        DeviationExchangeIntervalIncrease,
				Source:      ex.Source,
				Destination: ex.Destination,
				Evidence: fmt.Sprintf(
					"last interval %dms is %.1fx the mean %.1fms over %d intervals",
					ex.LastIntervalMs,
					float64(ex.LastIntervalMs)/ex.MeanIntervalMs,
					ex.MeanIntervalMs, ex.Intervals),
			})
		}
		if ex.WithDuration > 0 && ex.LastDurationMs >= durationIncreaseFloorMs &&
			float64(ex.LastDurationMs) >= durationIncreaseFactor*ex.MeanDurationMs {
			deviations = append(deviations, Deviation{
				Kind:        DeviationExchangeDurationIncrease,
				Source:      ex.Source,
				Destination: ex.Destination,
				Evidence: fmt.Sprintf(
					"last exchange duration %dms is %.1fx the mean %.1fms over %d exchanges with a duration",
					ex.LastDurationMs,
					float64(ex.LastDurationMs)/ex.MeanDurationMs,
					ex.MeanDurationMs, ex.WithDuration),
			})
		}
	}

	// Service-scope deviations (per-service overlay).
	for _, svc := range services {
		if svc.EarlierExchanges >= 2 && svc.LaterExchanges == 0 {
			deviations = append(deviations, Deviation{
				Kind:    DeviationServiceDisappearance,
				Service: svc.Service,
				Evidence: fmt.Sprintf(
					"%d timestamped exchanges in the earlier half of the window, 0 in the later half (preliminary window-half split)",
					svc.EarlierExchanges),
			})
		}
		if svc.EarlierExchanges >= 3 && svc.LaterExchanges >= 1 &&
			float64(svc.LaterExchanges) < volumeDropRatio*float64(svc.EarlierExchanges) {
			deviations = append(deviations, Deviation{
				Kind:    DeviationServiceVolumeDrop,
				Service: svc.Service,
				Evidence: fmt.Sprintf(
					"earlier half: %d exchanges, later half: %d exchanges (%.0f%%, preliminary window-half split)",
					svc.EarlierExchanges, svc.LaterExchanges,
					100*float64(svc.LaterExchanges)/float64(svc.EarlierExchanges)),
			})
		}
	}

	// Trace-scope deviations (completed exchanges only).
	for _, tr := range traces {
		// Require at least three timestamped exchanges (two gaps) for the
		// median to be meaningful: with fewer gaps the max can never
		// meaningfully exceed the median.
		if tr.TimestampedRecords >= 3 && tr.MaxGapMs >= traceDelayFloorMs &&
			tr.MedianGapMs > 0 && tr.MaxGapMs >= 3*int64(tr.MedianGapMs) {
			deviations = append(deviations, Deviation{
				Kind:    DeviationTraceDelay,
				TraceID: tr.TraceID,
				Evidence: fmt.Sprintf(
					"max gap %dms across %d exchanges (median gap %.1fms)",
					tr.MaxGapMs, tr.Records, tr.MedianGapMs),
			})
		}
	}

	sort.Slice(deviations, func(i, j int) bool {
		if deviations[i].Kind != deviations[j].Kind {
			return deviations[i].Kind < deviations[j].Kind
		}
		if deviations[i].Source != deviations[j].Source {
			return deviations[i].Source < deviations[j].Source
		}
		if deviations[i].Destination != deviations[j].Destination {
			return deviations[i].Destination < deviations[j].Destination
		}
		if deviations[i].Service != deviations[j].Service {
			return deviations[i].Service < deviations[j].Service
		}
		return deviations[i].TraceID < deviations[j].TraceID
	})

	var meanDuration, medianDuration, minDuration, maxDuration float64
	if withDuration > 0 {
		meanDuration = float64(totalDurationMs) / float64(withDuration)
		medianDuration = medianFloat(durations)
		minDuration = float64(durations[0])
		maxDuration = float64(durations[0])
		for _, d := range durations {
			if float64(d) < minDuration {
				minDuration = float64(d)
			}
			if float64(d) > maxDuration {
				maxDuration = float64(d)
			}
		}
	}

	return BehaviorAnalysis{
		Window:                  window,
		Exchanges:               exchangeCount,
		WithDuration:            withDuration,
		TotalDurationMs:         totalDurationMs,
		MeanDurationMs:          meanDuration,
		MedianDurationMs:        medianDuration,
		MinDurationMs:           int64(minDuration),
		MaxDurationMs:           int64(maxDuration),
		ExchangeOldestTimestamp: exchangeOldest,
		ExchangeNewestTimestamp: exchangeNewest,
		ExchangeSpanMs:          exchangeNewest - exchangeOldest,
		ByDirection:             byDirection,
		Services:                services,
		Traces:                  traces,
		Exclusions:              exclusions,
		Deviations:              deviations,
	}
}
