package http

import (
	_ "embed"
	"net/http"
	"sort"
	"strconv"
	"strings"

	sj "github.com/GenshIv/silentjson/v2"
	"meshhub/internal/logging"
	"meshhub/internal/observability"
)

// Transport Activity view (Stage 9.7) — a read-only visualization surface over
// the observability processor's existing data. The endpoints expose exactly
// what internal/observability.Processor already computes (Behavior) or already
// retains (Events, ByTrace); they add no data source, no new identifiers, no
// new events, and no new analytics. The design this implements is
// docs/stage9-6-observability-visualization-design.md.
//
// Access model: the data endpoints carry record-level identifiers (service
// IDs, trace IDs, paths) and are therefore gated behind the admin secret,
// mirroring the existing authorization model for operational/admin data
// (same as /v1/auth/*). The UI page itself is a static shell with no data and
// is served without the secret; every data call from the page supplies
// X-Admin-Secret. The endpoints are registered only when a processor is wired
// (ServerConfig.Processor != nil) — with no processor there is no view.
//
// These handlers emit no log records: logging them as "http.request" would
// contaminate the analytical model (the view's own queries would appear as
// exchanges), and inventing a new event type is out of scope for this stage.
// The metrics middleware still observes the requests as RouteOther.

// observabilityUI is the self-contained Transport Activity page (no external
// assets, no frontend dependencies — plain HTML/CSS/JS served inline).
//
//go:embed observability_ui.html
var observabilityUI string

// Response DTOs for the Transport Activity endpoints. They mirror the
// observability result structures field-for-field with SilentJSON-supported
// types only (scalars, nested structs, struct slices). The one deliberate
// shape change: ServiceObservation.Counterparties is a map, which SilentJSON
// registries do not support; it is rendered as a deterministic sorted slice of
// {service, exchanges} pairs. No field is renamed, recomputed, or dropped —
// the view reports what Behavior() already computed.

// ObsWindowResponse mirrors observability.Window.
type ObsWindowResponse struct {
	OldestTimestamp int64 `json:"oldest_timestamp"`
	NewestTimestamp int64 `json:"newest_timestamp"`
	Retained        int   `json:"retained"`
	Dropped         int   `json:"dropped"`
}

// ObsDirectionResponse mirrors observability.ExchangeObservation (one From → To).
type ObsDirectionResponse struct {
	Source             string  `json:"source"`
	Destination        string  `json:"destination"`
	Total              int     `json:"total"`
	WithDuration       int     `json:"with_duration"`
	TimestampedRecords int     `json:"timestamped_records"`
	FirstObserved      int64   `json:"first_observed"`
	LastObserved       int64   `json:"last_observed"`
	SpanMs             int64   `json:"span_ms"`
	TotalDurationMs    int64   `json:"total_duration_ms"`
	MeanDurationMs     float64 `json:"mean_duration_ms"`
	MedianDurationMs   float64 `json:"median_duration_ms"`
	MinDurationMs      int64   `json:"min_duration_ms"`
	MaxDurationMs      int64   `json:"max_duration_ms"`
	LastDurationMs     int64   `json:"last_duration_ms"`
	Intervals          int     `json:"intervals"`
	MeanIntervalMs     float64 `json:"mean_interval_ms"`
	MedianIntervalMs   float64 `json:"median_interval_ms"`
	MinIntervalMs      int64   `json:"min_interval_ms"`
	MaxIntervalMs      int64   `json:"max_interval_ms"`
	LastIntervalMs     int64   `json:"last_interval_ms"`
	EnoughForBaseline  bool    `json:"enough_for_baseline"`
	EarlierExchanges   int     `json:"earlier_exchanges"`
	LaterExchanges     int     `json:"later_exchanges"`
}

// ObsCounterpartyResponse is one entry of a service's counterparty breakdown.
type ObsCounterpartyResponse struct {
	Service   string `json:"service"`
	Exchanges int    `json:"exchanges"`
}

// ObsServiceResponse mirrors observability.ServiceObservation — the overlay on
// exchange statistics, never a lifecycle state.
type ObsServiceResponse struct {
	Service                string                    `json:"service"`
	Exchanges              int                       `json:"exchanges"`
	AsSource               int                       `json:"as_source"`
	AsDestination          int                       `json:"as_destination"`
	Counterparties         []ObsCounterpartyResponse `json:"counterparties"`
	DistinctCounterparties int                       `json:"distinct_counterparties"`
	TimestampedRecords     int                       `json:"timestamped_records"`
	FirstObserved          int64                     `json:"first_observed"`
	LastObserved           int64                     `json:"last_observed"`
	SpanMs                 int64                     `json:"span_ms"`
	TotalDurationMs        int64                     `json:"total_duration_ms"`
	MeanDurationMs         float64                   `json:"mean_duration_ms"`
	Intervals              int                       `json:"intervals"`
	MeanIntervalMs         float64                   `json:"mean_interval_ms"`
	MedianIntervalMs       float64                   `json:"median_interval_ms"`
	MinIntervalMs          int64                     `json:"min_interval_ms"`
	MaxIntervalMs          int64                     `json:"max_interval_ms"`
	LastIntervalMs         int64                     `json:"last_interval_ms"`
	EnoughForBaseline      bool                      `json:"enough_for_baseline"`
	EarlierExchanges       int                       `json:"earlier_exchanges"`
	LaterExchanges         int                       `json:"later_exchanges"`
}

// ObsTracePairResponse mirrors observability.TracePair.
type ObsTracePairResponse struct {
	Source        string `json:"source"`
	Destination   string `json:"destination"`
	Records       int    `json:"records"`
	FirstObserved int64  `json:"first_observed"`
	LastObserved  int64  `json:"last_observed"`
}

// ObsTraceObservationResponse mirrors observability.TraceObservation.
type ObsTraceObservationResponse struct {
	TraceID            string                 `json:"trace_id"`
	Records            int                    `json:"records"`
	TimestampedRecords int                    `json:"timestamped_records"`
	FirstObserved      int64                  `json:"first_observed"`
	LastObserved       int64                  `json:"last_observed"`
	SpanMs             int64                  `json:"span_ms"`
	MaxGapMs           int64                  `json:"max_gap_ms"`
	MedianGapMs        float64                `json:"median_gap_ms"`
	TotalDurationMs    int64                  `json:"total_duration_ms"`
	MeanDurationMs     float64                `json:"mean_duration_ms"`
	MinDurationMs      int64                  `json:"min_duration_ms"`
	MaxDurationMs      int64                  `json:"max_duration_ms"`
	Pairs              []ObsTracePairResponse `json:"pairs"`
}

// ObsExclusionsResponse mirrors observability.ExchangeExclusions plus its Total()
// — the honest remainder: every retained record is an exchange or counted here.
type ObsExclusionsResponse struct {
	NonRequestEvents int `json:"non_request_events"`
	NoTraceID        int `json:"no_trace_id"`
	Total            int `json:"total"`
}

// ObsDeviationResponse mirrors observability.Deviation. Evidence is rendered
// verbatim: a statistical signal, never an established cause.
type ObsDeviationResponse struct {
	Kind        string `json:"kind"`
	Source      string `json:"source,omitempty"`
	Destination string `json:"destination,omitempty"`
	Service     string `json:"service,omitempty"`
	TraceID     string `json:"trace_id,omitempty"`
	Evidence    string `json:"evidence"`
}

// ObsBehaviorResponse mirrors observability.BehaviorAnalysis.
type ObsBehaviorResponse struct {
	Window                  ObsWindowResponse             `json:"window"`
	Exchanges               int                           `json:"exchanges"`
	WithDuration            int                           `json:"with_duration"`
	TotalDurationMs         int64                         `json:"total_duration_ms"`
	MeanDurationMs          float64                       `json:"mean_duration_ms"`
	MedianDurationMs        float64                       `json:"median_duration_ms"`
	MinDurationMs           int64                         `json:"min_duration_ms"`
	MaxDurationMs           int64                         `json:"max_duration_ms"`
	ExchangeOldestTimestamp int64                         `json:"exchange_oldest_timestamp"`
	ExchangeNewestTimestamp int64                         `json:"exchange_newest_timestamp"`
	ExchangeSpanMs          int64                         `json:"exchange_span_ms"`
	ByDirection             []ObsDirectionResponse        `json:"by_direction"`
	Services                []ObsServiceResponse          `json:"services"`
	Traces                  []ObsTraceObservationResponse `json:"traces"`
	Exclusions              ObsExclusionsResponse         `json:"exclusions"`
	Deviations              []ObsDeviationResponse        `json:"deviations"`
}

// ObsEventsResponse carries the retained records in observed order (fresh
// copy from the processor). Records are shown exactly as received.
type ObsEventsResponse struct {
	Records []logging.LogRecord `json:"records"`
}

// ObsTraceDetailResponse carries every retained record under one trace ID
// (ByTrace semantics: all record classes, observed order). The consumer
// filters to completed http.request exchanges for the chain view; the
// endpoint does not pre-filter, so no exchange is silently dropped.
type ObsTraceDetailResponse struct {
	TraceID string              `json:"trace_id"`
	Records []logging.LogRecord `json:"records"`
}

// Registries for the Transport Activity responses.
var (
	obsBehaviorRegistry = buildRegistry(ObsBehaviorResponse{})
	obsEventsRegistry   = buildRegistry(ObsEventsResponse{})
	obsTraceRegistry    = buildRegistry(ObsTraceDetailResponse{})
)

// registerObservabilityRoutes registers the read-only Transport Activity
// endpoints on the given mux. With no processor wired the view does not
// exist and nothing is registered (requests then 404 like any unknown path).
func (s *Server) registerObservabilityRoutes(mux *http.ServeMux) {
	if s.config.Processor == nil {
		return
	}
	mux.HandleFunc("/v1/observability/ui", s.handleObservabilityUI)
	mux.HandleFunc("/v1/observability/behavior", s.handleObservabilityBehavior)
	mux.HandleFunc("/v1/observability/events", s.handleObservabilityEvents)
	mux.HandleFunc("/v1/observability/trace/", s.handleObservabilityTrace)
	// Process reconstruction (Stage 9.10) — additive read-only surface over
	// the same processor: the overview and the per-process reconstruction.
	mux.HandleFunc("/v1/observability/processes", s.handleObservabilityProcesses)
	mux.HandleFunc("/v1/observability/process/", s.handleObservabilityProcess)
}

// handleObservabilityUI serves the self-contained Transport Activity page.
// The page is a static shell — it carries no data; every data call it makes
// requires the admin secret like the data endpoints below.
func (s *Server) handleObservabilityUI(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-HTTP-Status", strconv.Itoa(http.StatusOK))
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(observabilityUI))
}

// handleObservabilityBehavior serves the exchange-centric analysis of the
// retained window — the data behind panels A (activity overview), B
// (directions), the trace list of panel C, and panel D (deviations).
func (s *Server) handleObservabilityBehavior(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}
	if !s.verifyAdminSecret(r) {
		writeError(w, http.StatusUnauthorized, "unauthorized", "invalid or missing X-Admin-Secret header")
		return
	}
	behavior := s.config.Processor.Behavior()
	resp := toObsBehavior(behavior)
	buf := sj.Marshal(&resp, obsBehaviorRegistry, nil)
	writeObservabilityJSON(w, http.StatusOK, buf)
}

// handleObservabilityEvents serves the retained records in observed order —
// the raw material for the client-side time dynamics and duration histogram.
// The window is bounded, so the response is bounded with it.
func (s *Server) handleObservabilityEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}
	if !s.verifyAdminSecret(r) {
		writeError(w, http.StatusUnauthorized, "unauthorized", "invalid or missing X-Admin-Secret header")
		return
	}
	records := s.config.Processor.Events()
	if records == nil {
		records = []logging.LogRecord{}
	}
	buf := sj.Marshal(&ObsEventsResponse{Records: records}, obsEventsRegistry, nil)
	writeObservabilityJSON(w, http.StatusOK, buf)
}

// handleObservabilityTrace serves every retained record under one trace ID.
// An unknown ID yields an empty record list — absence of observations is
// reported as absence, never as an error and never as fabricated content.
func (s *Server) handleObservabilityTrace(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}
	if !s.verifyAdminSecret(r) {
		writeError(w, http.StatusUnauthorized, "unauthorized", "invalid or missing X-Admin-Secret header")
		return
	}
	traceID := strings.TrimPrefix(r.URL.Path, "/v1/observability/trace/")
	if traceID == "" || strings.Contains(traceID, "/") {
		writeError(w, http.StatusBadRequest, "invalid_path", "expected /v1/observability/trace/{trace_id}")
		return
	}
	records := s.config.Processor.ByTrace(traceID)
	if records == nil {
		records = []logging.LogRecord{}
	}
	buf := sj.Marshal(&ObsTraceDetailResponse{TraceID: traceID, Records: records}, obsTraceRegistry, nil)
	writeObservabilityJSON(w, http.StatusOK, buf)
}

// writeObservabilityJSON writes a pre-serialized SilentJSON buffer with the
// canonical response headers. It is separate from writeJSONResponse so the
// Transport Activity DTOs never touch the transport's exhaustive type switch.
func writeObservabilityJSON(w http.ResponseWriter, status int, buf []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-HTTP-Status", strconv.Itoa(status))
	w.WriteHeader(status)
	w.Write(buf)
}

// toObsBehavior maps a BehaviorAnalysis to its response DTO without changing
// any value: the mapping is a field-for-field copy, with the counterparties
// map rendered as a deterministic sorted slice. Empty slices stay empty (never
// nil), so the JSON always carries explicit arrays.
func toObsBehavior(b observability.BehaviorAnalysis) ObsBehaviorResponse {
	resp := ObsBehaviorResponse{
		Window: ObsWindowResponse{
			OldestTimestamp: b.Window.OldestTimestamp,
			NewestTimestamp: b.Window.NewestTimestamp,
			Retained:        b.Window.Retained,
			Dropped:         b.Window.Dropped,
		},
		Exchanges:               b.Exchanges,
		WithDuration:            b.WithDuration,
		TotalDurationMs:         b.TotalDurationMs,
		MeanDurationMs:          b.MeanDurationMs,
		MedianDurationMs:        b.MedianDurationMs,
		MinDurationMs:           b.MinDurationMs,
		MaxDurationMs:           b.MaxDurationMs,
		ExchangeOldestTimestamp: b.ExchangeOldestTimestamp,
		ExchangeNewestTimestamp: b.ExchangeNewestTimestamp,
		ExchangeSpanMs:          b.ExchangeSpanMs,
		ByDirection:             make([]ObsDirectionResponse, 0, len(b.ByDirection)),
		Services:                make([]ObsServiceResponse, 0, len(b.Services)),
		Traces:                  make([]ObsTraceObservationResponse, 0, len(b.Traces)),
		Exclusions: ObsExclusionsResponse{
			NonRequestEvents: b.Exclusions.NonRequestEvents,
			NoTraceID:        b.Exclusions.NoTraceID,
			Total:            b.Exclusions.Total(),
		},
		Deviations: make([]ObsDeviationResponse, 0, len(b.Deviations)),
	}
	for _, d := range b.ByDirection {
		resp.ByDirection = append(resp.ByDirection, ObsDirectionResponse{
			Source:             d.Source,
			Destination:        d.Destination,
			Total:              d.Total,
			WithDuration:       d.WithDuration,
			TimestampedRecords: d.TimestampedRecords,
			FirstObserved:      d.FirstObserved,
			LastObserved:       d.LastObserved,
			SpanMs:             d.SpanMs,
			TotalDurationMs:    d.TotalDurationMs,
			MeanDurationMs:     d.MeanDurationMs,
			MedianDurationMs:   d.MedianDurationMs,
			MinDurationMs:      d.MinDurationMs,
			MaxDurationMs:      d.MaxDurationMs,
			LastDurationMs:     d.LastDurationMs,
			Intervals:          d.Intervals,
			MeanIntervalMs:     d.MeanIntervalMs,
			MedianIntervalMs:   d.MedianIntervalMs,
			MinIntervalMs:      d.MinIntervalMs,
			MaxIntervalMs:      d.MaxIntervalMs,
			LastIntervalMs:     d.LastIntervalMs,
			EnoughForBaseline:  d.EnoughForBaseline,
			EarlierExchanges:   d.EarlierExchanges,
			LaterExchanges:     d.LaterExchanges,
		})
	}
	for _, svc := range b.Services {
		out := ObsServiceResponse{
			Service:                svc.Service,
			Exchanges:              svc.Exchanges,
			AsSource:               svc.AsSource,
			AsDestination:          svc.AsDestination,
			Counterparties:         make([]ObsCounterpartyResponse, 0, len(svc.Counterparties)),
			DistinctCounterparties: svc.DistinctCounterparties,
			TimestampedRecords:     svc.TimestampedRecords,
			FirstObserved:          svc.FirstObserved,
			LastObserved:           svc.LastObserved,
			SpanMs:                 svc.SpanMs,
			TotalDurationMs:        svc.TotalDurationMs,
			MeanDurationMs:         svc.MeanDurationMs,
			Intervals:              svc.Intervals,
			MeanIntervalMs:         svc.MeanIntervalMs,
			MedianIntervalMs:       svc.MedianIntervalMs,
			MinIntervalMs:          svc.MinIntervalMs,
			MaxIntervalMs:          svc.MaxIntervalMs,
			LastIntervalMs:         svc.LastIntervalMs,
			EnoughForBaseline:      svc.EnoughForBaseline,
			EarlierExchanges:       svc.EarlierExchanges,
			LaterExchanges:         svc.LaterExchanges,
		}
		names := make([]string, 0, len(svc.Counterparties))
		for name := range svc.Counterparties {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			out.Counterparties = append(out.Counterparties, ObsCounterpartyResponse{
				Service:   name,
				Exchanges: svc.Counterparties[name],
			})
		}
		resp.Services = append(resp.Services, out)
	}
	for _, tr := range b.Traces {
		out := ObsTraceObservationResponse{
			TraceID:            tr.TraceID,
			Records:            tr.Records,
			TimestampedRecords: tr.TimestampedRecords,
			FirstObserved:      tr.FirstObserved,
			LastObserved:       tr.LastObserved,
			SpanMs:             tr.SpanMs,
			MaxGapMs:           tr.MaxGapMs,
			MedianGapMs:        tr.MedianGapMs,
			TotalDurationMs:    tr.TotalDurationMs,
			MeanDurationMs:     tr.MeanDurationMs,
			MinDurationMs:      tr.MinDurationMs,
			MaxDurationMs:      tr.MaxDurationMs,
			Pairs:              make([]ObsTracePairResponse, 0, len(tr.Pairs)),
		}
		for _, p := range tr.Pairs {
			out.Pairs = append(out.Pairs, ObsTracePairResponse{
				Source:        p.Source,
				Destination:   p.Destination,
				Records:       p.Records,
				FirstObserved: p.FirstObserved,
				LastObserved:  p.LastObserved,
			})
		}
		resp.Traces = append(resp.Traces, out)
	}
	for _, dev := range b.Deviations {
		resp.Deviations = append(resp.Deviations, ObsDeviationResponse{
			Kind:        string(dev.Kind),
			Source:      dev.Source,
			Destination: dev.Destination,
			Service:     dev.Service,
			TraceID:     dev.TraceID,
			Evidence:    dev.Evidence,
		})
	}
	return resp
}

// --- Process reconstruction (Stage 9.10) ------------------------------------
//
// The reconstruction presents the observed inter-service processes over the
// existing data: one http.request record with a non-empty TraceID is one
// analytical exchange; its direction is From → To. The response is part of the
// request's exchange, and http.response / http.poll / http.publish records do
// not participate in the reconstruction — they never become process elements
// and are not counted or reported in any way.
//
// The reconstruction adds no data source, no new identifiers, no correlation
// mechanism, and no payload analysis: grouping is exact string equality on the
// TraceID the data already carries (a grouping key, never causality), ordering
// is the observed order (Timestamp, arrival sequence), and every gap is an
// observed interval — never a fabricated link. The design this implements is
// docs/stage9-10-lifecycle-reconstruction-design.md.

// ObsProcessExchangeResponse is one observed exchange in a reconstructed
// process: the From → To interaction with its raw record values. Timestamp 0
// means "no timestamp" (the record is unplaced on the time axis); Status 0
// means "no status recorded" (the clean request path); DurationMs 0 means none
// recorded. IntervalMsFromPrev is the observed interval to the previous
// timestamped exchange of the process — 0 for the first timestamped exchange
// and for unplaced neighbours (zero-value convention: 0 = no data).
type ObsProcessExchangeResponse struct {
	From               string `json:"from"`
	To                 string `json:"to"`
	Timestamp          int64  `json:"timestamp"`
	DurationMs         int64  `json:"duration_ms"`
	Status             int    `json:"status"`
	IntervalMsFromPrev int64  `json:"interval_ms_from_prev"`
}

// ObsProcessBranchResponse is one distinct interaction direction inside a
// process (a branch). Exchanges counts every exchange of that direction
// (including unplaced ones); the bounds are over its timestamped exchanges
// (0 when none) — the same conventions as observability.TracePair.
type ObsProcessBranchResponse struct {
	From            string `json:"from"`
	To              string `json:"to"`
	Exchanges       int    `json:"exchanges"`
	FirstObservedMs int64  `json:"first_observed_ms"`
	LastObservedMs  int64  `json:"last_observed_ms"`
}

// ObsProcessGapResponse is one observed gap between two consecutive
// timestamped exchanges of a process. It reports the observed interval only —
// never a claim that operations happened, were missed, or failed in between,
// and never a fabricated link. Unplaced (zero-timestamp) exchanges are skipped
// by the interval chain, exactly like the processor's trace-gap computation.
type ObsProcessGapResponse struct {
	BeforeFrom string `json:"before_from"`
	BeforeTo   string `json:"before_to"`
	AfterFrom  string `json:"after_from"`
	AfterTo    string `json:"after_to"`
	StartMs    int64  `json:"start_ms"`
	EndMs      int64  `json:"end_ms"`
	DurationMs int64  `json:"duration_ms"`
}

// ObsProcessResponse is the full reconstruction of one process (one TraceID
// group): the observed exchange sequence with intervals, the branches (distinct
// directions), and the observed gaps. Records under the ID that are not
// completed exchanges (responses, polls, publishes, other events) do not
// participate and are not reported at all.
type ObsProcessResponse struct {
	TraceID         string                       `json:"trace_id"`
	Exchanges       []ObsProcessExchangeResponse `json:"exchanges"`
	Branches        []ObsProcessBranchResponse   `json:"branches"`
	Gaps            []ObsProcessGapResponse      `json:"gaps"`
	FirstObservedMs int64                        `json:"first_observed_ms"`
	LastObservedMs  int64                        `json:"last_observed_ms"`
	SpanMs          int64                        `json:"span_ms"`
	MaxGapMs        int64                        `json:"max_gap_ms"`
}

// ObsProcessSummaryResponse is one process in the overview. It mirrors the
// corresponding observability.TraceObservation fields (the Processor's own
// aggregates — nothing is recomputed here).
type ObsProcessSummaryResponse struct {
	TraceID         string `json:"trace_id"`
	Exchanges       int    `json:"exchanges"`
	Directions      int    `json:"directions"`
	FirstObservedMs int64  `json:"first_observed_ms"`
	LastObservedMs  int64  `json:"last_observed_ms"`
	SpanMs          int64  `json:"span_ms"`
	MaxGapMs        int64  `json:"max_gap_ms"`
}

// ObsDirectionPairResponse is one observed interaction direction (From → To).
type ObsDirectionPairResponse struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// ObsProcessPatternResponse is a recurring process pattern: the set of
// directions observed together across processes. Two processes share a pattern
// iff they show the same direction set. No process identity is invented — the
// observed shape is the pattern.
type ObsProcessPatternResponse struct {
	Directions      []ObsDirectionPairResponse `json:"directions"`
	Processes       int                        `json:"processes"`
	Exchanges       int                        `json:"exchanges"`
	FirstObservedMs int64                      `json:"first_observed_ms"`
	LastObservedMs  int64                      `json:"last_observed_ms"`
}

// ObsProcessesResponse is the Process Overview: the window bounds (retention
// honesty — every view states them), the completed-exchange count, the process
// list, and the recurring patterns with their frequency. "Recurring" means
// observed repetition within the retained window; there are no learned
// baselines and no history beyond the window.
type ObsProcessesResponse struct {
	Window       ObsWindowResponse           `json:"window"`
	Exchanges    int                         `json:"exchanges"`
	ProcessCount int                         `json:"process_count"`
	Processes    []ObsProcessSummaryResponse `json:"processes"`
	Patterns     []ObsProcessPatternResponse `json:"patterns"`
}

// Registries for the process-reconstruction responses.
var (
	obsProcessesRegistry = buildRegistry(ObsProcessesResponse{})
	obsProcessRegistry   = buildRegistry(ObsProcessResponse{})
)

// obsIsReconstructedExchange applies the processor's admission rule exactly
// (Event == "http.request" && TraceID != "", processor.go:465–467). The rule
// is duplicated as a two-condition check because isCompletedExchange is
// unexported; it is not a new correlation mechanism, and Status is never
// consulted.
func obsIsReconstructedExchange(rec logging.LogRecord) bool {
	return rec.Event == "http.request" && rec.TraceID != ""
}

// buildObsProcess reconstructs one process (one TraceID group) from the
// records retained under that ID. records must already be in observed order —
// ByTrace provides the (Timestamp, arrival sequence) order. Intervals and gaps
// follow the processor's consecutive-timestamped-exchange rule: unplaced
// (zero-timestamp) exchanges stay in the sequence marked unplaced but do not
// break the interval chain.
func buildObsProcess(traceID string, records []logging.LogRecord) ObsProcessResponse {
	resp := ObsProcessResponse{
		TraceID:   traceID,
		Exchanges: make([]ObsProcessExchangeResponse, 0, len(records)),
		Branches:  []ObsProcessBranchResponse{},
		Gaps:      []ObsProcessGapResponse{},
	}
	type branchAgg struct {
		exchanges int
		first     int64
		last      int64
	}
	branches := map[ObsDirectionPairResponse]*branchAgg{}
	// The interval chain: the most recent timestamped exchange seen so far.
	var prevFrom, prevTo string
	var prevTs int64
	hasPrev := false

	for _, rec := range records {
		if !obsIsReconstructedExchange(rec) {
			continue // responses, polls, publishes, other events — never process elements
		}
		out := ObsProcessExchangeResponse{
			From:       rec.Source,
			To:         rec.Destination,
			Timestamp:  rec.Timestamp,
			DurationMs: rec.DurationMs,
			Status:     rec.Status,
		}
		if rec.Timestamp > 0 {
			if hasPrev {
				out.IntervalMsFromPrev = rec.Timestamp - prevTs
				resp.Gaps = append(resp.Gaps, ObsProcessGapResponse{
					BeforeFrom: prevFrom,
					BeforeTo:   prevTo,
					AfterFrom:  rec.Source,
					AfterTo:    rec.Destination,
					StartMs:    prevTs,
					EndMs:      rec.Timestamp,
					DurationMs: rec.Timestamp - prevTs,
				})
				if out.IntervalMsFromPrev > resp.MaxGapMs {
					resp.MaxGapMs = out.IntervalMsFromPrev
				}
			}
			if resp.FirstObservedMs == 0 || rec.Timestamp < resp.FirstObservedMs {
				resp.FirstObservedMs = rec.Timestamp
			}
			if rec.Timestamp > resp.LastObservedMs {
				resp.LastObservedMs = rec.Timestamp
			}
			prevFrom, prevTo, prevTs, hasPrev = rec.Source, rec.Destination, rec.Timestamp, true
		}
		// Branch aggregation: every exchange counts; bounds over timestamped ones.
		key := ObsDirectionPairResponse{From: rec.Source, To: rec.Destination}
		agg, ok := branches[key]
		if !ok {
			agg = &branchAgg{}
			branches[key] = agg
		}
		agg.exchanges++
		if rec.Timestamp > 0 {
			if agg.first == 0 || rec.Timestamp < agg.first {
				agg.first = rec.Timestamp
			}
			if rec.Timestamp > agg.last {
				agg.last = rec.Timestamp
			}
		}
		resp.Exchanges = append(resp.Exchanges, out)
	}

	for key, agg := range branches {
		resp.Branches = append(resp.Branches, ObsProcessBranchResponse{
			From:            key.From,
			To:              key.To,
			Exchanges:       agg.exchanges,
			FirstObservedMs: agg.first,
			LastObservedMs:  agg.last,
		})
	}
	sort.Slice(resp.Branches, func(i, j int) bool {
		if resp.Branches[i].From != resp.Branches[j].From {
			return resp.Branches[i].From < resp.Branches[j].From
		}
		return resp.Branches[i].To < resp.Branches[j].To
	})

	if resp.LastObservedMs > resp.FirstObservedMs {
		resp.SpanMs = resp.LastObservedMs - resp.FirstObservedMs
	}
	return resp
}

// toObsProcesses composes the Process Overview from the BehaviorAnalysis: the
// window bounds, the exchange count, and the per-process summaries reuse the
// Processor's own trace aggregates field-for-field. Patterns group the process
// summaries by their observed direction shape (the sorted (From, To) pair
// list); no process identity beyond that shape is invented.
func toObsProcesses(b observability.BehaviorAnalysis) ObsProcessesResponse {
	resp := ObsProcessesResponse{
		Window: ObsWindowResponse{
			OldestTimestamp: b.Window.OldestTimestamp,
			NewestTimestamp: b.Window.NewestTimestamp,
			Retained:        b.Window.Retained,
			Dropped:         b.Window.Dropped,
		},
		Exchanges:    b.Exchanges,
		ProcessCount: len(b.Traces),
		Processes:    make([]ObsProcessSummaryResponse, 0, len(b.Traces)),
		Patterns:     []ObsProcessPatternResponse{},
	}
	type patternAgg struct {
		dirs      []ObsDirectionPairResponse
		processes int
		exchanges int
		first     int64
		last      int64
	}
	patterns := map[string]*patternAgg{}
	for _, tr := range b.Traces {
		resp.Processes = append(resp.Processes, ObsProcessSummaryResponse{
			TraceID:         tr.TraceID,
			Exchanges:       tr.Records,
			Directions:      len(tr.Pairs),
			FirstObservedMs: tr.FirstObserved,
			LastObservedMs:  tr.LastObserved,
			SpanMs:          tr.SpanMs,
			MaxGapMs:        tr.MaxGapMs,
		})
		// TraceObservation.Pairs is ordered by (Source, Destination), so the
		// shape key built from it is deterministic.
		dirs := make([]ObsDirectionPairResponse, 0, len(tr.Pairs))
		keyParts := make([]string, 0, len(tr.Pairs))
		for _, p := range tr.Pairs {
			dirs = append(dirs, ObsDirectionPairResponse{From: p.Source, To: p.Destination})
			keyParts = append(keyParts, p.Source+"\x00"+p.Destination)
		}
		key := strings.Join(keyParts, "\x01")
		agg, ok := patterns[key]
		if !ok {
			agg = &patternAgg{dirs: dirs}
			patterns[key] = agg
		}
		agg.processes++
		agg.exchanges += tr.Records
		if tr.FirstObserved > 0 && (agg.first == 0 || tr.FirstObserved < agg.first) {
			agg.first = tr.FirstObserved
		}
		if tr.LastObserved > agg.last {
			agg.last = tr.LastObserved
		}
	}
	type namedPattern struct {
		key string
		agg *patternAgg
	}
	named := make([]namedPattern, 0, len(patterns))
	for k, agg := range patterns {
		named = append(named, namedPattern{k, agg})
	}
	sort.Slice(named, func(i, j int) bool {
		if named[i].agg.processes != named[j].agg.processes {
			return named[i].agg.processes > named[j].agg.processes
		}
		if named[i].agg.exchanges != named[j].agg.exchanges {
			return named[i].agg.exchanges > named[j].agg.exchanges
		}
		return named[i].key < named[j].key
	})
	for _, np := range named {
		resp.Patterns = append(resp.Patterns, ObsProcessPatternResponse{
			Directions:      np.agg.dirs,
			Processes:       np.agg.processes,
			Exchanges:       np.agg.exchanges,
			FirstObservedMs: np.agg.first,
			LastObservedMs:  np.agg.last,
		})
	}
	return resp
}

// handleObservabilityProcesses serves the Process Overview (Stage 9.10): the
// window bounds, the process list, and the recurring direction patterns.
// It emits no log records, like every other view endpoint.
func (s *Server) handleObservabilityProcesses(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}
	if !s.verifyAdminSecret(r) {
		writeError(w, http.StatusUnauthorized, "unauthorized", "invalid or missing X-Admin-Secret header")
		return
	}
	resp := toObsProcesses(s.config.Processor.Behavior())
	buf := sj.Marshal(&resp, obsProcessesRegistry, nil)
	writeObservabilityJSON(w, http.StatusOK, buf)
}

// handleObservabilityProcess serves the full reconstruction of one process
// (one TraceID group): the observed exchange sequence with intervals, the
// branches, and the observed gaps. An unknown ID — or an ID whose retained
// records contain no completed exchange — yields an explicit empty sequence:
// absence of observations is reported as absence, never as an error and never
// as fabricated content.
func (s *Server) handleObservabilityProcess(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}
	if !s.verifyAdminSecret(r) {
		writeError(w, http.StatusUnauthorized, "unauthorized", "invalid or missing X-Admin-Secret header")
		return
	}
	traceID := strings.TrimPrefix(r.URL.Path, "/v1/observability/process/")
	if traceID == "" || strings.Contains(traceID, "/") {
		writeError(w, http.StatusBadRequest, "invalid_path", "expected /v1/observability/process/{trace_id}")
		return
	}
	resp := buildObsProcess(traceID, s.config.Processor.ByTrace(traceID))
	buf := sj.Marshal(&resp, obsProcessRegistry, nil)
	writeObservabilityJSON(w, http.StatusOK, buf)
}
