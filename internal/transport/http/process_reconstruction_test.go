package http

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	sj "github.com/GenshIv/silentjson/v2"

	"meshhub/internal/core"
	"meshhub/internal/logging"
	"meshhub/internal/observability"
)

// Stage 9.10 — Lifecycle reconstruction: the additive read-only surface over
// the same processor. Tests cover the reconstructed process flow (the observed
// exchange sequence), the timeline (intervals and durations), branches
// (multiple directions inside one process), recurring patterns, and visibility
// gaps — plus the shared view rules: admin gating, method restriction, window
// honesty, and no log records emitted by serving the view.

const procTestBase = int64(1700000000000)

// procFixtureProcessor builds a window with distinct reconstructed processes:
//   - chain-1: a 2-hop chain — svc-a→svc-b (t+100), svc-b→svc-c (t+250) — plus
//     two context records under the same ID (http.response, http.poll) that do
//     not participate in the reconstruction.
//   - loop-1: 3 exchanges over 2 directions (a→b, b→a, a→b) — branches and a
//     repeated direction inside one process; the third hop carries status 500
//     (status never gates participation).
//   - solo-1, solo-2: two single-exchange processes sharing the same direction
//     shape {svc-x→svc-y} — a recurring pattern.
//   - unplaced-1: one exchange without a timestamp — unplaced on the time axis.
//   - mix-1: svc-m→svc-n (t+1000), an UNPLACED svc-n→svc-o, svc-o→svc-p
//     (t+3000) — the interval chain must skip the unplaced neighbour.
//
// Composition: 11 completed exchanges over 6 trace IDs, 13 retained records.
func procFixtureProcessor() *observability.Processor {
	p := observability.NewProcessor(0)
	// chain-1: the 2-hop chain and its context records.
	p.Add(obsExchangeRecord(procTestBase+100, "chain-1", "svc-a", "svc-b", 10, 200))
	p.Add(obsExchangeRecord(procTestBase+250, "chain-1", "svc-b", "svc-c", 15, 200))
	p.Add(logging.LogRecord{Timestamp: procTestBase + 260, Level: "info", Event: "http.response", TraceID: "chain-1", Source: "svc-c", Destination: "svc-b", DurationMs: 3})
	p.Add(logging.LogRecord{Timestamp: procTestBase + 270, Level: "info", Event: "http.poll", TraceID: "chain-1", ServiceID: "svc-b", InstanceID: "inst-b"})
	// loop-1: branches inside one process.
	p.Add(obsExchangeRecord(procTestBase+400, "loop-1", "svc-a", "svc-b", 5, 200))
	p.Add(obsExchangeRecord(procTestBase+600, "loop-1", "svc-b", "svc-a", 6, 200))
	p.Add(obsExchangeRecord(procTestBase+900, "loop-1", "svc-a", "svc-b", 7, 500))
	// solo-1, solo-2: the same direction shape — a recurring pattern.
	p.Add(obsExchangeRecord(procTestBase+1200, "solo-1", "svc-x", "svc-y", 8, 200))
	p.Add(obsExchangeRecord(procTestBase+1500, "solo-2", "svc-x", "svc-y", 9, 200))
	// unplaced-1: an exchange with no timestamp.
	p.Add(obsExchangeRecord(0, "unplaced-1", "svc-p", "svc-q", 0, 200))
	// mix-1: an unplaced exchange between two timestamped ones.
	p.Add(obsExchangeRecord(procTestBase+1000, "mix-1", "svc-m", "svc-n", 11, 200))
	p.Add(obsExchangeRecord(0, "mix-1", "svc-n", "svc-o", 0, 200))
	p.Add(obsExchangeRecord(procTestBase+3000, "mix-1", "svc-o", "svc-p", 12, 200))
	return p
}

// procDetailRegistry / procOverviewRegistry parse the reconstruction responses
// in tests (SilentJSON only — encoding/json is forbidden in every .go file).
var (
	procDetailRegistry   = buildRegistry(ObsProcessResponse{})
	procOverviewRegistry = buildRegistry(ObsProcessesResponse{})
)

func fetchObsProcess(t *testing.T, srv *httptest.Server, traceID string) ObsProcessResponse {
	t.Helper()
	resp := obsGetWithSecret(t, srv.URL+"/v1/observability/process/"+traceID, obsTestAdminSecret)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/observability/process/%s got %d, want 200", traceID, resp.StatusCode)
	}
	var out ObsProcessResponse
	if err := sj.ParseObject([]byte(readAll(t, resp)), procDetailRegistry, reqPtr(&out)); err != nil {
		t.Fatalf("parsing process detail failed: %v", err)
	}
	return out
}

func fetchObsProcesses(t *testing.T, srv *httptest.Server) ObsProcessesResponse {
	t.Helper()
	resp := obsGetWithSecret(t, srv.URL+"/v1/observability/processes", obsTestAdminSecret)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/observability/processes got %d, want 200", resp.StatusCode)
	}
	var out ObsProcessesResponse
	if err := sj.ParseObject([]byte(readAll(t, resp)), procOverviewRegistry, reqPtr(&out)); err != nil {
		t.Fatalf("parsing processes overview failed: %v", err)
	}
	return out
}

func obsPostWithSecret(t *testing.T, url, secret string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(""))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("X-Admin-Secret", secret)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s failed: %v", url, err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

// TestProcessesOverview_Contract checks the Process Overview: the window
// bounds, the exchange and process counts, the per-process summaries (mirror
// of the processor's own trace aggregates, ordered by first observation), and
// the recurring direction patterns with their frequency and deterministic
// ordering.
func TestProcessesOverview_Contract(t *testing.T) {
	srv, _ := newObsEndpointServer(t, procFixtureProcessor())
	defer srv.Close()

	ov := fetchObsProcesses(t, srv)
	if ov.Window.Retained != 13 || ov.Window.Dropped != 0 {
		t.Errorf("window = retained %d dropped %d, want 13/0", ov.Window.Retained, ov.Window.Dropped)
	}
	if ov.Exchanges != 11 {
		t.Errorf("exchanges = %d, want 11", ov.Exchanges)
	}
	if ov.ProcessCount != 6 || len(ov.Processes) != 6 {
		t.Fatalf("process_count = %d (len %d), want 6", ov.ProcessCount, len(ov.Processes))
	}
	// Process order: (FirstObserved, TraceID) — unplaced-1 has no timestamps
	// (FirstObserved 0) and sorts first.
	first := ov.Processes[0]
	if first.TraceID != "unplaced-1" || first.FirstObservedMs != 0 || first.LastObservedMs != 0 || first.SpanMs != 0 || first.MaxGapMs != 0 {
		t.Errorf("processes[0] = %+v, want unplaced-1 with all-zero time bounds", first)
	}
	if first.Exchanges != 1 || first.Directions != 1 {
		t.Errorf("processes[0] counts = %d/%d, want 1/1", first.Exchanges, first.Directions)
	}
	// chain-1: the 2-hop summary mirrors the processor aggregates.
	chain := ov.Processes[1]
	if chain.TraceID != "chain-1" || chain.Exchanges != 2 || chain.Directions != 2 {
		t.Fatalf("processes[1] = %+v, want chain-1 with 2 exchanges / 2 directions", chain)
	}
	if chain.FirstObservedMs != procTestBase+100 || chain.LastObservedMs != procTestBase+250 ||
		chain.SpanMs != 150 || chain.MaxGapMs != 150 {
		t.Errorf("chain-1 bounds = %+v, want 100..250 span 150 max gap 150", chain)
	}
	// Patterns: 5 distinct direction shapes; {svc-x→svc-y} recurs across the
	// two solo processes and sorts first (most processes).
	if len(ov.Patterns) != 5 {
		t.Fatalf("patterns = %d, want 5: %+v", len(ov.Patterns), ov.Patterns)
	}
	p0 := ov.Patterns[0]
	if p0.Processes != 2 || p0.Exchanges != 2 {
		t.Errorf("patterns[0] = %+v, want the recurring {svc-x→svc-y} shape (2 processes, 2 exchanges)", p0)
	}
	if len(p0.Directions) != 1 || p0.Directions[0].From != "svc-x" || p0.Directions[0].To != "svc-y" {
		t.Errorf("patterns[0].directions = %+v, want [{svc-x svc-y}]", p0.Directions)
	}
	if p0.FirstObservedMs != procTestBase+1200 || p0.LastObservedMs != procTestBase+1500 {
		t.Errorf("patterns[0] bounds = %d..%d, want %d..%d", p0.FirstObservedMs, p0.LastObservedMs, procTestBase+1200, procTestBase+1500)
	}
	// Deterministic order for equal counts: loop-1's shape (key "svc-a...")
	// before mix-1's (key "svc-m..."); then chain-1 (2 exchanges), then
	// unplaced-1 (1 exchange).
	if len(ov.Patterns[1].Directions) != 2 ||
		ov.Patterns[1].Directions[0].From != "svc-a" || ov.Patterns[1].Directions[0].To != "svc-b" ||
		ov.Patterns[1].Directions[1].From != "svc-b" || ov.Patterns[1].Directions[1].To != "svc-a" {
		t.Errorf("patterns[1] = %+v, want the loop-1 shape {a→b, b→a}", ov.Patterns[1])
	}
	if ov.Patterns[1].Processes != 1 || ov.Patterns[1].Exchanges != 3 {
		t.Errorf("patterns[1] counts = %d/%d, want 1/3", ov.Patterns[1].Processes, ov.Patterns[1].Exchanges)
	}
	if len(ov.Patterns[2].Directions) != 3 || ov.Patterns[2].Directions[0].From != "svc-m" || ov.Patterns[2].Directions[2].To != "svc-p" {
		t.Errorf("patterns[2] = %+v, want the mix-1 shape {m→n, n→o, o→p}", ov.Patterns[2])
	}
	if ov.Patterns[3].Processes != 1 || ov.Patterns[3].Exchanges != 2 || len(ov.Patterns[3].Directions) != 2 {
		t.Errorf("patterns[3] = %+v, want the chain-1 shape (1 process, 2 exchanges, 2 directions)", ov.Patterns[3])
	}
	if ov.Patterns[4].Processes != 1 || ov.Patterns[4].Exchanges != 1 || len(ov.Patterns[4].Directions) != 1 {
		t.Errorf("patterns[4] = %+v, want the unplaced-1 shape (1 process, 1 exchange)", ov.Patterns[4])
	}
}

// TestProcessDetail_FlowSequence checks the reconstructed process flow: the
// observed exchange sequence inside one TraceID, in observed order, carrying
// the raw record values; responses and polls under the same ID do not
// participate and are not reported at all.
func TestProcessDetail_FlowSequence(t *testing.T) {
	srv, _ := newObsEndpointServer(t, procFixtureProcessor())
	defer srv.Close()

	det := fetchObsProcess(t, srv, "chain-1")
	if det.TraceID != "chain-1" {
		t.Fatalf("trace_id = %q, want chain-1", det.TraceID)
	}
	if len(det.Exchanges) != 2 {
		t.Fatalf("exchanges = %d, want 2: %+v", len(det.Exchanges), det.Exchanges)
	}
	e0 := det.Exchanges[0]
	if e0.From != "svc-a" || e0.To != "svc-b" || e0.Timestamp != procTestBase+100 || e0.DurationMs != 10 || e0.Status != 200 || e0.IntervalMsFromPrev != 0 {
		t.Errorf("exchange[0] = %+v, want a→b @100 dur 10 status 200 interval 0", e0)
	}
	e1 := det.Exchanges[1]
	if e1.From != "svc-b" || e1.To != "svc-c" || e1.Timestamp != procTestBase+250 || e1.DurationMs != 15 || e1.Status != 200 || e1.IntervalMsFromPrev != 150 {
		t.Errorf("exchange[1] = %+v, want b→c @250 dur 15 status 200 interval 150", e1)
	}
	if det.FirstObservedMs != procTestBase+100 || det.LastObservedMs != procTestBase+250 || det.SpanMs != 150 || det.MaxGapMs != 150 {
		t.Errorf("bounds = %d..%d span %d max gap %d, want 100..250 span 150 max gap 150",
			det.FirstObservedMs, det.LastObservedMs, det.SpanMs, det.MaxGapMs)
	}
}

// TestProcessDetail_Branches checks branch mapping: several interaction
// directions inside one process, sorted by direction, counting every exchange
// of the direction (status never gates participation) with bounds over its
// timestamped exchanges; an unplaced exchange counts but has zero bounds.
func TestProcessDetail_Branches(t *testing.T) {
	srv, _ := newObsEndpointServer(t, procFixtureProcessor())
	defer srv.Close()

	loop := fetchObsProcess(t, srv, "loop-1")
	if len(loop.Branches) != 2 {
		t.Fatalf("branches = %d, want 2: %+v", len(loop.Branches), loop.Branches)
	}
	b0 := loop.Branches[0]
	if b0.From != "svc-a" || b0.To != "svc-b" || b0.Exchanges != 2 || b0.FirstObservedMs != procTestBase+400 || b0.LastObservedMs != procTestBase+900 {
		t.Errorf("branches[0] = %+v, want a→b ×2 (the status-500 hop counts) bounded 400..900", b0)
	}
	b1 := loop.Branches[1]
	if b1.From != "svc-b" || b1.To != "svc-a" || b1.Exchanges != 1 || b1.FirstObservedMs != procTestBase+600 || b1.LastObservedMs != procTestBase+600 {
		t.Errorf("branches[1] = %+v, want b→a ×1 bounded 600..600", b1)
	}

	mix := fetchObsProcess(t, srv, "mix-1")
	if len(mix.Branches) != 3 {
		t.Fatalf("mix-1 branches = %d, want 3: %+v", len(mix.Branches), mix.Branches)
	}
	// Sorted by (From, To): m→n, n→o, o→p. The unplaced n→o counts as an
	// exchange but carries zero bounds (no timestamp — honest zeros).
	if mix.Branches[0].From != "svc-m" || mix.Branches[0].To != "svc-n" || mix.Branches[0].Exchanges != 1 {
		t.Errorf("mix-1 branches[0] = %+v, want m→n ×1", mix.Branches[0])
	}
	if mix.Branches[1].From != "svc-n" || mix.Branches[1].To != "svc-o" || mix.Branches[1].Exchanges != 1 ||
		mix.Branches[1].FirstObservedMs != 0 || mix.Branches[1].LastObservedMs != 0 {
		t.Errorf("mix-1 branches[1] = %+v, want the unplaced n→o ×1 with zero bounds", mix.Branches[1])
	}
	if mix.Branches[2].From != "svc-o" || mix.Branches[2].To != "svc-p" || mix.Branches[2].Exchanges != 1 ||
		mix.Branches[2].FirstObservedMs != procTestBase+3000 || mix.Branches[2].LastObservedMs != procTestBase+3000 {
		t.Errorf("mix-1 branches[2] = %+v, want o→p ×1 bounded 3000..3000", mix.Branches[2])
	}
}

// TestProcessDetail_TimelineIntervals checks the timeline: intervals between
// consecutive timestamped exchanges, honest zeros for the first exchange and
// for unplaced neighbours, and the interval chain skipping unplaced records
// (the same rule as the processor's trace-gap computation).
func TestProcessDetail_TimelineIntervals(t *testing.T) {
	srv, _ := newObsEndpointServer(t, procFixtureProcessor())
	defer srv.Close()

	loop := fetchObsProcess(t, srv, "loop-1")
	if len(loop.Exchanges) != 3 {
		t.Fatalf("loop-1 exchanges = %d, want 3", len(loop.Exchanges))
	}
	wantIntervals := []int64{0, 200, 300}
	for i, want := range wantIntervals {
		if loop.Exchanges[i].IntervalMsFromPrev != want {
			t.Errorf("loop-1 interval[%d] = %d, want %d", i, loop.Exchanges[i].IntervalMsFromPrev, want)
		}
	}
	if loop.FirstObservedMs != procTestBase+400 || loop.LastObservedMs != procTestBase+900 || loop.SpanMs != 500 || loop.MaxGapMs != 300 {
		t.Errorf("loop-1 bounds = %d..%d span %d max gap %d, want 400..900 span 500 max gap 300",
			loop.FirstObservedMs, loop.LastObservedMs, loop.SpanMs, loop.MaxGapMs)
	}

	// mix-1: observed order places the unplaced exchange (ts 0) first; it
	// keeps interval 0 and does not break the chain — o→p measures its
	// interval from the last timestamped exchange (m→n @1000).
	mix := fetchObsProcess(t, srv, "mix-1")
	if len(mix.Exchanges) != 3 {
		t.Fatalf("mix-1 exchanges = %d, want 3", len(mix.Exchanges))
	}
	if mix.Exchanges[0].From != "svc-n" || mix.Exchanges[0].Timestamp != 0 || mix.Exchanges[0].IntervalMsFromPrev != 0 {
		t.Errorf("mix-1 exchange[0] = %+v, want the unplaced n→o first with interval 0", mix.Exchanges[0])
	}
	if mix.Exchanges[1].From != "svc-m" || mix.Exchanges[1].Timestamp != procTestBase+1000 || mix.Exchanges[1].IntervalMsFromPrev != 0 {
		t.Errorf("mix-1 exchange[1] = %+v, want m→n @1000 with interval 0 (first timestamped)", mix.Exchanges[1])
	}
	if mix.Exchanges[2].From != "svc-o" || mix.Exchanges[2].To != "svc-p" || mix.Exchanges[2].IntervalMsFromPrev != 2000 {
		t.Errorf("mix-1 exchange[2] = %+v, want o→p with interval 2000 (chain skips the unplaced neighbour)", mix.Exchanges[2])
	}
	if mix.FirstObservedMs != procTestBase+1000 || mix.LastObservedMs != procTestBase+3000 || mix.SpanMs != 2000 || mix.MaxGapMs != 2000 {
		t.Errorf("mix-1 bounds = %d..%d span %d max gap %d, want 1000..3000 span 2000 max gap 2000",
			mix.FirstObservedMs, mix.LastObservedMs, mix.SpanMs, mix.MaxGapMs)
	}
}

// TestProcessDetail_VisibilityGaps checks gap reporting: an observed gap is
// reported between two consecutive timestamped exchanges with both directions
// and its interval — never a fabricated link; a process without observed
// intervals reports none, and an unplaced-only process reports honest zeros.
func TestProcessDetail_VisibilityGaps(t *testing.T) {
	srv, _ := newObsEndpointServer(t, procFixtureProcessor())
	defer srv.Close()

	chain := fetchObsProcess(t, srv, "chain-1")
	if len(chain.Gaps) != 1 {
		t.Fatalf("chain-1 gaps = %d, want 1: %+v", len(chain.Gaps), chain.Gaps)
	}
	g := chain.Gaps[0]
	if g.BeforeFrom != "svc-a" || g.BeforeTo != "svc-b" || g.AfterFrom != "svc-b" || g.AfterTo != "svc-c" ||
		g.StartMs != procTestBase+100 || g.EndMs != procTestBase+250 || g.DurationMs != 150 {
		t.Errorf("chain-1 gap = %+v, want a→b ⇢ b→c over 100..250 (150 ms)", g)
	}

	// mix-1: exactly one gap — between the two timestamped exchanges. The
	// unplaced neighbour produces no gap and no fabricated link to it.
	mix := fetchObsProcess(t, srv, "mix-1")
	if len(mix.Gaps) != 1 {
		t.Fatalf("mix-1 gaps = %d, want 1: %+v", len(mix.Gaps), mix.Gaps)
	}
	g = mix.Gaps[0]
	if g.BeforeFrom != "svc-m" || g.BeforeTo != "svc-n" || g.AfterFrom != "svc-o" || g.AfterTo != "svc-p" ||
		g.StartMs != procTestBase+1000 || g.EndMs != procTestBase+3000 || g.DurationMs != 2000 {
		t.Errorf("mix-1 gap = %+v, want m→n ⇢ o→p over 1000..3000 (2000 ms), skipping the unplaced record", g)
	}

	// unplaced-1: no timestamps at all — no gaps, all time bounds zero.
	unplaced := fetchObsProcess(t, srv, "unplaced-1")
	if len(unplaced.Gaps) != 0 {
		t.Errorf("unplaced-1 gaps = %+v, want none", unplaced.Gaps)
	}
	if unplaced.FirstObservedMs != 0 || unplaced.LastObservedMs != 0 || unplaced.SpanMs != 0 || unplaced.MaxGapMs != 0 {
		t.Errorf("unplaced-1 bounds = %+v, want all zeros", unplaced)
	}
	if len(unplaced.Exchanges) != 1 || unplaced.Exchanges[0].IntervalMsFromPrev != 0 {
		t.Errorf("unplaced-1 sequence = %+v, want one exchange with interval 0", unplaced.Exchanges)
	}

	// solo-1: a single exchange — no observed intervals, nothing to report.
	solo := fetchObsProcess(t, srv, "solo-1")
	if len(solo.Gaps) != 0 || solo.MaxGapMs != 0 || solo.SpanMs != 0 {
		t.Errorf("solo-1 = gaps %+v max gap %d span %d, want none/0/0", solo.Gaps, solo.MaxGapMs, solo.SpanMs)
	}
}

// TestProcessDetail_RecurringPatterns checks pattern grouping: processes that
// show the same direction set share one pattern (frequency counted); processes
// sharing a single direction but with different shapes stay separate.
func TestProcessDetail_RecurringPatterns(t *testing.T) {
	srv, _ := newObsEndpointServer(t, procFixtureProcessor())
	defer srv.Close()

	ov := fetchObsProcesses(t, srv)
	// Exactly one recurring pattern (the two solo processes); every other
	// shape is seen once.
	recurring := 0
	for _, pat := range ov.Patterns {
		if pat.Processes != 2 {
			continue
		}
		recurring++
		if len(pat.Directions) != 1 || pat.Directions[0].From != "svc-x" || pat.Directions[0].To != "svc-y" || pat.Exchanges != 2 {
			t.Errorf("recurring pattern = %+v, want {svc-x→svc-y} ×2 processes / 2 exchanges", pat)
		}
	}
	if recurring != 1 {
		t.Errorf("patterns with 2 processes = %d, want exactly 1", recurring)
	}
	// chain-1 and loop-1 both contain a→b but with different direction sets —
	// they must stay separate patterns, never merged on a shared direction.
	merged := 0
	for _, pat := range ov.Patterns {
		hasAB := false
		for _, d := range pat.Directions {
			if d.From == "svc-a" && d.To == "svc-b" {
				hasAB = true
			}
		}
		if hasAB {
			merged++
		}
	}
	if merged != 2 {
		t.Errorf("patterns containing a→b = %d, want 2 (chain-1 and loop-1 shapes stay separate)", merged)
	}
}

// TestProcessDetail_UnknownAndMalformedIDs checks the honest-empty contract:
// an unknown ID (or one with no completed exchange) yields an explicit empty
// sequence — never an error, never fabricated content. A missing or nested ID
// segment is a path error.
func TestProcessDetail_UnknownAndMalformedIDs(t *testing.T) {
	srv, _ := newObsEndpointServer(t, procFixtureProcessor())
	defer srv.Close()

	det := fetchObsProcess(t, srv, "no-such-id")
	if det.TraceID != "no-such-id" {
		t.Errorf("trace_id = %q, want the requested ID echoed", det.TraceID)
	}
	if len(det.Exchanges) != 0 || len(det.Branches) != 0 || len(det.Gaps) != 0 {
		t.Errorf("unknown ID = %+v, want an explicit empty reconstruction", det)
	}

	resp := obsGetWithSecret(t, srv.URL+"/v1/observability/process/", obsTestAdminSecret)
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("empty ID got %d, want 400", resp.StatusCode)
	}
	if body := readAll(t, resp); !strings.Contains(body, "invalid_path") {
		t.Errorf("empty ID body = %s, want invalid_path", body)
	}

	resp = obsGetWithSecret(t, srv.URL+"/v1/observability/process/a/b", obsTestAdminSecret)
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("nested ID got %d, want 400", resp.StatusCode)
	}
	if body := readAll(t, resp); !strings.Contains(body, "invalid_path") {
		t.Errorf("nested ID body = %s, want invalid_path", body)
	}
}

// TestProcessDetail_WindowTruncation checks visibility honesty under window
// loss: when the window evicts part of a process, the reconstruction shows the
// retained remainder only (no fabricated preceding exchanges), and the
// overview states the dropped count.
func TestProcessDetail_WindowTruncation(t *testing.T) {
	p := observability.NewProcessor(4)
	p.Add(obsExchangeRecord(procTestBase+100, "trunc-1", "svc-a", "svc-b", 10, 200)) // evicted first
	p.Add(obsExchangeRecord(procTestBase+250, "trunc-1", "svc-b", "svc-c", 15, 200))
	p.Add(logging.LogRecord{Timestamp: procTestBase + 260, Level: "info", Event: "http.poll", ServiceID: "svc-b", InstanceID: "inst-b"})
	p.Add(logging.LogRecord{Timestamp: procTestBase + 270, Level: "info", Event: "http.poll", ServiceID: "svc-c", InstanceID: "inst-c"})
	p.Add(logging.LogRecord{Timestamp: procTestBase + 280, Level: "info", Event: "http.poll", ServiceID: "svc-d", InstanceID: "inst-d"}) // evicts the first hop
	srv, _ := newObsEndpointServer(t, p)
	defer srv.Close()

	det := fetchObsProcess(t, srv, "trunc-1")
	if len(det.Exchanges) != 1 {
		t.Fatalf("trunc-1 exchanges = %d, want 1 (the evicted hop is gone): %+v", len(det.Exchanges), det.Exchanges)
	}
	if det.Exchanges[0].From != "svc-b" || det.Exchanges[0].To != "svc-c" || det.Exchanges[0].Timestamp != procTestBase+250 {
		t.Errorf("trunc-1 exchange[0] = %+v, want the retained b→c hop only", det.Exchanges[0])
	}
	if det.FirstObservedMs != procTestBase+250 || det.LastObservedMs != procTestBase+250 || det.SpanMs != 0 || len(det.Gaps) != 0 {
		t.Errorf("trunc-1 bounds = %d..%d span %d gaps %+v, want the retained remainder only", det.FirstObservedMs, det.LastObservedMs, det.SpanMs, det.Gaps)
	}
	// The overview states the truncation: one dropped record.
	ov := fetchObsProcesses(t, srv)
	if ov.Window.Dropped != 1 {
		t.Errorf("window dropped = %d, want 1", ov.Window.Dropped)
	}
	if ov.ProcessCount != 1 || ov.Exchanges != 1 {
		t.Errorf("overview = %d processes / %d exchanges, want 1/1", ov.ProcessCount, ov.Exchanges)
	}
}

// TestProcessDetail_OnlyContextRecords checks an ID whose retained records
// contain no completed exchange: responses/polls/publishes under the ID do
// not participate and are not reported at all — the sequence is explicitly
// empty and the raw response carries no context counter.
func TestProcessDetail_OnlyContextRecords(t *testing.T) {
	p := observability.NewProcessor(0)
	p.Add(logging.LogRecord{Timestamp: procTestBase + 100, Level: "info", Event: "http.poll", TraceID: "ctx-only", ServiceID: "svc-b", InstanceID: "inst-b"})
	p.Add(logging.LogRecord{Timestamp: procTestBase + 110, Level: "info", Event: "http.publish", TraceID: "ctx-only", Source: "svc-a", Destination: "topic-x", DurationMs: 4})
	p.Add(logging.LogRecord{Timestamp: procTestBase + 120, Level: "info", Event: "http.response", TraceID: "ctx-only", Source: "svc-b", Destination: "svc-a", DurationMs: 2})
	srv, _ := newObsEndpointServer(t, p)
	defer srv.Close()

	det := fetchObsProcess(t, srv, "ctx-only")
	if len(det.Exchanges) != 0 {
		t.Errorf("ctx-only exchanges = %+v, want none (poll/publish/response do not participate)", det.Exchanges)
	}
	if len(det.Branches) != 0 || len(det.Gaps) != 0 || det.FirstObservedMs != 0 || det.LastObservedMs != 0 {
		t.Errorf("ctx-only = %+v, want an empty reconstruction with zero bounds", det)
	}
	// The excluded event classes leave no trace in the response: no context
	// counter, no record data.
	raw := obsGetWithSecret(t, srv.URL+"/v1/observability/process/ctx-only", obsTestAdminSecret)
	if body := readAll(t, raw); strings.Contains(body, "context_records") {
		t.Errorf("response carries context_records, want none: %s", body)
	}
}

// TestProcesses_GatingAndMethods checks the shared view rules: admin gating
// (401 without or with a wrong secret) and GET-only (405 otherwise) on both
// reconstruction endpoints.
func TestProcesses_GatingAndMethods(t *testing.T) {
	srv, _ := newObsEndpointServer(t, procFixtureProcessor())
	defer srv.Close()

	for _, path := range []string{"/v1/observability/processes", "/v1/observability/process/chain-1"} {
		resp := obsGet(t, srv.URL+path)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("GET %s without secret got %d, want 401", path, resp.StatusCode)
		}
		if body := readAll(t, resp); !strings.Contains(body, "unauthorized") {
			t.Errorf("GET %s body = %s, want unauthorized", path, body)
		}

		resp = obsGetWithSecret(t, srv.URL+path, "wrong-secret")
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("GET %s with wrong secret got %d, want 401", path, resp.StatusCode)
		}
		readAll(t, resp)

		resp = obsPostWithSecret(t, srv.URL+path, obsTestAdminSecret)
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("POST %s got %d, want 405", path, resp.StatusCode)
		}
		if body := readAll(t, resp); !strings.Contains(body, "method_not_allowed") {
			t.Errorf("POST %s body = %s, want method_not_allowed", path, body)
		}
	}
}

// TestProcesses_RoutesDisabledWithoutProcessor proves the reconstruction
// surface does not exist when no processor is wired: nothing is registered,
// requests 404 like any unknown path.
func TestProcesses_RoutesDisabledWithoutProcessor(t *testing.T) {
	config := DefaultServerConfig() // Processor == nil
	logger := logging.New(io.Discard, logging.LevelInfo)
	server := NewServer(core.NewCore(), config, logger)

	mux := http.NewServeMux()
	server.registerObservabilityRoutes(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	for _, path := range []string{"/v1/observability/processes", "/v1/observability/process/chain-1"} {
		resp := obsGet(t, srv.URL+path)
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("GET %s got %d, want 404 (view disabled without a processor)", path, resp.StatusCode)
		}
		resp.Body.Close()
	}
}

// TestProcesses_ViewEmitsNoLogRecords checks the shared view rule: serving
// the reconstruction endpoints emits no log records and does not mutate the
// processor window (the view must not contaminate the analytical model).
func TestProcesses_ViewEmitsNoLogRecords(t *testing.T) {
	p := procFixtureProcessor()
	srv, buf := newObsEndpointServer(t, p)
	defer srv.Close()

	retainedBefore := p.Len()
	droppedBefore := p.Dropped()

	obsGetWithSecret(t, srv.URL+"/v1/observability/processes", obsTestAdminSecret).Body.Close()
	obsGetWithSecret(t, srv.URL+"/v1/observability/process/chain-1", obsTestAdminSecret).Body.Close()
	obsGetWithSecret(t, srv.URL+"/v1/observability/process/no-such", obsTestAdminSecret).Body.Close()

	if buf.Len() != 0 {
		t.Errorf("the view emitted log records, want none: %s", buf.String())
	}
	if p.Len() != retainedBefore || p.Dropped() != droppedBefore {
		t.Errorf("processor window changed while serving reads: len %d->%d dropped %d->%d",
			retainedBefore, p.Len(), droppedBefore, p.Dropped())
	}
}

// TestProcesses_UIPage checks the served page carries the Process
// Reconstruction panel and calls the two reconstruction endpoints; the gap
// heading states the timestamped-exchange rule, and the removed context
// counter no longer appears anywhere on the page.
func TestProcesses_UIPage(t *testing.T) {
	srv, _ := newObsEndpointServer(t, procFixtureProcessor())
	defer srv.Close()

	resp := obsGet(t, srv.URL+"/v1/observability/ui")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}
	body := readAll(t, resp)
	for _, want := range []string{
		"Process reconstruction",
		"/v1/observability/processes",
		"/v1/observability/process/",
		"consecutive timestamped exchanges",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("UI page missing %q", want)
		}
	}
	if strings.Contains(body, "context_records") {
		t.Errorf("UI page still references context_records, want it removed")
	}
}
