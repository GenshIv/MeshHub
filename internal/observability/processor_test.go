package observability

import (
	"fmt"
	"sync"
	"testing"

	"meshhub/internal/logging"
)

// testRec builds a log record with the given timestamp, event, level, trace ID,
// path, duration and error text, preserving every field as received.
func testRec(ts int64, event, level, traceID, path string, durationMs int64) logging.LogRecord {
	return logging.LogRecord{
		Timestamp:  ts,
		Level:      level,
		Event:      event,
		TraceID:    traceID,
		Path:       path,
		DurationMs: durationMs,
	}
}

// testCommRec builds an envelope-bearing record carrying Source/Destination/Status,
// preserving every field as received.
func testCommRec(ts int64, event, level, traceID, path, source, destination string, status int, durationMs int64) logging.LogRecord {
	return logging.LogRecord{
		Timestamp:   ts,
		Level:       level,
		Event:       event,
		TraceID:     traceID,
		Path:        path,
		Status:      status,
		DurationMs:  durationMs,
		Source:      source,
		Destination: destination,
	}
}

// exchangeRec builds an http.request record: non-empty TraceID, Status 0 (the
// success path). The analytical model no longer consults Status — any recorded
// status would be admitted — so the success-path shape is used only to keep
// the fixtures minimal.
func exchangeRec(ts int64, traceID, source, destination string, durationMs int64) logging.LogRecord {
	return testCommRec(ts, "http.request", "info", traceID, "/v1/messages/request", source, destination, 0, durationMs)
}

func TestNewProcessorDefaultCapacity(t *testing.T) {
	p := NewProcessor(0)
	if p.capacity != DefaultCapacity {
		t.Fatalf("default capacity = %d, want %d", p.capacity, DefaultCapacity)
	}
	p = NewProcessor(-5)
	if p.capacity != DefaultCapacity {
		t.Fatalf("negative capacity = %d, want %d", p.capacity, DefaultCapacity)
	}
	p = NewProcessor(7)
	if p.capacity != 7 {
		t.Fatalf("explicit capacity = %d, want 7", p.capacity)
	}
}

func TestAddAndDropped(t *testing.T) {
	p := NewProcessor(3)
	for i := 0; i < 5; i++ {
		p.Add(testRec(int64(i)+1, "http.request", "info", fmt.Sprintf("ad-%d", i), "/v1/messages/request", 0))
	}
	if got := p.Len(); got != 3 {
		t.Fatalf("Len = %d, want 3 (bounded at capacity)", got)
	}
	if got := p.Dropped(); got != 2 {
		t.Fatalf("Dropped = %d, want 2 (2 records evicted)", got)
	}
	// The retained window is the NEWEST records (drop-oldest): last, not first, survive.
	events := p.Events()
	if events[0].Timestamp != 3 || events[2].Timestamp != 5 {
		t.Fatalf("retained window = [%d, %d], want [3, 5]", events[0].Timestamp, events[2].Timestamp)
	}
}

// TestDropOldestEvictsOldestArrival verifies the eviction order is by processor
// arrival order — never by Timestamp. Records arrive out of timestamp order;
// the oldest-arrived record is evicted first, even when it holds the largest
// timestamp, while the smallest timestamp can survive if it arrived last.
func TestDropOldestEvictsOldestArrival(t *testing.T) {
	p := NewProcessor(2)
	p.Add(testRec(500, "http.request", "info", "do-1", "/v1/messages/request", 0)) // arrives 1st
	p.Add(testRec(100, "http.request", "info", "do-2", "/v1/messages/request", 0)) // arrives 2nd
	p.Add(testRec(300, "http.request", "info", "do-3", "/v1/messages/request", 0)) // arrives 3rd — evicts ts 500 (oldest arrival)
	p.Add(testRec(200, "http.request", "info", "do-4", "/v1/messages/request", 0)) // arrives 4th — evicts ts 100

	if got := p.Len(); got != 2 {
		t.Fatalf("Len = %d, want 2 (bounded at capacity)", got)
	}
	if got := p.Dropped(); got != 2 {
		t.Fatalf("Dropped = %d, want 2 (2 records evicted)", got)
	}
	events := p.Events()
	if events[0].Timestamp != 200 || events[1].Timestamp != 300 {
		t.Fatalf("retained window = [%d, %d], want [200, 300] (last two arrivals)",
			events[0].Timestamp, events[1].Timestamp)
	}
}

func TestWindow(t *testing.T) {
	p := NewProcessor(2)
	p.Add(testRec(500, "http.request", "info", "w-1", "/v1/messages/request", 0))
	p.Add(testRec(100, "http.request", "info", "w-2", "/v1/messages/request", 0))
	p.Add(testRec(300, "http.request", "info", "w-3", "/v1/messages/request", 0)) // evicts ts 500

	w := p.Window()
	if w.Retained != 2 {
		t.Fatalf("Retained = %d, want 2", w.Retained)
	}
	if w.OldestTimestamp != 100 || w.NewestTimestamp != 300 {
		t.Fatalf("bounds = [%d, %d], want [100, 300]", w.OldestTimestamp, w.NewestTimestamp)
	}
	if w.Dropped != 1 {
		t.Fatalf("Dropped = %d, want 1", w.Dropped)
	}

	empty := NewProcessor(10)
	if w := empty.Window(); w.Retained != 0 || w.OldestTimestamp != 0 || w.NewestTimestamp != 0 || w.Dropped != 0 {
		t.Fatalf("empty Window = %+v, want all zeros", w)
	}
}

func TestEventsChronological(t *testing.T) {
	p := NewProcessor(10)
	p.Add(testRec(300, "http.poll", "info", "ec-1", "/v1/messages/poll", 0))
	p.Add(testRec(100, "http.request", "info", "ec-2", "/v1/messages/request", 0))
	p.Add(testRec(200, "http.publish", "info", "ec-3", "/v1/messages/publish", 0))
	p.Add(testRec(100, "http.register_client", "info", "ec-4", "/v1/auth/credentials", 0)) // same ts: arrival order
	p.Add(logging.LogRecord{Event: "startup", Level: "info", Method: "GET"})               // zero timestamp

	events := p.Events()
	if len(events) != 5 {
		t.Fatalf("Events = %d, want 5", len(events))
	}
	if events[0].Timestamp != 0 {
		t.Fatalf("first event timestamp = %d, want 0", events[0].Timestamp)
	}
	ordered := events[1:]
	for i := 1; i < len(ordered); i++ {
		if ordered[i].Timestamp < ordered[i-1].Timestamp {
			t.Fatalf("events not sorted: %d then %d", ordered[i-1].Timestamp, ordered[i].Timestamp)
		}
	}
	if ordered[0].Event != "http.request" || ordered[1].Event != "http.register_client" {
		t.Fatalf("equal timestamps not stable: %s then %s", ordered[0].Event, ordered[1].Event)
	}

	// Mutating the returned slice must not affect internal state.
	events[0].Event = "corrupted"
	if p.Events()[0].Event == "corrupted" {
		t.Fatal("returned slice aliases internal state")
	}
}

func TestByTrace(t *testing.T) {
	p := NewProcessor(20)
	// chain-1: one request chain — the request, its response, and a second hop
	// propagating the ready TraceID downstream; all logged under one ID.
	p.Add(testRec(100, "http.request", "info", "chain-1", "/v1/messages/request", 3))
	p.Add(testRec(150, "http.response", "info", "chain-1", "/v1/messages/response", 7))
	p.Add(testRec(200, "http.request", "info", "chain-1", "/v1/messages/request", 5))
	// single-1: an independent request — its own ID, never chain-1's.
	p.Add(testRec(300, "http.request", "info", "single-1", "/v1/messages/request", 2))
	p.Add(testRec(400, "http.poll", "info", "", "/v1/messages/poll", 0))

	chain := p.ByTrace("chain-1")
	if len(chain) != 3 {
		t.Fatalf("chain-1 records = %d, want 3 (request + response + hop, as received)", len(chain))
	}
	if chain[0].Timestamp != 100 || chain[1].Timestamp != 150 || chain[2].Timestamp != 200 {
		t.Fatalf("chain order = [%d, %d, %d], want [100, 150, 200]",
			chain[0].Timestamp, chain[1].Timestamp, chain[2].Timestamp)
	}
	if single := p.ByTrace("single-1"); len(single) != 1 {
		t.Fatalf("single-1 records = %d, want 1 (independent request, its own ID)", len(single))
	}

	unassociated := p.ByTrace("")
	if len(unassociated) != 1 || unassociated[0].Event != "http.poll" {
		t.Fatalf("unassociated = %+v, want the poll record", unassociated)
	}

	if got := p.ByTrace("no-such-trace"); len(got) != 0 {
		t.Fatal("unknown trace should yield empty slice")
	}
}

func TestTracesChronological(t *testing.T) {
	p := NewProcessor(20)
	// chain-b: a 2-hop chain (hop 1 at 100, hop 2 at 120); single-a: an
	// independent request at 50 — first observed before the chain starts.
	p.Add(testRec(100, "http.request", "info", "chain-b", "/v1/messages/request", 0))
	p.Add(testRec(50, "http.request", "info", "single-a", "/v1/messages/request", 0))
	p.Add(testRec(120, "http.request", "info", "chain-b", "/v1/messages/request", 0))
	p.Add(testRec(10, "startup", "info", "", "", 0))

	got := p.Traces()
	if len(got) != 2 {
		t.Fatalf("Traces = %v, want [single-a, chain-b]", got)
	}
	if got[0] != "single-a" || got[1] != "chain-b" {
		t.Fatalf("Traces order = %v, want [single-a, chain-b] (first occurrence chronological)", got)
	}
}

func TestByEvent(t *testing.T) {
	p := NewProcessor(20)
	p.Add(testRec(100, "http.request", "info", "e-1", "/v1/messages/request", 0))
	p.Add(testRec(200, "http.poll", "info", "e-1", "/v1/messages/poll", 0))       // poll under the same request's ID
	p.Add(testRec(150, "http.request", "info", "e-2", "/v1/messages/request", 0)) // independent request, own ID

	reqs := p.ByEvent("http.request")
	if len(reqs) != 2 {
		t.Fatalf("http.request records = %d, want 2", len(reqs))
	}
	if reqs[0].Timestamp != 100 || reqs[1].Timestamp != 150 {
		t.Fatalf("http.request order = [%d, %d], want [100, 150]", reqs[0].Timestamp, reqs[1].Timestamp)
	}

	if got := p.ByEvent("http.publish"); len(got) != 0 {
		t.Fatalf("http.publish records = %d, want 0", len(got))
	}
}

func TestLevelStats(t *testing.T) {
	p := NewProcessor(10)
	p.Add(testRec(1, "http.request", "info", "lv-1", "/v1/messages/request", 0))
	p.Add(testRec(2, "http.request", "info", "lv-2", "/v1/messages/request", 0))
	p.Add(testRec(3, "http.request", "warn", "lv-3", "/v1/messages/request", 0))

	stats := p.LevelStats()
	if stats["info"] != 2 || stats["warn"] != 1 {
		t.Fatalf("LevelStats = %v, want info:2 warn:1", stats)
	}
}

func TestErrors(t *testing.T) {
	p := NewProcessor(10)
	p.Add(testRec(1, "http.request", "error", "er-1", "/v1/messages/request", 0))
	p.Add(testRec(2, "http.request", "info", "er-2", "/v1/messages/request", 0))
	errRecWithField := testRec(3, "http.poll", "info", "", "/v1/messages/poll", 0)
	errRecWithField.Error = "boom"
	p.Add(errRecWithField)

	got := p.Errors()
	if len(got) != 2 {
		t.Fatalf("Errors = %d, want 2 (error level + non-empty error field)", len(got))
	}
	if got[0].Event != "http.request" {
		t.Fatalf("Errors order = %+v, want the error-level record first (timestamp order)", got)
	}
}

func TestGaps(t *testing.T) {
	p := NewProcessor(10)
	p.Add(testRec(100, "http.request", "info", "g-1", "/v1/messages/request", 0))
	p.Add(testRec(180, "http.request", "info", "g-2", "/v1/messages/request", 0)) // 80ms gap
	p.Add(testRec(250, "http.request", "info", "g-3", "/v1/messages/request", 0)) // 70ms gap
	p.Add(testRec(300, "http.poll", "info", "g-3", "/v1/messages/poll", 0))       // 50ms gap

	gaps := p.Gaps(50)
	if len(gaps) != 3 {
		t.Fatalf("Gaps(50) = %d, want 3", len(gaps))
	}
	if gaps[0].Start != 100 || gaps[0].End != 180 || gaps[0].DurationMs != 80 {
		t.Fatalf("gap[0] = %+v, want [100->180] 80ms", gaps[0])
	}

	gaps = p.Gaps(90)
	if len(gaps) != 0 {
		t.Fatalf("Gaps(90) = %+v, want no gaps (largest gap is 80ms)", gaps)
	}

	p2 := NewProcessor(5)
	p2.Add(logging.LogRecord{Event: "startup", Level: "info"}) // zero timestamp
	p2.Add(testRec(100, "http.request", "info", "t", "/v1/messages/request", 0))
	if got := p2.Gaps(0); len(got) != 0 {
		t.Fatalf("Gaps over zero-timestamp records = %d, want 0", len(got))
	}
}

// --- the analytical model: completed exchanges ---

// Behavior 1 & 7: one completed http.request record = one exchange; records
// carrying an error text never lose their exchange semantics — completion is
// determined solely by the record shape (http.request + non-empty TraceID),
// never by field contents, error text, or HTTP status.
func TestBehaviorSingleCompletedExchange(t *testing.T) {
	p := NewProcessor(10)
	p.Add(exchangeRec(100, "trace-1", "svc-a", "svc-b", 42))

	view := p.Behavior()
	if view.Exchanges != 1 {
		t.Fatalf("Exchanges = %d, want 1 (one completed record = one exchange)", view.Exchanges)
	}
	if view.WithDuration != 1 || view.TotalDurationMs != 42 || view.MeanDurationMs != 42 {
		t.Fatalf("durations = total %d mean %f, want total 42 mean 42", view.TotalDurationMs, view.MeanDurationMs)
	}
	if view.MinDurationMs != 42 || view.MaxDurationMs != 42 {
		t.Fatalf("min/max = %d/%d, want 42/42", view.MinDurationMs, view.MaxDurationMs)
	}
	if view.ExchangeOldestTimestamp != 100 || view.ExchangeNewestTimestamp != 100 || view.ExchangeSpanMs != 0 {
		t.Fatalf("time range = [%d, %d] span %d, want [100, 100] span 0",
			view.ExchangeOldestTimestamp, view.ExchangeNewestTimestamp, view.ExchangeSpanMs)
	}
	if len(view.ByDirection) != 1 {
		t.Fatalf("ByDirection = %d, want 1", len(view.ByDirection))
	}
	if view.ByDirection[0].Source != "svc-a" || view.ByDirection[0].Destination != "svc-b" {
		t.Fatalf("direction = %s -> %s, want svc-a -> svc-b (From -> To only)",
			view.ByDirection[0].Source, view.ByDirection[0].Destination)
	}
	if view.Exclusions.Total() != 0 {
		t.Fatalf("Exclusions.Total = %d, want 0", view.Exclusions.Total())
	}
	if len(view.Traces) != 1 || view.Traces[0].TraceID != "trace-1" || view.Traces[0].Records != 1 {
		t.Fatalf("Traces = %+v, want one trace with 1 record", view.Traces)
	}
}

// Behavior 7 (cont.): a completed exchange whose Level is "error" and whose
// Error field is non-empty is still counted — the analytical model is not
// filtered by error text, error level, or HTTP status.
func TestBehaviorCompletedExchangeWithErrorTextCounts(t *testing.T) {
	p := NewProcessor(10)
	rec := exchangeRec(100, "trace-1", "svc-a", "svc-b", 12)
	rec.Level = "error"
	rec.Error = "sanitized failure text"
	p.Add(rec)

	view := p.Behavior()
	if view.Exchanges != 1 {
		t.Fatalf("Exchanges = %d, want 1 (error text/level never excludes a completed exchange)", view.Exchanges)
	}
	if view.Exclusions.Total() != 0 {
		t.Fatalf("Exclusions.Total = %d, want 0", view.Exclusions.Total())
	}
}

// Behavior 2: http.response records never participate — no counts, durations,
// intervals, or direction statistics.
func TestBehaviorResponseNeverParticipates(t *testing.T) {
	p := NewProcessor(10)
	p.Add(exchangeRec(100, "trace-1", "svc-a", "svc-b", 10))
	p.Add(exchangeRec(150, "trace-2", "svc-a", "svc-b", 20))
	p.Add(testRec(120, "http.response", "info", "trace-1", "/v1/messages/response", 99))
	p.Add(testRec(130, "http.poll", "info", "trace-1", "/v1/messages/poll", 0))

	view := p.Behavior()
	if view.Exchanges != 2 {
		t.Fatalf("Exchanges = %d, want 2", view.Exchanges)
	}
	if view.WithDuration != 2 || view.TotalDurationMs != 30 {
		t.Fatalf("durations = with %d total %d, want with 2 total 30", view.WithDuration, view.TotalDurationMs)
	}
	if len(view.ByDirection) != 1 {
		t.Fatalf("ByDirection = %d, want 1", len(view.ByDirection))
	}
	if view.ByDirection[0].Intervals != 1 {
		t.Fatalf("Intervals = %d, want 1 (response and poll never add intervals)", view.ByDirection[0].Intervals)
	}
	if view.Exclusions.NonRequestEvents != 2 {
		t.Fatalf("NonRequestEvents = %d, want 2", view.Exclusions.NonRequestEvents)
	}
	if len(view.Traces) != 2 {
		t.Fatalf("Traces = %d, want 2", len(view.Traces))
	}
	if view.Traces[0].Records != 1 {
		t.Fatalf("trace-1 Records = %d, want 1", view.Traces[0].Records)
	}
}

// Behavior 3: http.poll records are excluded from every analytical view.
func TestBehaviorPollExcluded(t *testing.T) {
	p := NewProcessor(10)
	p.Add(exchangeRec(100, "trace-1", "svc-a", "svc-b", 10))
	p.Add(testRec(105, "http.poll", "info", "trace-1", "/v1/messages/poll", 0))
	p.Add(testRec(110, "http.publish", "info", "trace-1", "/v1/messages/publish", 0))

	view := p.Behavior()
	if view.Exchanges != 1 {
		t.Fatalf("Exchanges = %d, want 1 (poll/publish never count)", view.Exchanges)
	}
	if view.Exclusions.NonRequestEvents != 2 {
		t.Fatalf("NonRequestEvents = %d, want 2", view.Exclusions.NonRequestEvents)
	}
}

// Behavior 4: records without a TraceID never participate in exchange statistics,
// and are counted separately as NoTraceID — never treated as a null trace.
// HTTP status is never consulted, so even a 400-status record without a
// TraceID is NoTraceID, never an exclusion-by-status.
func TestBehaviorNoTraceIDExcluded(t *testing.T) {
	p := NewProcessor(10)
	p.Add(exchangeRec(100, "trace-1", "svc-a", "svc-b", 10))
	p.Add(testCommRec(105, "http.request", "info", "", "/v1/messages/request", "svc-a", "svc-b", 0, 5))
	p.Add(testCommRec(110, "http.request", "info", "", "/v1/messages/request", "", "", 400, 0))

	view := p.Behavior()
	if view.Exchanges != 1 {
		t.Fatalf("Exchanges = %d, want 1", view.Exchanges)
	}
	if view.Exclusions.NoTraceID != 2 {
		t.Fatalf("NoTraceID = %d, want 2", view.Exclusions.NoTraceID)
	}
	if len(view.Traces) != 1 || view.Traces[0].TraceID != "trace-1" {
		t.Fatalf("Traces = %+v, want one trace [trace-1]", view.Traces)
	}
}

// Behavior 5: the direction of an exchange is determined ONLY by the original
// From (Source) -> To (Destination) carried on the exchange record.
func TestBehaviorDirectionFromToOnly(t *testing.T) {
	p := NewProcessor(10)
	p.Add(exchangeRec(100, "trace-1", "svc-a", "svc-b", 10))
	p.Add(exchangeRec(200, "trace-2", "svc-b", "svc-a", 20))

	view := p.Behavior()
	if len(view.ByDirection) != 2 {
		t.Fatalf("ByDirection = %d, want 2 (one per distinct direction)", len(view.ByDirection))
	}
	directions := map[string]ExchangeObservation{}
	for _, o := range view.ByDirection {
		directions[o.Source+"->"+o.Destination] = o
	}
	forward, ok := directions["svc-a->svc-b"]
	if !ok {
		t.Fatalf("ByDirection missing svc-a->svc-b (have %v)", directions)
	}
	if forward.Total != 1 || forward.WithDuration != 1 {
		t.Fatalf("svc-a->svc-b = total %d, want 1", forward.Total)
	}
	backward, ok := directions["svc-b->svc-a"]
	if !ok {
		t.Fatalf("ByDirection missing svc-b->svc-a (have %v)", directions)
	}
	if backward.Total != 1 || backward.WithDuration != 1 {
		t.Fatalf("svc-b->svc-a = total %d, want 1", backward.Total)
	}
	if _, ok := directions["svc-a->svc-a"]; ok {
		t.Fatal("self-direction must not be created from a record")
	}
}

// Behavior 6: an http.response record never creates a second exchange in the
// reverse direction — the record emitted by the response endpoint is part of
// the original exchange and must not seed a To -> From statistic.
func TestBehaviorResponseCreatesNoReverseExchange(t *testing.T) {
	p := NewProcessor(10)
	p.Add(exchangeRec(100, "trace-1", "client", "server", 15))
	// The response endpoint's record, carrying the reversed endpoints exactly as
	// the wire would.
	p.Add(testCommRec(130, "http.response", "info", "trace-1", "/v1/messages/response", "server", "client", 0, 12))
	p.Add(testRec(130, "http.response", "info", "trace-1", "/v1/messages/response", 12))

	view := p.Behavior()
	if view.Exchanges != 1 {
		t.Fatalf("Exchanges = %d, want 1 — response record created no exchange", view.Exchanges)
	}
	if len(view.ByDirection) != 1 {
		t.Fatalf("ByDirection = %d, want 1 — no reverse exchange created", len(view.ByDirection))
	}
	if view.ByDirection[0].Source != "client" || view.ByDirection[0].Destination != "server" {
		t.Fatalf("direction = %s -> %s, want client -> server only",
			view.ByDirection[0].Source, view.ByDirection[0].Destination)
	}
	svcViews := map[string]ServiceObservation{}
	for _, s := range view.Services {
		svcViews[s.Service] = s
	}
	if svcViews["server"].Exchanges != 1 {
		t.Fatalf("server overlay = %d exchanges, want 1", svcViews["server"].Exchanges)
	}
	if svcViews["client"].Exchanges != 1 {
		t.Fatalf("client overlay = %d exchanges, want 1", svcViews["client"].Exchanges)
	}
}

// Behavior 8 (stage 9.4.1): the HTTP Status carried on an http.request record
// is never used to exclude an exchange. A 4xx or 5xx obtained as the result of
// a completed transport exchange is the exchange's result, counted exactly
// like a successful one — one record, one exchange, exactly once.
func TestBehaviorHttpStatusCounted(t *testing.T) {
	p := NewProcessor(12)
	// 4xx and 5xx statuses, each on its own record — each record is its own
	// request with its own TraceID (two independent requests never share one).
	statuses := []int{400, 403, 404, 405, 413, 415, 429, 500, 502, 503, 507}
	for i, status := range statuses {
		p.Add(testCommRec(int64(110+i), "http.request", "info", fmt.Sprintf("trace-rej-%02d", i), "/v1/messages/request", "svc-a", "svc-b", status, 3))
	}

	view := p.Behavior()
	if view.Exchanges != len(statuses) {
		t.Fatalf("Exchanges = %d, want %d (4xx/5xx results counted like successful ones)", view.Exchanges, len(statuses))
	}
	if view.Exclusions.Total() != 0 {
		t.Fatalf("Exclusions.Total = %d, want 0 (no status-based exclusion)", view.Exclusions.Total())
	}
	if view.Exclusions.NonRequestEvents != 0 || view.Exclusions.NoTraceID != 0 {
		t.Fatalf("exclusions = %+v, want NonRequestEvents 0 NoTraceID 0", view.Exclusions)
	}
	if len(view.ByDirection) != 1 || view.ByDirection[0].Total != len(statuses) {
		t.Fatalf("ByDirection = %+v, want one direction with Total %d", view.ByDirection, len(statuses))
	}
	if view.WithDuration != len(statuses) || view.TotalDurationMs != int64(3*len(statuses)) {
		t.Fatalf("durations = with %d total %d, want with %d total %d",
			view.WithDuration, view.TotalDurationMs, len(statuses), 3*len(statuses))
	}
	if len(view.Traces) != len(statuses) {
		t.Fatalf("Traces = %d, want %d (each status is its own request with its own TraceID)", len(view.Traces), len(statuses))
	}
	for _, tr := range view.Traces {
		if tr.Records != 1 {
			t.Fatalf("trace %s records = %d, want 1", tr.TraceID, tr.Records)
		}
	}
}

// Stage 9.4.1: changing the HTTP status of a record never removes it from the
// existing calculations — the same shape of record, at different statuses, is
// counted exactly once and contributes identically.
func TestBehaviorStatusChangeDoesNotExclude(t *testing.T) {
	p := NewProcessor(10)
	// Same direction and duration — only the status differs; each record is its
	// own request with its own TraceID.
	for i, status := range []int{0, 400, 500} {
		p.Add(testCommRec(int64(100+i*10), "http.request", "info", fmt.Sprintf("status-%d", status), "/v1/messages/request", "svc-a", "svc-b", status, 20))
	}

	view := p.Behavior()
	if view.Exchanges != 3 {
		t.Fatalf("Exchanges = %d, want 3 (status never excludes a record)", view.Exchanges)
	}
	if view.WithDuration != 3 || view.TotalDurationMs != 60 {
		t.Fatalf("durations = with %d total %d, want with 3 total 60", view.WithDuration, view.TotalDurationMs)
	}
	if view.ByDirection[0].Total != 3 || view.ByDirection[0].WithDuration != 3 {
		t.Fatalf("direction = total %d withDuration %d, want 3/3", view.ByDirection[0].Total, view.ByDirection[0].WithDuration)
	}
	if view.ByDirection[0].Intervals != 2 {
		t.Fatalf("Intervals = %d, want 2 (status change never affects intervals)", view.ByDirection[0].Intervals)
	}
	if len(view.Traces) != 3 {
		t.Fatalf("Traces = %d, want 3 (each status is its own request with its own TraceID)", len(view.Traces))
	}
	for _, tr := range view.Traces {
		if tr.Records != 1 {
			t.Fatalf("trace %s records = %d, want 1 (each record counted exactly once)", tr.TraceID, tr.Records)
		}
	}
	if view.Exclusions.Total() != 0 {
		t.Fatalf("Exclusions.Total = %d, want 0", view.Exclusions.Total())
	}
}

// Stage 9.4.1: a single record is counted exactly once — no double counting in
// exchanges, durations, or the per-direction view.
func TestBehaviorEachRecordCountedOnce(t *testing.T) {
	p := NewProcessor(10)
	p.Add(testCommRec(100, "http.request", "info", "trace-1", "/v1/messages/request", "svc-a", "svc-b", 500, 25))

	view := p.Behavior()
	if view.Exchanges != 1 {
		t.Fatalf("Exchanges = %d, want 1", view.Exchanges)
	}
	if view.WithDuration != 1 || view.TotalDurationMs != 25 {
		t.Fatalf("durations = with %d total %d, want 1/25", view.WithDuration, view.TotalDurationMs)
	}
	if len(view.ByDirection) != 1 || view.ByDirection[0].Total != 1 {
		t.Fatalf("ByDirection = %+v, want one direction with Total 1", view.ByDirection)
	}
	if len(view.Services) != 2 {
		t.Fatalf("Services = %d, want 2 (svc-a + svc-b)", len(view.Services))
	}
	byService := map[string]ServiceObservation{}
	for _, s := range view.Services {
		byService[s.Service] = s
	}
	if byService["svc-a"].AsSource != 1 || byService["svc-b"].AsDestination != 1 {
		t.Fatalf("service roles = %+v", byService)
	}
	if len(view.Traces) != 1 || view.Traces[0].Records != 1 {
		t.Fatalf("Traces = %+v, want one trace with 1 record", view.Traces)
	}
	if view.Exclusions.Total() != 0 {
		t.Fatalf("Exclusions.Total = %d, want 0", view.Exclusions.Total())
	}
}

// Behavior 9: exchange statistics work correctly on a bounded window with
// drop-oldest — the window is a trailing sample and the analysis reflects
// only the retained records.
func TestBehaviorBoundedWindowDropOldest(t *testing.T) {
	p := NewProcessor(3)
	p.Add(exchangeRec(100, "trace-1", "svc-a", "svc-b", 10))
	p.Add(exchangeRec(150, "trace-2", "svc-a", "svc-b", 20))
	p.Add(exchangeRec(200, "trace-3", "svc-a", "svc-b", 30))
	p.Add(exchangeRec(250, "trace-4", "svc-a", "svc-b", 40)) // evicts ts 100

	view := p.Behavior()
	if view.Exchanges != 3 {
		t.Fatalf("Exchanges = %d, want 3 (bounded at capacity)", view.Exchanges)
	}
	if view.Window.Dropped != 1 {
		t.Fatalf("Window.Dropped = %d, want 1", view.Window.Dropped)
	}
	if view.ExchangeOldestTimestamp != 150 || view.ExchangeNewestTimestamp != 250 {
		t.Fatalf("time range = [%d, %d], want [150, 250] — only the retained window",
			view.ExchangeOldestTimestamp, view.ExchangeNewestTimestamp)
	}
	if len(view.Traces) != 3 {
		t.Fatalf("Traces = %d, want 3 (retained only)", len(view.Traces))
	}
	if view.ByDirection[0].Total != 3 || view.ByDirection[0].TimestampedRecords != 3 {
		t.Fatalf("direction total = %d, want 3", view.ByDirection[0].Total)
	}
}

// Behavior: intervals and durations reflect the completed exchanges only.
func TestBehaviorIntervalsAndDurations(t *testing.T) {
	p := NewProcessor(10)
	p.Add(exchangeRec(100, "id-1", "svc-a", "svc-b", 10))
	p.Add(exchangeRec(200, "id-2", "svc-a", "svc-b", 20))
	p.Add(exchangeRec(350, "id-3", "svc-a", "svc-b", 30))

	view := p.Behavior()
	if view.MeanDurationMs != 20 || view.MinDurationMs != 10 || view.MaxDurationMs != 30 {
		t.Fatalf("durations = mean %f min %d max %d, want 20/10/30", view.MeanDurationMs, view.MinDurationMs, view.MaxDurationMs)
	}
	if view.ByDirection[0].Intervals != 2 {
		t.Fatalf("Intervals = %d, want 2", view.ByDirection[0].Intervals)
	}
	if view.ByDirection[0].MinIntervalMs != 100 || view.ByDirection[0].MaxIntervalMs != 150 {
		t.Fatalf("interval range = %d..%d, want 100..150", view.ByDirection[0].MinIntervalMs, view.ByDirection[0].MaxIntervalMs)
	}
	if view.ByDirection[0].MeanIntervalMs != 125 {
		t.Fatalf("MeanIntervalMs = %f, want 125", view.ByDirection[0].MeanIntervalMs)
	}
	if view.ByDirection[0].LastIntervalMs != 150 {
		t.Fatalf("LastIntervalMs = %d, want 150", view.ByDirection[0].LastIntervalMs)
	}
	if view.ByDirection[0].EnoughForBaseline {
		// 2 intervals < minBaselineIntervals (3) — insufficient history.
		t.Fatal("EnoughForBaseline = true for 2 intervals, want false")
	}
}

// Behavior: per-trace observation over completed exchanges only, with pair
// breakdown and gap statistics. The fixture is a genuine 4-hop chain: one
// request propagating downstream under one TraceID (svc-a→svc-b, then
// svc-b→svc-c, svc-c→svc-d, svc-d→svc-e) — every hop carries the same ID.
func TestBehaviorTraceObservation(t *testing.T) {
	p := NewProcessor(10)
	p.Add(exchangeRec(100, "chain-x", "svc-a", "svc-b", 10))
	p.Add(exchangeRec(150, "chain-x", "svc-b", "svc-c", 20))
	p.Add(exchangeRec(200, "chain-x", "svc-c", "svc-d", 30))
	p.Add(exchangeRec(250, "chain-x", "svc-d", "svc-e", 5))

	view := p.Behavior()
	if len(view.Traces) != 1 {
		t.Fatalf("Traces = %d, want 1", len(view.Traces))
	}
	tr := view.Traces[0]
	if tr.TraceID != "chain-x" || tr.Records != 4 {
		t.Fatalf("trace = %v records %d, want chain-x with 4 records", tr.TraceID, tr.Records)
	}
	if tr.TimestampedRecords != 4 || tr.FirstObserved != 100 || tr.LastObserved != 250 || tr.SpanMs != 150 {
		t.Fatalf("time range = [%d, %d] span %d, want [100, 250] span 150",
			tr.FirstObserved, tr.LastObserved, tr.SpanMs)
	}
	if tr.MaxGapMs != 50 || tr.MedianGapMs != 50 {
		t.Fatalf("gaps = max %d median %f, want 50/50", tr.MaxGapMs, tr.MedianGapMs)
	}
	if tr.TotalDurationMs != 65 {
		t.Fatalf("TotalDurationMs = %d, want 65", tr.TotalDurationMs)
	}
	if len(tr.Pairs) != 4 {
		t.Fatalf("Pairs = %d, want 4 (one per hop)", len(tr.Pairs))
	}
	pairRecords := map[string]int{}
	for _, pair := range tr.Pairs {
		pairRecords[pair.Source+"->"+pair.Destination] = pair.Records
	}
	if pairRecords["svc-a->svc-b"] != 1 || pairRecords["svc-b->svc-c"] != 1 ||
		pairRecords["svc-c->svc-d"] != 1 || pairRecords["svc-d->svc-e"] != 1 {
		t.Fatalf("pairs = %v, want one record per hop", pairRecords)
	}
}

// Behavior: service overlay derived from exchanges only (never poll-derived).
func TestBehaviorServiceOverlay(t *testing.T) {
	p := NewProcessor(10)
	p.Add(exchangeRec(100, "t1", "svc-a", "svc-b", 10))
	p.Add(exchangeRec(200, "t2", "svc-b", "svc-a", 20))

	view := p.Behavior()
	if len(view.Services) != 2 {
		t.Fatalf("Services = %d, want 2", len(view.Services))
	}
	a := findService(view, "svc-a")
	if a == nil {
		t.Fatal("svc-a missing")
	}
	if a.Exchanges != 2 || a.AsSource != 1 || a.AsDestination != 1 {
		t.Fatalf("svc-a overlay = %+v, want 2 exchanges (1 source + 1 destination)", a)
	}
	if a.Counterparties["svc-b"] != 2 {
		t.Fatalf("svc-a counterparties = %v, want svc-b: 2", a.Counterparties)
	}
	b := findService(view, "svc-b")
	if b == nil {
		t.Fatal("svc-b missing")
	}
	if b.Exchanges != 2 || b.AsSource != 1 || b.AsDestination != 1 {
		t.Fatalf("svc-b overlay = %+v, want 2 exchanges (1 source + 1 destination)", b)
	}
}

// Behavior: exclusion breakdown is honest — every retained record is either a
// completed exchange or counted in exactly one exclusion bucket.
func TestBehaviorExclusionBreakdownTotals(t *testing.T) {
	p := NewProcessor(10)
	// t1: one request and its own context trail (response + poll under the same ID).
	p.Add(exchangeRec(100, "t1", "svc-a", "svc-b", 10))
	p.Add(testRec(110, "http.response", "info", "t1", "/v1/messages/response", 5))
	p.Add(testRec(120, "http.poll", "info", "t1", "/v1/messages/poll", 0))
	p.Add(exchangeRec(130, "", "svc-a", "svc-b", 5)) // no trace ID
	// 4xx and 5xx results count exactly like successful ones (stage 9.4.1) —
	// each is its own request with its own TraceID.
	p.Add(testCommRec(140, "http.request", "info", "t2a", "/v1/messages/request", "svc-a", "svc-b", 400, 5))
	p.Add(testCommRec(150, "http.request", "info", "t2b", "/v1/messages/request", "svc-a", "svc-b", 500, 5))

	view := p.Behavior()
	if view.Window.Retained != 6 {
		t.Fatalf("Retained = %d, want 6", view.Window.Retained)
	}
	if view.Exchanges != 3 {
		t.Fatalf("Exchanges = %d, want 3 (400/500 results counted)", view.Exchanges)
	}
	if view.Exclusions.NonRequestEvents != 2 {
		t.Fatalf("NonRequestEvents = %d, want 2", view.Exclusions.NonRequestEvents)
	}
	if view.Exclusions.NoTraceID != 1 {
		t.Fatalf("NoTraceID = %d, want 1", view.Exclusions.NoTraceID)
	}
	if view.Exclusions.Total() != 3 {
		t.Fatalf("Exclusions.Total = %d, want 3", view.Exclusions.Total())
	}
	if view.Exclusions.Total()+view.Exchanges != view.Window.Retained {
		t.Fatalf("Exclusions.Total %d + Exchanges %d != Retained %d",
			view.Exclusions.Total(), view.Exchanges, view.Window.Retained)
	}
}

// Behavior: exchange interval increase deviation fires on a direction whose
// most recent interval is at least 3x its mean (and >= 100ms). The half-window
// split observations are PRELIMINARY and must never be labeled as lifecycle facts.
func TestBehaviorIntervalIncreaseDeviation(t *testing.T) {
	p := NewProcessor(10)
	p.Add(exchangeRec(100, "iv-1", "svc-a", "svc-b", 10))
	p.Add(exchangeRec(110, "iv-2", "svc-a", "svc-b", 10))
	p.Add(exchangeRec(120, "iv-3", "svc-a", "svc-b", 10))
	p.Add(exchangeRec(130, "iv-4", "svc-a", "svc-b", 10))
	p.Add(exchangeRec(230, "iv-5", "svc-a", "svc-b", 10)) // last interval 100ms vs mean 32.5ms

	view := p.Behavior()
	found := false
	for _, d := range view.Deviations {
		if d.Kind == DeviationExchangeIntervalIncrease && d.Source == "svc-a" && d.Destination == "svc-b" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected an exchange_interval_increase deviation; deviations = %+v", view.Deviations)
	}
}

// Behavior: trace delay deviation fires on a trace whose max gap exceeds 3x its
// median gap (and >= 10ms). The fixture is a genuine chain: one request
// propagating downstream under one TraceID, with one long stall before the last
// hop.
func TestBehaviorTraceDelayDeviation(t *testing.T) {
	p := NewProcessor(10)
	p.Add(exchangeRec(1, "chain-delay", "svc-a", "svc-b", 5))
	p.Add(exchangeRec(10, "chain-delay", "svc-b", "svc-c", 5))
	p.Add(exchangeRec(20, "chain-delay", "svc-c", "svc-d", 5))
	p.Add(exchangeRec(1_000, "chain-delay", "svc-d", "svc-e", 5)) // one long gap (980ms)

	view := p.Behavior()
	found := false
	for _, d := range view.Deviations {
		if d.Kind == DeviationTraceDelay && d.TraceID == "chain-delay" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected a trace_delay deviation; deviations = %+v", view.Deviations)
	}
}

// Behavior: duration increase deviation fires when the most recent exchange
// duration exceeds 3x the mean duration (and >= 100ms).
func TestBehaviorDurationIncreaseDeviation(t *testing.T) {
	p := NewProcessor(10)
	p.Add(exchangeRec(100, "du-1", "svc-a", "svc-b", 10))
	p.Add(exchangeRec(150, "du-2", "svc-a", "svc-b", 10))
	p.Add(exchangeRec(200, "du-3", "svc-a", "svc-b", 10))
	p.Add(exchangeRec(250, "du-4", "svc-a", "svc-b", 300)) // last duration 300ms vs mean 82.5ms

	view := p.Behavior()
	found := false
	for _, d := range view.Deviations {
		if d.Kind == DeviationExchangeDurationIncrease {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected an exchange_duration_increase deviation; deviations = %+v", view.Deviations)
	}
}

// Behavior: disappearance deviation fires on an earlier-half-only direction.
func TestBehaviorDisappearanceDeviation(t *testing.T) {
	p := NewProcessor(10)
	p.Add(exchangeRec(100, "dis-1", "svc-a", "svc-b", 5))
	p.Add(exchangeRec(150, "dis-2", "svc-a", "svc-b", 5))
	p.Add(exchangeRec(160, "dis-3", "svc-a", "svc-b", 5))
	p.Add(exchangeRec(10_000, "dis-4", "svc-b", "svc-c", 5)) // late-half record for another pair

	view := p.Behavior()
	found := false
	for _, d := range view.Deviations {
		if d.Kind == DeviationExchangeDisappearance && d.Source == "svc-a" && d.Destination == "svc-b" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected an exchange_disappearance deviation; deviations = %+v", view.Deviations)
	}
}

// sameRecords compares two LogRecord slices element-wise. View methods return
// fresh slices, so slices are never compared by identity — this is the read-only
// check's element-wise comparison.
func sameRecords(a, b []logging.LogRecord) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// sameStrings compares two string slices element-wise.
func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestReadOnlyOperationsDoNotMutateState verifies the read-only contract of the
// processor: every read method is a pure view over the retained window —
// calling them does not change Len, Dropped, the Window, or the Events
// content; values returned are independent copies, so mutating a returned
// slice or map never changes the processor's state; and Behavior() is
// deterministic and repeatable across calls on an unchanged window. Everything
// here is a view over records the processor already stores — no new state, no
// new sources, no new analysis.
func TestReadOnlyOperationsDoNotMutateState(t *testing.T) {
	p := NewProcessor(32)
	// t1: a 2-hop chain — svc-a→svc-b (hop 1), svc-b→svc-c (hop 2), plus the
	// chain's context records (poll + an error record under the same ID).
	p.Add(exchangeRec(100, "t1", "svc-a", "svc-b", 10))
	// t2: an independent request — its own ID, never t1's.
	p.Add(exchangeRec(200, "t2", "svc-a", "svc-c", 20))
	p.Add(exchangeRec(300, "t1", "svc-b", "svc-c", 30))
	p.Add(testCommRec(400, "http.poll", "info", "t1", "/v1/messages/poll", "svc-b", "svc-c", 0, 5)) // non-request exclusion
	p.Add(testRec(450, "startup.core_start_failed", "error", "t1", "/health", 0))                   // non-request exclusion, carries an error
	p.Add(testRec(500, "http.request", "info", "", "/v1/messages/request", 7))                      // no-trace-ID exclusion

	// Snapshot the pre-read state.
	preLen := p.Len()
	preDropped := p.Dropped()
	preWindow := p.Window()
	preEvents := p.Events()
	preByTrace := p.ByTrace("t1")
	preTraceCount := len(p.Traces())
	preLevelStats := p.LevelStats()
	preErrors := p.Errors()
	preGaps := p.Gaps(50)
	if preLen != 6 || preDropped != 0 || preWindow.Retained != 6 {
		t.Fatalf("unexpected fixture: Len=%d Dropped=%d Retained=%d", preLen, preDropped, preWindow.Retained)
	}

	// Call every read method in a single pass.
	gotLen := p.Len()
	gotDropped := p.Dropped()
	gotWindow := p.Window()
	events := p.Events()
	traces := p.Traces()
	byTrace := p.ByTrace("t1")
	byTraceEmpty := p.ByTrace("")
	byEvent := p.ByEvent("http.request")
	levelStats := p.LevelStats()
	errors := p.Errors()
	gaps := p.Gaps(50)
	behavior1 := p.Behavior()
	behavior2 := p.Behavior()
	behavior3 := p.Behavior()

	// The reads themselves must leave Len, Dropped and the Window unchanged.
	if gotLen != preLen || gotDropped != preDropped || gotWindow != preWindow {
		t.Errorf("reads changed window state: Len %d->%d Dropped %d->%d Window %+v->%+v",
			preLen, gotLen, preDropped, gotDropped, preWindow, gotWindow)
	}
	if afterEvents := p.Events(); !sameRecords(afterEvents, preEvents) {
		t.Errorf("reads changed Events content (before %d records, after %d)", len(preEvents), len(afterEvents))
	}
	// The views are stable across reads.
	tracesAgain := p.Traces()
	if !sameStrings(traces, tracesAgain) {
		t.Errorf("Traces() unstable: %v (count %d, want %d)", traces, len(traces), preTraceCount)
	}
	if len(traces) != preTraceCount {
		t.Errorf("Traces() returned %d ids, want %d", len(traces), preTraceCount)
	}
	// Expected trace set for the fixture: t1 (a 2-hop chain: 2 exchanges +
	// poll + error context records) and t2 (1 independent exchange).
	if len(traces) != 2 || traces[0] != "t1" || traces[1] != "t2" {
		t.Errorf("Traces() = %v, want [t1 t2]", traces)
	}
	if !sameRecords(byTrace, preByTrace) {
		t.Errorf("ByTrace(t1) changed across reads (before %d records, after %d)", len(preByTrace), len(byTrace))
	}
	if len(byTraceEmpty) != 1 {
		t.Errorf("ByTrace(\"\") returned %d records, want 1 (the no-trace-ID record)", len(byTraceEmpty))
	}
	if len(byEvent) != 4 {
		t.Errorf("ByEvent(http.request) returned %d records, want 4 (the 3 exchanges plus the no-trace-ID request — ByEvent is a chronological view, not an admission filter)", len(byEvent))
	}
	for level, count := range preLevelStats {
		if levelStats[level] != count {
			t.Errorf("LevelStats() changed for level %q: %d -> %d", level, count, levelStats[level])
		}
	}
	if !sameRecords(errors, preErrors) {
		t.Errorf("Errors() changed across reads (before %d records, after %d)", len(preErrors), len(errors))
	}
	if len(gaps) != len(preGaps) {
		t.Errorf("Gaps(50) changed across reads: %d -> %d", len(preGaps), len(gaps))
	}

	// Behavior() is deterministic and repeatable on an unchanged window.
	behaviorDump := fmt.Sprintf("%#v", behavior2)
	if fmt.Sprintf("%#v", behavior1) != behaviorDump || fmt.Sprintf("%#v", behavior3) != behaviorDump {
		t.Errorf("Behavior() is not repeatable: three calls over the same window disagree")
	}

	// Returned values are independent copies: mutating them must not leak into
	// the processor.
	events[0].TraceID = "MUTATED"
	events[0].Message = "MUTATED"
	levelStats["info"] = -999
	if len(byTrace) > 0 {
		byTrace[0].TraceID = "MUTATED"
	}
	if len(byEvent) > 0 {
		byEvent[0].TraceID = "MUTATED"
	}
	if len(errors) > 0 {
		errors[0].Message = "MUTATED"
	}
	if len(behavior1.ByDirection) > 0 {
		behavior1.ByDirection[0].Total = -1
	}
	if len(behavior1.Services) > 0 {
		behavior1.Services[0].AsSource = -1
	}
	if len(behavior1.Traces) > 0 {
		behavior1.Traces[0].Records = -1
	}
	if len(behavior1.Deviations) > 0 {
		behavior1.Deviations[0].Kind = "MUTATED"
	}

	// Re-read after the mutation: nothing may have changed.
	afterMutationEvents := p.Events()
	if !sameRecords(afterMutationEvents, preEvents) {
		t.Errorf("mutating the returned Events() slice leaked into processor state")
	}
	if p.LevelStats()["info"] != preLevelStats["info"] {
		t.Errorf("mutating the returned LevelStats() map leaked into processor state")
	}
	if !sameRecords(p.ByTrace("t1"), preByTrace) {
		t.Errorf("mutating the returned ByTrace() slice leaked into processor state")
	}
	if !sameRecords(p.Errors(), preErrors) {
		t.Errorf("mutating the returned Errors() slice leaked into processor state")
	}
	if p.Window() != preWindow {
		t.Errorf("mutating views changed the Window: %+v -> %+v", preWindow, p.Window())
	}
	// The mutated Behavior view must not leak into the next computation.
	freshBehavior := p.Behavior()
	if fmt.Sprintf("%#v", freshBehavior) != behaviorDump {
		t.Errorf("mutating the returned Behavior() views leaked into the next computation")
	}
}

func TestConcurrency(t *testing.T) {
	p := NewProcessor(200)
	const writers = 8
	const perWriter = 50
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				p.Add(testRec(int64(w*perWriter+i), "http.request", "info", fmt.Sprintf("req-%d-%d", w, i), "/v1/messages/request", int64(i%7)))
			}
		}(w)
	}
	for q := 0; q < 4; q++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				_ = p.Events()
				_ = p.Traces()
				_ = p.LevelStats()
				_ = p.Errors()
				_ = p.Gaps(50)
				_ = p.Window()
				_ = p.Behavior()
			}
		}()
	}
	wg.Wait()

	w := p.Window()
	if w.Retained != 200 {
		t.Fatalf("Retained = %d, want 200 (capacity)", w.Retained)
	}
	if w.Dropped != writers*perWriter-200 {
		t.Fatalf("Dropped = %d, want %d", w.Dropped, writers*perWriter-200)
	}
	events := p.Events()
	for i := 1; i < len(events); i++ {
		if events[i].Timestamp < events[i-1].Timestamp {
			t.Fatalf("events out of order at %d: %d then %d", i, events[i-1].Timestamp, events[i].Timestamp)
		}
	}
}

func BenchmarkProcessorAdd(b *testing.B) {
	p := NewProcessor(1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p.Add(logging.LogRecord{
			Timestamp:  int64(i),
			Level:      "info",
			Event:      "http.request",
			Path:       "/v1/messages/request",
			TraceID:    fmt.Sprintf("trace-%d", i),
			DurationMs: int64(i % 100),
		})
	}
}

func BenchmarkEvents(b *testing.B) {
	p := NewProcessor(1024)
	for i := 0; i < 1000; i++ {
		p.Add(logging.LogRecord{
			Timestamp:  int64(i),
			Level:      "info",
			Event:      "http.request",
			Path:       "/v1/messages/request",
			TraceID:    fmt.Sprintf("trace-%d", i),
			DurationMs: int64(i % 100),
		})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = p.Events()
	}
}

func BenchmarkBehavior(b *testing.B) {
	p := NewProcessor(1024)
	for i := 0; i < 1000; i++ {
		p.Add(exchangeRec(int64(i), fmt.Sprintf("trace-%d", i), "svc-a", "svc-b", int64(i%100)))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = p.Behavior()
	}
}

// helpers used by tests that assert on the Behavior views.
func findService(view BehaviorAnalysis, service string) *ServiceObservation {
	for i := range view.Services {
		if view.Services[i].Service == service {
			return &view.Services[i]
		}
	}
	return nil
}

func findTrace(view BehaviorAnalysis, traceID string) *TraceObservation {
	for i := range view.Traces {
		if view.Traces[i].TraceID == traceID {
			return &view.Traces[i]
		}
	}
	return nil
}

func deviationsOfKind(view BehaviorAnalysis, kind DeviationKind) []Deviation {
	out := []Deviation{}
	for _, d := range view.Deviations {
		if d.Kind == kind {
			out = append(out, d)
		}
	}
	return out
}

var _ = fmt.Sprint
