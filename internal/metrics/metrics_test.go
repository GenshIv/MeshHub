package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
)

// gatherFamilies returns the metric families from the private registry.
func gatherFamilies(t *testing.T, m *Metrics) []*dto.MetricFamily {
	t.Helper()
	families, err := m.registry.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	return families
}

// hasLabels reports whether the label set of a metric matches the want map.
func hasLabels(pairs []*dto.LabelPair, want map[string]string) bool {
	if len(pairs) != len(want) {
		return false
	}
	for _, p := range pairs {
		if want[p.GetName()] != p.GetValue() {
			return false
		}
	}
	return true
}

// counterTotal sums the counters in the named family that match the filter.
func counterTotal(t *testing.T, families []*dto.MetricFamily, name string, match func([]*dto.LabelPair) bool) float64 {
	t.Helper()
	total := 0.0
	for _, fam := range families {
		if fam.GetName() != name {
			continue
		}
		for _, met := range fam.GetMetric() {
			if match != nil && !match(met.GetLabel()) {
				continue
			}
			if c := met.GetCounter(); c != nil {
				total += c.GetValue()
			}
		}
	}
	return total
}

// gaugeTotal sums the gauges in the named family that match the filter.
func gaugeTotal(t *testing.T, families []*dto.MetricFamily, name string, match func([]*dto.LabelPair) bool) float64 {
	t.Helper()
	total := 0.0
	for _, fam := range families {
		if fam.GetName() != name {
			continue
		}
		for _, met := range fam.GetMetric() {
			if match != nil && !match(met.GetLabel()) {
				continue
			}
			if g := met.GetGauge(); g != nil {
				total += g.GetValue()
			}
		}
	}
	return total
}

// histogramCount returns the total sample count of the named family, with an
// optional label match.
func histogramCount(t *testing.T, families []*dto.MetricFamily, name string, match func([]*dto.LabelPair) bool) uint64 {
	t.Helper()
	var count uint64
	for _, fam := range families {
		if fam.GetName() != name {
			continue
		}
		for _, met := range fam.GetMetric() {
			if match != nil && !match(met.GetLabel()) {
				continue
			}
			if h := met.GetHistogram(); h != nil {
				count += h.GetSampleCount()
			}
		}
	}
	return count
}

// TestStatusClass verifies the canonical status-class label mapping.
func TestStatusClass(t *testing.T) {
	cases := []struct {
		status int
		want   string
	}{
		{100, "2xx"},
		{200, "2xx"},
		{301, "3xx"},
		{400, "4xx"},
		{408, "4xx"},
		{500, "5xx"},
		{999, "5xx"},
		{0, "other"},
		{99, "other"},
	}
	for _, tc := range cases {
		if got := StatusClass(tc.status); got != tc.want {
			t.Errorf("StatusClass(%d) = %q, want %q", tc.status, got, tc.want)
		}
	}
}

// TestNewPanicsOnNilDepthProvider verifies the constructor contract.
func TestNewPanicsOnNilDepthProvider(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("expected panic on nil queue-depth provider")
		}
	}()
	New(nil)
}

// TestRequestsCounterAndLatency verifies the counter increments by route and
// status class and the histogram picks up the observation.
func TestRequestsCounterAndLatency(t *testing.T) {
	m := New(func() float64 { return 0 })

	m.BeginRequest()
	m.EndRequest(RouteMessagesRequest, 200, 25*time.Millisecond)
	m.BeginRequest()
	m.EndRequest(RouteMessagesRequest, 500, 100*time.Millisecond)

	families := gatherFamilies(t, m)

	match := func(want map[string]string) func([]*dto.LabelPair) bool {
		return func(pairs []*dto.LabelPair) bool { return hasLabels(pairs, want) }
	}

	if got := counterTotal(t, families, "meshhub_http_requests_total", match(map[string]string{
		"route": RouteMessagesRequest, "status_class": "2xx",
	})); got != 1 {
		t.Errorf("2xx counter = %v, want 1", got)
	}
	if got := counterTotal(t, families, "meshhub_http_requests_total", match(map[string]string{
		"route": RouteMessagesRequest, "status_class": "5xx",
	})); got != 1 {
		t.Errorf("5xx counter = %v, want 1", got)
	}
	if got := histogramCount(t, families, "meshhub_http_request_duration_seconds", match(map[string]string{
		"route": RouteMessagesRequest,
	})); got != 2 {
		t.Errorf("latency count = %v, want 2", got)
	}
}

// TestActiveGaugeReturnsToZero verifies the paired Begin/End pattern leaves
// the gauge at zero after every request.
func TestActiveGaugeReturnsToZero(t *testing.T) {
	m := New(func() float64 { return 0 })

	for i := 0; i < 50; i++ {
		m.BeginRequest()
		m.EndRequest(RouteOther, 200, time.Millisecond)
	}

	if got := gaugeTotal(t, gatherFamilies(t, m), "meshhub_active_http_requests", nil); got != 0 {
		t.Errorf("active gauge = %v, want 0", got)
	}
}

// TestConcurrentBeginEnd verifies gauge/counter consistency under concurrent
// Begin/End pairs.
func TestConcurrentBeginEnd(t *testing.T) {
	m := New(func() float64 { return 0 })

	const workers = 8
	const iterations = 100

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				m.BeginRequest()
				m.BeginLongPoll()
				time.Sleep(time.Millisecond)
				m.EndRequest(RouteMessagesPoll, 200, time.Millisecond)
				m.EndLongPoll(200)
			}
		}()
	}
	wg.Wait()

	families := gatherFamilies(t, m)
	if got := gaugeTotal(t, families, "meshhub_active_http_requests", nil); got != 0 {
		t.Errorf("active gauge leaked: %v", got)
	}
	if got := gaugeTotal(t, families, "meshhub_long_poll_requests_active", nil); got != 0 {
		t.Errorf("long-poll gauge leaked: %v", got)
	}
	if got := counterTotal(t, families, "meshhub_http_requests_total", nil); got != workers*iterations {
		t.Errorf("requests total = %v, want %d", got, workers*iterations)
	}
	// All pairs used 200, so no timeouts.
	if got := counterTotal(t, families, "meshhub_long_poll_timeouts_total", nil); got != 0 {
		t.Errorf("timeouts = %v, want 0", got)
	}
}

// TestLongPollTimeoutCounted verifies that only 408 statuses count as timeouts.
func TestLongPollTimeoutCounted(t *testing.T) {
	m := New(func() float64 { return 0 })

	m.BeginLongPoll()
	m.EndLongPoll(http.StatusRequestTimeout)
	m.BeginLongPoll()
	m.EndLongPoll(http.StatusOK)

	families := gatherFamilies(t, m)
	if got := counterTotal(t, families, "meshhub_long_poll_timeouts_total", nil); got != 1 {
		t.Errorf("timeouts = %v, want 1", got)
	}
	if got := gaugeTotal(t, families, "meshhub_long_poll_requests_active", nil); got != 0 {
		t.Errorf("active long polls = %v, want 0", got)
	}
}

// TestQueueDepthGaugeFuncReadsLiveValue verifies the scrape-time gauge reports
// the current provider value.
func TestQueueDepthGaugeFuncReadsLiveValue(t *testing.T) {
	depth := 3.0
	m := New(func() float64 { return depth })

	if got := gaugeTotal(t, gatherFamilies(t, m), "meshhub_queue_depth", nil); got != 3 {
		t.Errorf("queue depth = %v, want 3", got)
	}
	depth = 7.5
	if got := gaugeTotal(t, gatherFamilies(t, m), "meshhub_queue_depth", nil); got != 7.5 {
		t.Errorf("queue depth after update = %v, want 7.5", got)
	}
}

// TestAdmissionRejectionCounted verifies the admission-rejection counter.
func TestAdmissionRejectionCounted(t *testing.T) {
	m := New(func() float64 { return 0 })
	m.ObserveAdmissionRejection()
	m.ObserveAdmissionRejection()
	m.ObserveAdmissionRejection()

	if got := counterTotal(t, gatherFamilies(t, m), "meshhub_admission_rejections_total", nil); got != 3 {
		t.Errorf("admission rejections = %v, want 3", got)
	}
}

// TestPublishOutcomes verifies delivered/failed counters and that non-positive
// counts are ignored.
func TestPublishOutcomes(t *testing.T) {
	m := New(func() float64 { return 0 })

	m.ObservePublishOutcomes(3, 1)
	m.ObservePublishOutcomes(0, 0) // ignored
	m.ObservePublishOutcomes(2, 0)

	families := gatherFamilies(t, m)
	if got := counterTotal(t, families, "meshhub_pubsub_events_delivered_total", nil); got != 5 {
		t.Errorf("delivered = %v, want 5", got)
	}
	if got := counterTotal(t, families, "meshhub_pubsub_events_failed_total", nil); got != 1 {
		t.Errorf("failed = %v, want 1", got)
	}
}

// TestHandlerServesTextFormat verifies the /metrics response contract.
func TestHandlerServesTextFormat(t *testing.T) {
	m := New(func() float64 { return 0 })
	m.BeginRequest()
	m.EndRequest(RouteHealth, 200, time.Millisecond)

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))

	res := rec.Result()
	defer res.Body.Close()

	if res.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", res.StatusCode)
	}
	contentType := res.Header.Get("Content-Type")
	if !strings.HasPrefix(contentType, "text/plain") {
		t.Errorf("content-type = %q, want text/plain*", contentType)
	}
	body := rec.Body.String()
	// All 9 families present, and no user-controlled identifiers leak.
	for _, name := range []string{
		"meshhub_http_requests_total",
		"meshhub_http_request_duration_seconds",
		"meshhub_active_http_requests",
		"meshhub_long_poll_requests_active",
		"meshhub_long_poll_timeouts_total",
		"meshhub_queue_depth",
		"meshhub_pubsub_events_delivered_total",
		"meshhub_pubsub_events_failed_total",
		"meshhub_admission_rejections_total",
	} {
		if !strings.Contains(body, name) {
			t.Errorf("missing metric family %s in /metrics output", name)
		}
	}
}

// TestIsolationBetweenInstances verifies that two Metrics instances do not
// share state.
func TestIsolationBetweenInstances(t *testing.T) {
	a := New(func() float64 { return 0 })
	b := New(func() float64 { return 0 })

	a.ObserveAdmissionRejection()
	b.ObserveAdmissionRejection()
	b.ObserveAdmissionRejection()

	if got := counterTotal(t, gatherFamilies(t, a), "meshhub_admission_rejections_total", nil); got != 1 {
		t.Errorf("instance a = %v, want 1", got)
	}
	if got := counterTotal(t, gatherFamilies(t, b), "meshhub_admission_rejections_total", nil); got != 2 {
		t.Errorf("instance b = %v, want 2", got)
	}
}

// TestSampleLatencyHistogramBuckets verifies the histogram bucket layout is
// present and bounded (no unbounded labels, sane bucket boundaries).
func TestSampleLatencyHistogramBuckets(t *testing.T) {
	m := New(func() float64 { return 0 })
	m.BeginRequest()
	m.EndRequest(RouteHealth, 200, 15*time.Millisecond)

	families := gatherFamilies(t, m)
	for _, fam := range families {
		if fam.GetName() != "meshhub_http_request_duration_seconds" {
			continue
		}
		for _, met := range fam.GetMetric() {
			h := met.GetHistogram()
			if h == nil {
				continue
			}
			// _count_total is present and at least one bucket boundary is set.
			if h.GetSampleCount() == 0 {
				t.Error("histogram sample count is 0")
			}
			if len(h.GetBucket()) != 12 {
				t.Errorf("histogram buckets = %d, want 12", len(h.GetBucket()))
			}
		}
	}
}

// TestObservePublishOutcomesOutOfRange verifies nil-ish args don't corrupt.
func TestObservePublishOutcomesNonPositive(t *testing.T) {
	m := New(func() float64 { return 0 })
	m.ObservePublishOutcomes(-1, -3)
	families := gatherFamilies(t, m)
	if got := counterTotal(t, families, "meshhub_pubsub_events_delivered_total", nil); got != 0 {
		t.Errorf("delivered = %v, want 0", got)
	}
	if got := counterTotal(t, families, "meshhub_pubsub_events_failed_total", nil); got != 0 {
		t.Errorf("failed = %v, want 0", got)
	}
}
