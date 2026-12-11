// Package metrics provides Prometheus-style operational metric collection
// for MeshHub.
//
// Metrics are collected in-process by the HTTP transport layer and exposed on
// the /metrics endpoint (see internal/transport/http). The package is
// deliberately independent of structured logging: it reuses the HTTP layer's
// lifecycle boundaries (request start/end, handler completion) but never
// depends on log emission, and it never writes log records itself.
//
// Metric labels are restricted to short, bounded values supplied by the
// caller — never message IDs, trace IDs, workflow IDs, service/instance
// identifiers, topics, or other user-controlled values. This keeps cardinality
// bounded and the endpoint safe to scrape.
package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Bounded route labels. The HTTP middleware maps the request path onto one of
// these values before calling the methods below; the package intentionally
// has no knowledge of the concrete routes themselves.
const (
	RouteMessagesRequest  = "/v1/messages/request"
	RouteMessagesResponse = "/v1/messages/response"
	RouteMessagesPoll     = "/v1/messages/poll"
	RouteMessagesPublish  = "/v1/messages/publish"
	RouteServices         = "/v1/services"
	RouteTopics           = "/v1/topics"
	RouteAuth             = "/v1/auth/{path}"
	RouteHealth           = "/health"
	// RouteOther is the bounded fallback label for any path the middleware
	// does not recognize.
	RouteOther = "other"
)

// StatusClass returns the canonical status-class label for an HTTP status —
// "2xx", "3xx", "4xx", "5xx" — or "other" for out-of-range values.
func StatusClass(status int) string {
	switch {
	case status >= 500:
		return "5xx"
	case status >= 400:
		return "4xx"
	case status >= 300:
		return "3xx"
	case status >= 100:
		return "2xx"
	default:
		return "other"
	}
}

// Metrics is the MeshHub operational metric set. All series live in a
// dedicated private registry — nothing is registered globally, so multiple
// instances (including tests) are isolated.
//
// Lifecycle rules:
//   - BeginRequest must be paired with exactly one EndRequest for the same
//     request, from a deferred location, so the in-flight gauge stays correct
//     across completion, timeout, cancellation, and error paths.
//   - BeginLongPoll must be paired with exactly one EndLongPoll for the same
//     poll.
type Metrics struct {
	registry *prometheus.Registry

	requests     *prometheus.CounterVec
	latency      *prometheus.HistogramVec
	active       prometheus.Gauge
	longPoll     prometheus.Gauge
	pollTimeout  prometheus.Counter
	queueDepth   prometheus.GaugeFunc
	pubDelivered prometheus.Counter
	pubFailed    prometheus.Counter
	admission    prometheus.Counter
}

// New creates and registers the MeshHub metric set in a private registry.
// queueDepth is called at scrape time (not per request) and must be safe for
// concurrent collection; a nil queueDepth function is a programming error and
// panics.
func New(queueDepth func() float64) *Metrics {
	if queueDepth == nil {
		panic("metrics.New requires a non-nil queue-depth provider")
	}

	m := &Metrics{registry: prometheus.NewRegistry()}

	m.requests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "meshhub_http_requests_total",
		Help: "HTTP requests handled, by route and status class.",
	}, []string{"route", "status_class"})

	m.latency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "meshhub_http_request_duration_seconds",
		Help:    "HTTP request duration in seconds, by route.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
	}, []string{"route"})

	m.active = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "meshhub_active_http_requests",
		Help: "HTTP requests currently in flight.",
	})

	m.longPoll = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "meshhub_long_poll_requests_active",
		Help: "Long-polling requests currently waiting for a message.",
	})

	m.pollTimeout = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "meshhub_long_poll_timeouts_total",
		Help: "Long-polling requests that returned a timeout (HTTP 408).",
	})

	m.queueDepth = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "meshhub_queue_depth",
		Help: "Sum of queued messages across all active instance queues.",
	}, func() float64 { return queueDepth() })

	m.pubDelivered = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "meshhub_pubsub_events_delivered_total",
		Help: "Pub/Sub subscriber-deliveries enqueued by the publish fan-out.",
	})

	m.pubFailed = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "meshhub_pubsub_events_failed_total",
		Help: "Pub/Sub subscriber-deliveries that failed to enqueue.",
	})

	m.admission = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "meshhub_admission_rejections_total",
		Help: "Requests rejected by the core admission gate (not ready).",
	})

	m.registry.MustRegister(
		m.requests,
		m.latency,
		m.active,
		m.longPoll,
		m.pollTimeout,
		m.queueDepth,
		m.pubDelivered,
		m.pubFailed,
		m.admission,
	)
	return m
}

// Handler serves the Prometheus text exposition format for the /metrics
// endpoint. The registry is private to this Metrics instance.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// BeginRequest increments the in-flight request gauge. It is called once per
// request; the paired EndRequest is recorded from a deferred location.
func (m *Metrics) BeginRequest() {
	m.active.Inc()
}

// EndRequest decrements the in-flight gauge and records the completed
// request: it increments the requests counter by route/status-class and
// observes the latency histogram. A status of 0 classifies as "other"; the
// gauge is decremented regardless.
func (m *Metrics) EndRequest(route string, status int, duration time.Duration) {
	m.active.Dec()
	m.requests.WithLabelValues(route, StatusClass(status)).Inc()
	m.latency.WithLabelValues(route).Observe(duration.Seconds())
}

// BeginLongPoll increments the active long-poll gauge. It is called once per
// long-poll request; the paired EndLongPoll is recorded from the same deferred
// location as the request pairing.
func (m *Metrics) BeginLongPoll() {
	m.longPoll.Inc()
}

// EndLongPoll decrements the active long-poll gauge. A status of 408 (timeout
// expiry) additionally increments the timeout counter; any other status
// (delivered message, cancellation, error) does not.
func (m *Metrics) EndLongPoll(status int) {
	m.longPoll.Dec()
	if status == http.StatusRequestTimeout {
		m.pollTimeout.Inc()
	}
}

// ObserveAdmissionRejection increments the admission-rejection counter. It
// is called by the HTTP layer when the core admission gate refuses a request
// (a *core.CoreError with code not_ready).
func (m *Metrics) ObserveAdmissionRejection() {
	m.admission.Inc()
}

// ObservePublishOutcomes records the per-subscriber fan-out outcome of a
// published event. delivered and failed are the queued/failed subscriber
// counts from the messaging layer — they describe the enqueue attempt, never
// an acknowledgement or delivery guarantee.
func (m *Metrics) ObservePublishOutcomes(delivered, failed int) {
	if delivered > 0 {
		m.pubDelivered.Add(float64(delivered))
	}
	if failed > 0 {
		m.pubFailed.Add(float64(failed))
	}
}
