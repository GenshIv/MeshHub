package http

import (
	"net/http"
	"strings"
	"time"

	"meshhub/internal/metrics"
)

// statusWriter wraps the underlying http.ResponseWriter and captures the
// final status code. Once WriteHeader has been called the status is locked in
// (the first call wins, matching net/http semantics); Write implies 200 if
// the handler wrote a body without an explicit WriteHeader.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(p)
}

// routeLabelForPath maps the request path to a bounded route label. Exact
// matches cover the registered routes; prefix matches cover the family
// endpoints (/v1/services/{id}, /v1/topics/{id}); everything else collapses
// to metrics.RouteOther. Service IDs, instance IDs, topics and other
// user-controlled values are never embedded in the label.
func routeLabelForPath(path string) string {
	switch path {
	case "/v1/messages/request":
		return metrics.RouteMessagesRequest
	case "/v1/messages/response":
		return metrics.RouteMessagesResponse
	case "/v1/messages/poll":
		return metrics.RouteMessagesPoll
	case "/v1/messages/publish":
		return metrics.RouteMessagesPublish
	case "/health":
		return metrics.RouteHealth
	case "/health/live":
		return metrics.RouteHealth
	case "/health/ready":
		return metrics.RouteHealth
	}
	if strings.HasPrefix(path, "/v1/services") {
		return metrics.RouteServices
	}
	if strings.HasPrefix(path, "/v1/topics") {
		return metrics.RouteTopics
	}
	if strings.HasPrefix(path, "/v1/auth/") {
		return metrics.RouteAuth
	}
	return metrics.RouteOther
}

// metricsMiddleware wraps the full handler with operational metric
// collection. It is the outermost middleware so every request — including
// pre-auth rejections and the direct-write success paths — is observed. The
// /metrics endpoint is skipped entirely so collection can never be
// recursively instrumented.
func (s *Server) metricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		if path == "/metrics" {
			next.ServeHTTP(w, r)
			return
		}

		route := routeLabelForPath(path)
		start := time.Now()

		s.metrics.BeginRequest()
		isLongPoll := route == metrics.RouteMessagesPoll
		if isLongPoll {
			s.metrics.BeginLongPoll()
		}

		sw := &statusWriter{ResponseWriter: w}
		defer func() {
			status := sw.status
			if r := recover(); r != nil {
				// A panic is still recorded — the request must not vanish from
				// the metrics — but it must never be reported as a 2xx. If no
				// response was committed, classify as 5xx; a panic after a
				// committed WriteHeader keeps the committed status (the response
				// genuinely left the process). The panic is then re-raised so
				// net/http's own panic handling and connection teardown are
				// unchanged.
				if status == 0 {
					status = http.StatusInternalServerError
				}
				s.recordOutcome(route, isLongPoll, status, start)
				panic(r)
			}
			if status == 0 {
				status = http.StatusOK
			}
			s.recordOutcome(route, isLongPoll, status, start)
		}()

		next.ServeHTTP(sw, r)
	})
}

// recordOutcome decrements the in-flight gauges and records the completed
// request: the request counter by route/status-class, the latency histogram
// by route, and — for long-polling requests — the long-poll gauge plus the
// timeout counter on a 408.
func (s *Server) recordOutcome(route string, isLongPoll bool, status int, start time.Time) {
	s.metrics.EndRequest(route, status, time.Since(start))
	if isLongPoll {
		s.metrics.EndLongPoll(status)
	}
}
