package messaging

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"meshhub/internal/registry"
	"meshhub/internal/router"
)

// BenchmarkSendRequest measures the full synchronous push path: routing →
// capacity claim → HTTP push to a loopback responder → response parsed back.
// The responder is a minimal HTTP server that echoes an envelope, standing in
// for the SDK push handler.
func BenchmarkSendRequest(b *testing.B) {
	responder := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		req, err := ParseEnvelope(body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		resp := &MessageEnvelope{
			MessageID:   "bench-resp",
			ParentID:    req.MessageID,
			TraceID:     req.TraceID,
			Source:      req.Destination,
			Destination: req.Source,
			Method:      req.Method,
			Type:        "response",
			Timestamp:   time.Now().Unix(),
			Payload:     req.Payload,
		}
		out, err := resp.MarshalEnvelope()
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(out)
	})
	ts := httptest.NewServer(responder)
	b.Cleanup(ts.Close)

	reg := registry.NewRegistry(30 * time.Second)
	rtr := router.NewRouter(reg)
	msg := NewMessaging(rtr, 10000, reg)

	err := reg.Register(registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "svc-a-001",
		Address:    ts.URL, // push target: <address> + PushPath
		Methods:    []string{"test.method"},
	})
	if err != nil {
		b.Fatalf("register: %v", err)
	}
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())

	req := &MessageEnvelope{
		MessageID:   "msg-bench-fixed",
		TraceID:     "trace-bench",
		Source:      "client",
		Destination: "svc-a",
		Method:      "test.method",
		Type:        "request",
		Timestamp:   time.Now().Unix(),
		Payload:     []byte(`{"data":"bench"}`),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := msg.SendRequest(ctx, req)
		cancel()
		if err != nil {
			b.Fatalf("SendRequest failed: %v", err)
		}
	}
}

func BenchmarkQueueEnqueueDequeue(b *testing.B) {
	qm := NewQueueManager(10000, nil)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := &MessageEnvelope{
			MessageID:   "msg-bench-" + fmt.Sprintf("%d", i),
			TraceID:     "trace-bench",
			Source:      "client",
			Destination: "svc-a",
			Method:      "test.method",
			Type:        "request",
			Timestamp:   time.Now().Unix(),
		}

		err := qm.EnqueueMessage("svc-a", "svc-a-001", 1, msg)
		if err != nil {
			b.Fatalf("Failed to enqueue: %v", err)
		}

		qm.DequeueMessage("svc-a", "svc-a-001", 1)
	}
}
