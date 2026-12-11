package messaging

import (
	"context"
	"fmt"
	"testing"
	"time"

	"meshhub/internal/registry"
	"meshhub/internal/router"
)

func BenchmarkSendRequest(b *testing.B) {
	reg := registry.NewRegistry(30 * time.Second)
	rtr := router.NewRouter(reg)
	msg := NewMessaging(rtr, 10000, reg)

	info := registry.ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "svc-a-001",
		Address:    "localhost:8081",
		Methods:    []string{"test.method"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("svc-a", "svc-a-001", time.Now())

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := &MessageEnvelope{
			MessageID:   "msg-bench-" + fmt.Sprintf("%d", i),
			TraceID:     "trace-bench",
			Source:      "client",
			Destination: "svc-a",
			Method:      "test.method",
			Type:        "request",
			Timestamp:   time.Now().Unix(),
		}

		done := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			defer cancel()
			_, err := msg.SendRequest(ctx, req)
			done <- err
		}()

		// Poll and respond immediately
		time.Sleep(1 * time.Millisecond)
		pollMsg, err := msg.PollDirect(context.Background(), "svc-a", "svc-a-001", 100*time.Millisecond)
		if err != nil {
			b.Fatalf("Failed to poll: %v", err)
		}

		resp := &MessageEnvelope{
			MessageID:   "msg-resp-bench",
			ParentID:    pollMsg.MessageID,
			TraceID:     pollMsg.TraceID,
			Source:      pollMsg.Destination,
			Destination: pollMsg.Source,
			Method:      pollMsg.Method,
			Type:        "response",
			Timestamp:   time.Now().Unix(),
		}

		msg.DeliverResponse(resp)

		select {
		case err := <-done:
			if err != nil {
				b.Errorf("SendRequest failed: %v", err)
			}
		case <-time.After(1 * time.Second):
			b.Error("Timeout waiting for SendRequest")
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
