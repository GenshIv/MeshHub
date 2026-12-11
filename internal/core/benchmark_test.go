package core

import (
	"context"
	"testing"

	"meshhub/internal/messaging"
)

func BenchmarkCore_HandleIncoming(b *testing.B) {
	core := NewCore()
	ctx := context.Background()
	if err := core.Start(ctx); err != nil {
		b.Fatalf("Start failed: %v", err)
	}
	defer core.Stop(ctx)

	msg := &messaging.MessageEnvelope{
		MessageID:   "msg-bench-001",
		TraceID:     "trace-bench-001",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "calculate",
		Timestamp:   1700000000,
		Payload:     []byte(`{"x":10,"y":20}`),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = core.HandleIncoming(ctx, msg)
	}
}

func BenchmarkCore_Validation(b *testing.B) {
	core := NewCore()
	ctx := context.Background()
	if err := core.Start(ctx); err != nil {
		b.Fatalf("Start failed: %v", err)
	}
	defer core.Stop(ctx)

	// Missing message_id — should fail validation quickly
	msg := &messaging.MessageEnvelope{
		TraceID:     "trace-bench-002",
		Source:      "svc-a",
		Destination: "svc-b",
		Type:        "request",
		Method:      "calculate",
		Timestamp:   1700000000,
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = core.HandleIncoming(ctx, msg)
	}
}
