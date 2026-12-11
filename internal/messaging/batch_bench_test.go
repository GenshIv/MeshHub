package messaging

import (
	"fmt"
	"testing"
)

// batchBenchBody builds a raw JSON array of n request envelopes, shaped like
// realistic wire traffic (payload objects, all optional fields present).
func batchBenchBody(n int) []byte {
	b := []byte("[")
	for i := 0; i < n; i++ {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, fmt.Sprintf(
			`{"message_id":"msg-bench-%d","trace_id":"trace-bench-%d","source":"svc-a","destination":"svc-b","type":"request","method":"test.method","http_method":"POST","timestamp":1700000000,"payload":{"x":%d,"items":[1,2,3]}}`,
			i, i, i)...)
	}
	return append(b, ']')
}

func BenchmarkSplitTopLevelArray_Small(b *testing.B)  { benchmarkSplit(b, 4) }
func BenchmarkSplitTopLevelArray_Medium(b *testing.B) { benchmarkSplit(b, 32) }
func BenchmarkSplitTopLevelArray_Large(b *testing.B)  { benchmarkSplit(b, 100) }

func benchmarkSplit(b *testing.B, n int) {
	raw := batchBenchBody(n)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		elements, err := SplitTopLevelArray(raw)
		if err != nil {
			b.Fatalf("SplitTopLevelArray: %v", err)
		}
		if len(elements) != n {
			b.Fatalf("got %d elements, want %d", len(elements), n)
		}
	}
}

func BenchmarkParseEnvelopeArray_Small(b *testing.B)   { benchmarkParse(b, 4) }
func BenchmarkParseEnvelopeArray_Medium(b *testing.B)  { benchmarkParse(b, 32) }
func BenchmarkParseEnvelopeArray_Large(b *testing.B)   { benchmarkParse(b, 100) }
func BenchmarkParseEnvelopeArray_XLarge(b *testing.B)  { benchmarkParse(b, 256) }
func BenchmarkParseEnvelopeArray_XXLarge(b *testing.B) { benchmarkParse(b, 1024) }

func benchmarkParse(b *testing.B, n int) {
	raw := batchBenchBody(n)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		envs, err := ParseEnvelopeArray(raw)
		if err != nil {
			b.Fatalf("ParseEnvelopeArray: %v", err)
		}
		if len(envs) != n {
			b.Fatalf("got %d envelopes, want %d", len(envs), n)
		}
	}
}

func BenchmarkMarshalEnvelopeArray_Small(b *testing.B)  { benchmarkMarshal(b, 4) }
func BenchmarkMarshalEnvelopeArray_Medium(b *testing.B) { benchmarkMarshal(b, 32) }
func BenchmarkMarshalEnvelopeArray_Large(b *testing.B)  { benchmarkMarshal(b, 100) }

func benchmarkMarshal(b *testing.B, n int) {
	envs := make([]*MessageEnvelope, 0, n)
	for i := 0; i < n; i++ {
		envs = append(envs, &MessageEnvelope{
			MessageID:   fmt.Sprintf("msg-bench-%d", i),
			TraceID:     fmt.Sprintf("trace-bench-%d", i),
			Source:      "svc-a",
			Destination: "svc-b",
			Type:        "request",
			Method:      "test.method",
			HTTPMethod:  "POST",
			Timestamp:   1700000000,
			Payload:     []byte(fmt.Sprintf(`{"x":%d,"items":[1,2,3]}`, i)),
		})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := MarshalEnvelopeArray(envs)
		if err != nil {
			b.Fatalf("MarshalEnvelopeArray: %v", err)
		}
		if len(out) == 0 {
			b.Fatal("empty marshal output")
		}
	}
}
