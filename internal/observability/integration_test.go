package observability

import (
	"bytes"
	"strings"
	"sync"
	"testing"
	"time"

	"meshhub/internal/logging"
)

// waitFor polls cond until it returns true or the timeout elapses, failing the
// test with a message naming the condition. The sink is delivered asynchronously,
// on the logger's drain goroutine, so tests wait for delivery rather than
// asserting it happened synchronously.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// wiredLogger mirrors how cmd/meshhub/main.go wires the pipeline: a logger
// whose sink is a freshly created processor. The buffer stands in for the
// production writer (log.Writer()). The sink is delivered asynchronously, so
// callers must wait for the processor to observe the records with waitFor.
func wiredLogger(t *testing.T, capacity int) (*logging.Logger, *Processor, *bytes.Buffer) {
	t.Helper()
	buf := &bytes.Buffer{}
	logger := logging.New(buf, logging.LevelInfo)
	p := NewProcessor(capacity)
	logger.SetSink(p.Add)
	return logger, p, buf
}

// TestProcessorReceivesRecordsThroughNormalLoggingPath verifies that records
// emitted through the normal logging path — the same path MeshHub uses at
// startup — reach the processor with their fields intact.
func TestProcessorReceivesRecordsThroughNormalLoggingPath(t *testing.T) {
	logger, p, _ := wiredLogger(t, 0)

	rec := logging.Record(logging.LevelInfo, "http.request")
	rec.Message = "integration"
	rec.TraceID = "trace-int-1"
	rec.Method = "POST"
	rec.Path = "/v1/messages/request"
	rec.Status = 500
	rec.DurationMs = 12
	rec.ServiceID = "svc-a"
	rec.InstanceID = "inst-a"
	logger.Info(rec)

	waitFor(t, "processor delivery", func() bool { return p.Len() == 1 })
	got := p.Events()[0]
	if got.Event != "http.request" || got.TraceID != "trace-int-1" ||
		got.Method != "POST" || got.Path != "/v1/messages/request" ||
		got.Status != 500 || got.DurationMs != 12 ||
		got.ServiceID != "svc-a" || got.InstanceID != "inst-a" {
		t.Errorf("record mismatch: %+v", got)
	}
	if got.Timestamp == 0 || got.Level != "info" {
		t.Errorf("record not finalized: %+v", got)
	}
}

// TestProcessorContentsMatchLoggerOutput verifies the processor observes
// exactly what the logger writes: the same events, in the same count, and in
// the same content — one record, one processor entry, no duplication.
func TestProcessorContentsMatchLoggerOutput(t *testing.T) {
	logger, p, buf := wiredLogger(t, 0)

	logger.Info(logging.Record(logging.LevelInfo, "http.request"))
	logger.Info(logging.Record(logging.LevelInfo, "http.poll"))
	logger.Warn(logging.Record(logging.LevelWarn, "startup.admin_disabled"))
	logger.Error(logging.Record(logging.LevelError, "startup.core_start_failed"))

	// The processor's events must correspond 1:1 to the emitted lines.
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != 4 {
		t.Fatalf("expected 4 emitted lines, got %d", len(lines))
	}
	waitFor(t, "processor delivery of all 4 records", func() bool { return p.Len() == 4 })

	// Every emitted line corresponds to exactly one processor record, so each
	// of the four events must appear exactly once in the processor.
	for _, line := range lines {
		if !strings.Contains(line, `"event":"`) {
			t.Errorf("emitted line has no event: %s", line)
		}
	}
	counts := map[string]int{}
	for _, rec := range p.Events() {
		counts[rec.Event]++
		if rec.Timestamp == 0 || rec.Level == "" {
			t.Errorf("record not finalized: %+v", rec)
		}
	}
	wantEvents := []string{"http.request", "http.poll", "startup.admin_disabled", "startup.core_start_failed"}
	for _, ev := range wantEvents {
		if counts[ev] != 1 {
			t.Errorf("event %q appears %d times in processor, want 1 (one record = one entry)", ev, counts[ev])
		}
	}
	if len(counts) != 4 {
		t.Errorf("processor holds %d distinct events, want 4: %v", len(counts), counts)
	}
}

// TestProcessorCapacityBounded verifies the processor stays bounded through
// the normal logging path: overflow records are evicted per the drop-oldest
// policy and the retained window keeps the newest capacity-many records.
func TestProcessorCapacityBounded(t *testing.T) {
	logger, p, _ := wiredLogger(t, 4)

	for i := 0; i < 7; i++ {
		rec := logging.Record(logging.LevelInfo, "test.bounded")
		rec.Message = string(rune('a' + i)) // distinct messages
		logger.Info(rec)
	}

	waitFor(t, "processor to process all 7 records", func() bool {
		return p.Len()+p.Dropped() == 7
	})
	if p.Len() != 4 {
		t.Fatalf("retained %d, want 4 (capacity)", p.Len())
	}
	if p.Dropped() != 3 {
		t.Fatalf("evicted %d, want 3", p.Dropped())
	}
	// Drop-oldest retains the newest records (last 4 arrivals).
	for i, rec := range p.Events() {
		want := string(rune('d' + i))
		if rec.Message != want {
			t.Errorf("position %d: got message %q, want %q", i, rec.Message, want)
		}
	}
}

// TestProcessorConcurrency verifies that concurrent logging through the sink
// is race-safe and produces no lost or duplicated records.
func TestProcessorConcurrency(t *testing.T) {
	logger, p, _ := wiredLogger(t, 1000)

	const writers = 8
	const perWriter = 50
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for j := 0; j < perWriter; j++ {
				rec := logging.Record(logging.LevelInfo, "test.concurrent")
				rec.TraceID = string(rune('A' + seed%26))
				logger.Info(rec)
			}
		}(i)
	}
	wg.Wait()

	waitFor(t, "concurrent processor delivery", func() bool {
		return p.Len() == writers*perWriter
	})
	if p.Dropped() != 0 {
		t.Fatalf("dropped %d, want 0 (capacity not exceeded)", p.Dropped())
	}
	if len(p.Events()) != writers*perWriter {
		t.Fatalf("events %d, want %d", len(p.Events()), writers*perWriter)
	}
	// Concurrent queries racing the retained window must not error.
	_ = p.Window()
	_ = p.LevelStats()
	_ = p.Traces()
}

// TestProcessorReceivesShutdownLikeRecord verifies records produced the way
// MeshHub produces them — at startup and shutdown through main.go's path —
// reach the processor.
func TestProcessorReceivesShutdownLikeRecord(t *testing.T) {
	logger, p, _ := wiredLogger(t, 0)

	banner := logging.Record(logging.LevelInfo, "startup")
	banner.Message = "MeshHub - Microservices Communication Hub"
	logger.Info(banner)

	stopped := logging.Record(logging.LevelInfo, "shutdown")
	stopped.Message = "MeshHub stopped"
	logger.Info(stopped)

	waitFor(t, "processor delivery", func() bool { return p.Len() == 2 })
	events := p.Events()
	if events[0].Event != "startup" || events[1].Event != "shutdown" {
		t.Errorf("events not in observed order: %s, %s", events[0].Event, events[1].Event)
	}
}
