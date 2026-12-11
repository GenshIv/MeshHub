package logging

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// waitFor polls cond until it returns true or the timeout elapses, failing the
// test with a message naming the condition. The sink is invoked asynchronously,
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

// recordingSink is a thread-safe sink that captures every record it receives.
type recordingSink struct {
	mu   sync.Mutex
	recs []LogRecord
}

func (s *recordingSink) add(rec LogRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recs = append(s.recs, rec)
}

func (s *recordingSink) all() []LogRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]LogRecord, len(s.recs))
	copy(out, s.recs)
	return out
}

func (s *recordingSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.recs)
}

// TestSinkReceivesFinalizedRecord verifies that the sink observes the same
// record that is serialized and written, after the timestamp and level are
// assigned — one call per emitted record, with no duplication.
func TestSinkReceivesFinalizedRecord(t *testing.T) {
	logger, buf := bufferLogger(LevelInfo)
	sink := &recordingSink{}
	logger.SetSink(sink.add)

	rec := Record(LevelInfo, "http.request")
	rec.Message = "sink-test"
	rec.TraceID = "trace-sink-1"
	rec.Method = "POST"
	rec.Path = "/v1/messages/request"
	logger.Info(rec)

	waitFor(t, "sink delivery", func() bool { return sink.count() == 1 })
	got := sink.all()[0]

	// The sink must see the exact record that was written: parse the buffer
	// and compare field-for-field.
	line := strings.TrimSuffix(buf.String(), "\n")
	written := parseLine(t, line)
	if got.Timestamp != written.Timestamp {
		t.Errorf("timestamp mismatch: sink got %d, writer wrote %d", got.Timestamp, written.Timestamp)
	}
	if got.Level != written.Level {
		t.Errorf("level mismatch: sink got %q, writer wrote %q", got.Level, written.Level)
	}
	if got.Event != written.Event {
		t.Errorf("event mismatch: sink got %q, writer wrote %q", got.Event, written.Event)
	}
	if got.Message != "sink-test" || got.TraceID != "trace-sink-1" ||
		got.Method != "POST" || got.Path != "/v1/messages/request" {
		t.Errorf("record mismatch: %+v", got)
	}
	if got.Timestamp == 0 {
		t.Error("sink received record with zero timestamp")
	}
}

// TestSinkDefaultDisabled verifies that a freshly created logger has no sink:
// emission works unchanged and the caller never sees an error path.
func TestSinkDefaultDisabled(t *testing.T) {
	logger, buf := bufferLogger(LevelInfo)
	logger.Info(Record(LevelInfo, "test.event"))
	if buf.Len() == 0 {
		t.Error("expected output with no sink configured")
	}
}

// TestSinkNilClears verifies that SetSink(nil) disables the surface: records
// emitted after clearing reach neither the sink nor anything else, and logging
// continues normally.
func TestSinkNilClears(t *testing.T) {
	logger, buf := bufferLogger(LevelInfo)
	sink := &recordingSink{}
	logger.SetSink(sink.add)
	logger.Info(Record(LevelInfo, "test.before"))
	waitFor(t, "sink delivery before clearing", func() bool { return sink.count() == 1 })
	logger.SetSink(nil)
	logger.Info(Record(LevelInfo, "test.after"))
	// The sink is read on the drain goroutine at dequeue time, which is
	// ordered after the SetSink(nil) above — the record cannot reach the
	// sink no matter when this check runs.
	if sink.count() != 1 {
		t.Errorf("sink must not be called after SetSink(nil), got %d", sink.count())
	}
	if buf.Len() == 0 {
		t.Error("expected output after clearing the sink")
	}
}

// TestSinkFailureDoesNotBreakLogging verifies that a sink which panics cannot
// affect logging: the record is still written and subsequent records still
// emit, and the caller never sees the panic.
func TestSinkFailureDoesNotBreakLogging(t *testing.T) {
	logger, buf := bufferLogger(LevelInfo)
	var calls int32
	logger.SetSink(func(LogRecord) {
		atomic.AddInt32(&calls, 1)
		panic("sink exploded")
	})

	logger.Info(Record(LevelInfo, "test.before"))
	logger.Error(Record(LevelError, "test.after"))
	waitFor(t, "both sink invocations", func() bool { return atomic.LoadInt32(&calls) == 2 })

	if buf.Len() == 0 {
		t.Error("expected records to be written despite sink panic")
	}
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 emitted records, got %d", len(lines))
	}
	for _, line := range lines {
		if !strings.Contains(line, `"event":"test.`) {
			t.Errorf("expected test event in line: %s", line)
		}
	}
}

// TestSinkNotCalledForDroppedRecord verifies that a record dropped below the
// minimum level is never delivered to the sink — the sink observes what the
// pipeline actually emits.
func TestSinkNotCalledForDroppedRecord(t *testing.T) {
	logger, buf := bufferLogger(LevelWarn)
	sink := &recordingSink{}
	logger.SetSink(sink.add)

	logger.Info(Record(LevelInfo, "test.dropped"))
	if sink.count() != 0 {
		t.Errorf("sink must not observe below-threshold records, got %d", sink.count())
	}
	if buf.Len() != 0 {
		t.Errorf("expected no output, got %d bytes", buf.Len())
	}

	logger.Warn(Record(LevelWarn, "test.kept"))
	waitFor(t, "sink delivery of kept record", func() bool { return sink.count() == 1 })
}

// TestSinkReceivesFallbackRecord verifies that the invalid-level fallback
// record — a real record the pipeline emits as part of its own error handling —
// is delivered to the sink exactly as the logger writes it, 1:1.
func TestSinkReceivesFallbackRecord(t *testing.T) {
	logger, _ := bufferLogger(LevelInfo)
	sink := &recordingSink{}
	logger.SetSink(sink.add)

	logger.Log(Level(99), Record(LevelInfo, "test.invalid"))

	waitFor(t, "fallback sink delivery", func() bool { return sink.count() == 1 })
	got := sink.all()[0]
	if got.Event != "logging.invalid_level" {
		t.Errorf("expected fallback event, got %q", got.Event)
	}
	if got.Level != "error" {
		t.Errorf("expected error level on fallback, got %q", got.Level)
	}
}

// TestConcurrentSinkCalls verifies race-safety between concurrent emissions and
// the sink: every emitted record is observed exactly once.
func TestConcurrentSinkCalls(t *testing.T) {
	logger, _ := bufferLogger(LevelInfo)
	sink := &recordingSink{recs: make([]LogRecord, 0, 512)}
	logger.SetSink(sink.add)

	const writers = 10
	const perWriter = 25
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWriter; j++ {
				logger.Info(Record(LevelInfo, "test.concurrent"))
			}
		}()
	}
	wg.Wait()

	waitFor(t, "concurrent sink delivery", func() bool { return sink.count() == writers*perWriter })
	for _, rec := range sink.all() {
		if rec.Event != "test.concurrent" {
			t.Errorf("unexpected event %q", rec.Event)
		}
		if rec.Timestamp == 0 || rec.Level != "info" {
			t.Errorf("record not finalized: %+v", rec)
		}
	}
}

// TestSinkReceivesRecordsNotMutated verifies the sink observes the record as it
// was marshaled — a mutable caller record cannot retroactively leak into the
// sink's copy.
func TestSinkReceivesRecordsNotMutated(t *testing.T) {
	logger, _ := bufferLogger(LevelInfo)
	sink := &recordingSink{}
	logger.SetSink(sink.add)

	rec := Record(LevelInfo, "test.snapshot")
	rec.Message = "original"
	logger.Info(rec)
	rec.Message = "mutated-after-emission" // caller-side mutation after emission

	waitFor(t, "sink delivery", func() bool { return sink.count() == 1 })
	if got := sink.all()[0]; got.Message != "original" {
		t.Errorf("sink saw mutated record: %+v", got)
	}
}

// TestSlowSinkCannotBlockLogging is the load-bearing regression test for the
// asynchronous handoff: a sink that blocks indefinitely must not delay the
// logging caller or the transport — the record is still written synchronously
// and the call returns promptly.
func TestSlowSinkCannotBlockLogging(t *testing.T) {
	logger, buf := bufferLogger(LevelInfo)
	gate := make(chan struct{})
	logger.SetSink(func(LogRecord) { <-gate })

	done := make(chan struct{})
	go func() {
		defer close(done)
		logger.Info(Record(LevelInfo, "test.after-block"))
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("logging call blocked behind a stalled sink")
	}
	if buf.Len() == 0 {
		t.Error("expected the record to be written despite the stalled sink")
	}
	close(gate) // release the drain goroutine
}

// TestSinkQueueFullDropsOldest verifies the documented drop-oldest retention
// policy of the handoff queue: when the queue is full, the oldest pending
// records are discarded so the newest records are retained — the newest record
// is never dropped while older records remain queued. The logging caller is
// never blocked, and the writer keeps every line.
func TestSinkQueueFullDropsOldest(t *testing.T) {
	logger, buf := bufferLogger(LevelInfo)
	sink := &recordingSink{}
	gate := make(chan struct{})
	logger.SetSink(func(rec LogRecord) {
		<-gate // stall the sink: the queue must remain full
		sink.add(rec)
	})

	// Emit past capacity. Each record gets a unique message.
	const n = asyncHandoffRecords + 50
	newestMsg := fmt.Sprintf("r%04d", n-1)

	// The emission loop must not block the caller no matter how stalled the sink is.
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < n; i++ {
			rec := Record(LevelInfo, "test.full")
			rec.Message = fmt.Sprintf("r%04d", i)
			logger.Info(rec)
		}
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("logging call blocked behind a stalled sink")
	}

	// The sink being stalled must not affect logging output: every record is
	// still written synchronously.
	if lines := strings.Count(buf.String(), "\n"); lines != n {
		t.Errorf("writer holds %d lines, want %d — the sink must never block the writer", lines, n)
	}

	close(gate) // release the drain goroutine and the backlog

	// The backlog must be drained FIFO and must include the newest record —
	// the key drop-oldest assertion.
	waitFor(t, "newest record delivered", func() bool {
		got := sink.all()
		return len(got) > 0 && got[len(got)-1].Message == newestMsg
	})
	got := sink.all()
	if len(got) >= n {
		t.Errorf("delivered %d records under saturation, want some loss", len(got))
	}
	if len(got) < asyncHandoffRecords {
		t.Errorf("delivered only %d records, want at least the queue bound %d", len(got), asyncHandoffRecords)
	}
	if len(got) > asyncHandoffRecords+1 {
		t.Errorf("delivered %d records, bounded by %d (queue) + 1 in flight", len(got), asyncHandoffRecords)
	}
}
