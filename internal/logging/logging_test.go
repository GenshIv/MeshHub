package logging

import (
	"bytes"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	sj "github.com/GenshIv/silentjson/v2"
)

// bufferLogger returns a *Logger writing to buf at the given minimum level.
func bufferLogger(level Level) (*Logger, *bytes.Buffer) {
	buf := &bytes.Buffer{}
	return New(buf, level), buf
}

// parseLine parses one emitted line back into a LogRecord.
func parseLine(t *testing.T, line string) *LogRecord {
	t.Helper()
	parsed := &LogRecord{}
	if err := sj.ParseObject([]byte(line), logRecordRegistry, unsafe.Pointer(parsed)); err != nil {
		t.Fatalf("ParseObject failed: %v\nline: %s", err, line)
	}
	return parsed
}

// TestLogRecordMarshalRoundtrip verifies that a populated LogRecord marshals
// via SilentJSON and parses back (through sj.ParseObject) with identical values.
func TestLogRecordMarshalRoundtrip(t *testing.T) {
	rec := &LogRecord{
		Timestamp:  1700000000123,
		Level:      "info",
		Event:      "http.request",
		Message:    "hello",
		TraceID:    "trace-123",
		Method:     "POST",
		Path:       "/v1/messages/request",
		Status:     200,
		DurationMs: 42,
		ServiceID:  "svc-a",
		InstanceID: "inst-a",
		RemoteAddr: "127.0.0.1:1234",
		Error:      "some error",
		BatchSize:  7,
	}

	buf := make([]byte, 0, 512)
	out := sj.Marshal(rec, logRecordRegistry, buf)

	parsed := &LogRecord{}
	if err := sj.ParseObject(out, logRecordRegistry, unsafe.Pointer(parsed)); err != nil {
		t.Fatalf("ParseObject failed: %v", err)
	}
	if *parsed != *rec {
		t.Errorf("round-trip mismatch:\n got %+v\n want %+v", *parsed, *rec)
	}
}

// TestLevelFiltering verifies that records below the minimum level are dropped
// and records at or above the minimum are emitted.
func TestLevelFiltering(t *testing.T) {
	logger, buf := bufferLogger(LevelWarn)

	logger.Debug(Record(LevelDebug, "debug.event"))
	logger.Info(Record(LevelInfo, "info.event"))
	if buf.Len() != 0 {
		t.Errorf("expected no output at warn minimum, got %d bytes: %s", buf.Len(), buf.String())
	}

	logger.Warn(Record(LevelWarn, "warn.event"))
	logger.Error(Record(LevelError, "error.event"))
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 records, got %d: %s", len(lines), buf.String())
	}
	for _, line := range lines {
		if !strings.Contains(line, `"level":"warn"`) && !strings.Contains(line, `"level":"error"`) {
			t.Errorf("unexpected line: %s", line)
		}
	}
}

// TestSetLevel verifies that changing the minimum level takes effect and that
// invalid values are ignored.
func TestSetLevel(t *testing.T) {
	logger, buf := bufferLogger(LevelInfo)

	logger.SetLevel(LevelError)
	logger.Info(Record(LevelInfo, "info.event"))
	if buf.Len() != 0 {
		t.Errorf("expected no output after SetLevel(LevelError), got %s", buf.String())
	}

	logger.SetLevel(LevelInfo)
	logger.Info(Record(LevelInfo, "info.event"))
	if buf.Len() == 0 {
		t.Errorf("expected output after SetLevel(LevelInfo)")
	}

	logger.SetLevel(Level(99))
	if logger.Level() != LevelInfo {
		t.Errorf("invalid SetLevel must be ignored, got level %d", logger.Level())
	}
}

// TestTimestampAssignedAtEmission verifies that the emitted timestamp corresponds
// to emission time, not to when the record was built.
func TestTimestampAssignedAtEmission(t *testing.T) {
	logger, buf := bufferLogger(LevelInfo)

	rec := Record(LevelInfo, "event")
	before := time.Now().UnixMilli()
	time.Sleep(5 * time.Millisecond)
	logger.Info(rec)

	parsed := parseLine(t, strings.TrimSuffix(buf.String(), "\n"))
	if parsed.Timestamp < before {
		t.Errorf("timestamp %d precedes emission time %d", parsed.Timestamp, before)
	}
	if parsed.Timestamp > time.Now().UnixMilli()+1000 {
		t.Errorf("timestamp %d is implausibly in the future", parsed.Timestamp)
	}
	if rec.Timestamp != parsed.Timestamp {
		t.Errorf("record timestamp %d differs from emitted timestamp %d", rec.Timestamp, parsed.Timestamp)
	}
}

// TestInvalidLevelFallback verifies that an invalid level never reaches the
// writer and is replaced with a safe fallback record.
func TestInvalidLevelFallback(t *testing.T) {
	logger, buf := bufferLogger(LevelInfo)

	logger.Log(Level(99), Record(Level(99), "bad.event"))
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected exactly one fallback record, got %d lines: %s", len(lines), buf.String())
	}
	if !strings.Contains(lines[0], `"level":"error"`) {
		t.Errorf("fallback record must carry error level: %s", lines[0])
	}
	if !strings.Contains(lines[0], `"event":"logging.invalid_level"`) {
		t.Errorf("fallback record must carry logging.invalid_level event: %s", lines[0])
	}
	if !strings.Contains(lines[0], `"message":"invalid log level; record dropped"`) {
		t.Errorf("fallback record must explain the drop: %s", lines[0])
	}
	if strings.Contains(lines[0], "bad.event") {
		t.Errorf("bogus event must not be emitted: %s", lines[0])
	}
}

// TestOmitEmpty verifies that a record with only the required fields emits only
// timestamp, level, and event.
func TestOmitEmpty(t *testing.T) {
	logger, buf := bufferLogger(LevelInfo)

	logger.Info(Record(LevelInfo, "test.event"))
	line := strings.TrimSuffix(buf.String(), "\n")

	for _, field := range []string{`"message"`, `"trace_id"`, `"method"`, `"path"`, `"status"`, `"duration_ms"`, `"service_id"`, `"instance_id"`, `"remote_addr"`, `"error"`} {
		if strings.Contains(line, field) {
			t.Errorf("optional field %s must be omitted: %s", field, line)
		}
	}
	if !strings.Contains(line, `"event":"test.event"`) {
		t.Errorf("required event must appear: %s", line)
	}
	if !strings.Contains(line, `"level":"info"`) {
		t.Errorf("required level must appear: %s", line)
	}
	if !strings.Contains(line, `"timestamp"`) {
		t.Errorf("required timestamp must appear: %s", line)
	}
}

// TestHostileStringEscaping verifies that nasty strings are validly escaped
// in the emitted line and parse back to their exact original value.
func TestHostileStringEscaping(t *testing.T) {
	logger, buf := bufferLogger(LevelInfo)

	hostile := "he\"llo \"\\world\nnew line\t tab \x00 nul \x1b escape é😀日本語"
	rec := Record(LevelInfo, "test.event")
	rec.Message = hostile
	logger.Info(rec)

	line := strings.TrimSuffix(buf.String(), "\n")
	// Raw control characters must never appear; they must be escaped.
	if strings.ContainsAny(line, "\t\x00\x1b\n") {
		t.Errorf("hostile string must not appear with raw control characters: %q", line)
	}

	parsed := parseLine(t, line)
	if parsed.Message != hostile {
		t.Errorf("hostile string did not round-trip:\n got %q\n want %q", parsed.Message, hostile)
	}
}

// TestConcurrentLoggingIntegrity verifies that concurrent emit calls produce
// one well-formed record per line — no interleaved bytes, no lost records.
func TestConcurrentLoggingIntegrity(t *testing.T) {
	logger, buf := bufferLogger(LevelInfo)

	const writers = 20
	const perWriter = 25

	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWriter; j++ {
				rec := Record(LevelInfo, "test.concurrent")
				rec.Message = strings.Repeat("x", 10)
				rec.TraceID = "trace-111"
				logger.Info(rec)
			}
		}()
	}
	wg.Wait()

	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != writers*perWriter {
		t.Fatalf("expected %d records, got %d lines", writers*perWriter, len(lines))
	}
	for i, line := range lines {
		parsed := parseLine(t, line)
		if parsed.Event != "test.concurrent" {
			t.Errorf("line %d: unexpected event %s", i, parsed.Event)
		}
		if parsed.Message != strings.Repeat("x", 10) {
			t.Errorf("line %d: message corrupted: %s", i, line)
		}
	}
}

// TestSanitizeErrorStackFramesAndCap verifies the error-sanitization policy:
// stack frames are dropped and the result is capped at the configured size.
func TestSanitizeErrorStackFramesAndCap(t *testing.T) {
	logger := New(&bytes.Buffer{}, LevelInfo)

	long := strings.Repeat("a", MaxErrorBytes+500)
	out := logger.SanitizeError(long)
	if len(out) > MaxErrorBytes {
		t.Errorf("sanitized error exceeds cap: %d bytes", len(out))
	}

	withStack := "some error\n\ngoroutine 1 [running]:\nmain.handleRequest(0xc000)\n\t/path/to/server.go:305 (this is a frame)\nmore stuff"
	result := logger.SanitizeError(withStack)
	if strings.Contains(result, "goroutine") || strings.Contains(result, ".go:") {
		t.Errorf("sanitized error must not contain stack frames: %q", result)
	}
	if !strings.Contains(result, "some error") {
		t.Errorf("sanitized error must retain the message: %q", result)
	}
}

// TestSanitizeErrorCustomCap verifies the configurable cap is honored and that
// non-positive values are ignored.
func TestSanitizeErrorCustomCap(t *testing.T) {
	logger := New(&bytes.Buffer{}, LevelInfo)
	logger.SetMaxErrorBytes(50)
	out := logger.SanitizeError(strings.Repeat("b", 200))
	if len(out) != 50 {
		t.Errorf("expected 50-byte cap, got %d bytes", len(out))
	}
	logger.SetMaxErrorBytes(0)
	if logger.MaxErrorBytes() != 50 {
		t.Errorf("SetMaxErrorBytes(0) must be ignored, got %d", logger.MaxErrorBytes())
	}
}

// TestRecordConstruction verifies the Record helper builds a record with only
// the event set (timestamp and level left to emission time).
func TestRecordConstruction(t *testing.T) {
	rec := Record(LevelInfo, "test.event")
	if rec == nil {
		t.Fatal("Record returned nil")
	}
	if rec.Event != "test.event" {
		t.Errorf("event not set: %q", rec.Event)
	}
	if rec.Timestamp != 0 || rec.Level != "" {
		t.Errorf("Record must leave timestamp and level to the logger: %+v", rec)
	}
}

// TestConcurrentLevelRead verifies the atomic level read under concurrent access.
func TestConcurrentLevelRead(t *testing.T) {
	logger := New(&bytes.Buffer{}, LevelInfo)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				l := logger.Level()
				if l < LevelDebug || l > LevelError {
					t.Errorf("invalid level observed: %d", l)
				}
			}
		}()
	}
	wg.Wait()
}

// TestConcurrentSameRecordEmission verifies that concurrent calls to Info on the
// SAME record instance produce one well-formed record per call — no lost records,
// no interleaved bytes, no corrupt output — under -race.
func TestConcurrentSameRecordEmission(t *testing.T) {
	logger, buf := bufferLogger(LevelInfo)

	const writers = 12
	const iterations = 40

	shared := Record(LevelInfo, "test.shared_record")
	before := time.Now().UnixMilli()

	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				logger.Info(shared)
			}
		}()
	}
	wg.Wait()

	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != writers*iterations {
		t.Fatalf("expected %d records, got %d lines", writers*iterations, len(lines))
	}
	for i, line := range lines {
		parsed := parseLine(t, line)
		if parsed.Event != "test.shared_record" {
			t.Errorf("line %d: unexpected event %s", i, parsed.Event)
		}
		if parsed.Level != "info" {
			t.Errorf("line %d: unexpected level %s", i, parsed.Level)
		}
		if parsed.Timestamp < before {
			t.Errorf("line %d: timestamp %d precedes emission window %d", i, parsed.Timestamp, before)
		}
	}
}

// TestConcurrentMaxErrorBytes verifies that concurrent cap updates and
// sanitization/read calls are race-free (under -race) and preserve the
// invariants: the cap is always positive and retained output is always within
// the configured range (at most the maximum applied cap).
func TestConcurrentMaxErrorBytes(t *testing.T) {
	logger := New(&bytes.Buffer{}, LevelInfo)

	const workers = 8
	const iterations = 200

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				switch i % 4 {
				case 0:
					logger.SetMaxErrorBytes(1 + (i*17+j)%512)
				case 1:
					out := logger.SanitizeError(strings.Repeat("a", 8192))
					if len(out) > 512 {
						t.Errorf("sanitized error exceeds any reachable cap: %d bytes", len(out))
					}
				case 2:
					if n := logger.MaxErrorBytes(); n <= 0 {
						t.Errorf("MaxErrorBytes() returned non-positive value %d", n)
					}
				case 3:
					logger.SanitizeError("short message")
				}
			}
		}(i)
	}
	wg.Wait()
}
