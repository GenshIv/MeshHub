// Package logging provides structured JSON log records for MeshHub.
//
// Records are serialized exclusively through SilentJSON. Every record is a
// concrete, typed struct (no maps or interfaces), written as one JSON line
// per record through a single mutex-serialized writer. The logger is the
// only component permitted to emit log records; it is created once during
// application initialization and passed to the components that log.
//
// A single optional sink may observe the emitted records (see SetSink). The
// sink is a passive consumer of records the logger already writes — it never
// influences logging, transport behavior, or correctness, it is disabled by
// default, and it is never invoked on the logging caller's goroutine: records
// are handed off through a bounded queue that discards the oldest pending
// record when full, and that a dedicated drain goroutine forwards to the sink.
package logging

import (
	"io"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	sj "github.com/GenshIv/silentjson/v2"
)

// Level is a log severity. Ordered: Debug < Info < Warn < Error.
type Level int

// Sink is the observation surface for already-emitted records. It is invoked
// on a dedicated drain goroutine (never on the logging caller's goroutine)
// with a copy of every record the Logger actually emits — the same record
// that is serialized and written, after the timestamp and level are assigned.
// A nil sink is the default and adds no overhead beyond a single atomic load
// on the hot path.
//
// The handoff is bounded and lossy by design: the queue keeps at most
// asyncHandoffRecords pending records, and when it is full the oldest pending
// record is discarded so the newest record can be accepted — the queue
// prefers recent information over stale records. Records queued at shutdown
// may be lost before the process exits. This is not a guaranteed-delivery
// channel.
//
// A Sink must treat the record it receives as read-only. The copy is taken
// at emission time; callers must not use the record beyond the call. A panic
// in a Sink is recovered and dropped — a sink must never affect the logger,
// the caller, or the transport.
type Sink func(rec LogRecord)

const (
	// LevelDebug is reserved for future per-request detail. Not emitted today.
	LevelDebug Level = iota
	// LevelInfo is the default level: normal operational events.
	LevelInfo
	// LevelWarn is recoverable anomalies and expected warnings.
	LevelWarn
	// LevelError is operation-level failures.
	LevelError
)

// levelNames maps each valid Level to its serialized string.
var levelNames = map[Level]string{
	LevelDebug: "debug",
	LevelInfo:  "info",
	LevelWarn:  "warn",
	LevelError: "error",
}

// MaxErrorBytes is the default cap on retained error-message text.
const MaxErrorBytes = 256

// isValidLevel reports whether level is within the supported range.
func isValidLevel(level Level) bool {
	_, ok := levelNames[level]
	return ok
}

// LogRecord is the structured log entry. Concrete and typed so it can be
// serialized with a single SilentJSON registry. Timestamp is assigned by the
// Logger at emission time; the level is validated and assigned at emission
// time. All other fields are caller-supplied and are emitted only when
// non-empty (omitempty).
type LogRecord struct {
	Timestamp int64  `json:"timestamp"`
	Level     string `json:"level"`
	Event     string `json:"event"`
	Message   string `json:"message,omitempty"`
	TraceID   string `json:"trace_id,omitempty"`

	Method     string `json:"method,omitempty"`
	Path       string `json:"path,omitempty"`
	Status     int    `json:"status,omitempty"`
	DurationMs int64  `json:"duration_ms,omitempty"`
	ServiceID  string `json:"service_id,omitempty"`
	InstanceID string `json:"instance_id,omitempty"`
	RemoteAddr string `json:"remote_addr,omitempty"`
	Error      string `json:"error,omitempty"`

	// Source and Destination carry the communication origin and direction of
	// the envelope that triggered the record, when the record is produced from
	// an envelope-bearing flow (request, response, publish, poll). They are
	// semantically the transport's from/to and are preserved exactly as the
	// envelope carries them — never rewritten or corrected. Records produced
	// from non-envelope flows (health checks, lifecycle, admin) leave them
	// empty.
	Source      string `json:"source,omitempty"`
	Destination string `json:"destination,omitempty"`

	// BatchSize marks a request-path record produced from a batch call: the
	// number of envelopes multiplexed in that single HTTP call. A batch emits
	// one record per envelope — each logical exchange keeps its own
	// trace/source/destination — and every record of the call carries the
	// call's shared Status and DurationMs (individual leg latencies are not
	// measured at this layer). Zero (omitted) for every non-batch record.
	BatchSize int `json:"batch_size,omitempty"`
}

// logRecordRegistry is the single SilentJSON registry for LogRecord.
var logRecordRegistry = buildLogRecordRegistry()

func buildLogRecordRegistry() *sj.Registry {
	reg := sj.BuildRegistry(reflect.TypeOf(LogRecord{}))
	if reg.Err() != nil {
		panic("failed to build log record registry: " + reg.Err().Error())
	}
	return reg
}

// Logger serializes LogRecords via SilentJSON to a single shared writer.
// Emission — timestamp and level assignment, marshal, and write — is
// serialized through a single mutex so concurrent handlers cannot interleave
// bytes of two records or race on a shared record instance. The minimum level
// and the error-message cap are stored atomically.
type Logger struct {
	w      io.Writer
	mu     sync.Mutex
	level  atomic.Int32
	maxErr atomic.Int32
	// handoff is the bounded queue through which emitted records reach the
	// drain goroutine. It is allocated lazily on the first non-nil SetSink
	// and never reassigned afterward; reads on the hot path go through this
	// atomic cell so no mutex or state lock is taken there.
	handoff atomic.Value // stores chan LogRecord
	// sinkMu serializes SetSink and the drain goroutine's read of sink. The
	// hot path never touches it.
	sinkMu sync.Mutex
	sink   Sink
}

// asyncHandoffRecords is the maximum number of records pending in the handoff
// queue for the sink. When the queue is full the oldest pending record is
// discarded to make room for the newest one. The number is provisional and
// internal; the processor itself has its own retained-window bound.
const asyncHandoffRecords = 1024

// New creates a Logger writing to w with the given minimum level.
// An invalid level is treated as LevelInfo. A nil writer is replaced with
// io.Discard.
func New(w io.Writer, level Level) *Logger {
	if w == nil {
		w = io.Discard
	}
	if !isValidLevel(level) {
		level = LevelInfo
	}
	l := &Logger{w: w}
	l.level.Store(int32(level))
	l.maxErr.Store(int32(MaxErrorBytes))
	return l
}

// SetSink configures (or clears, with a nil argument) the observation surface.
// The sink is invoked once per emitted record — the records the Logger
// actually serializes and writes, after the timestamp and level are assigned —
// on a dedicated drain goroutine, never on the caller's goroutine. Records
// dropped below the minimum level are never delivered to the sink; records
// lost because the handoff queue was full are the oldest pending ones,
// discarded to make room for newer records. Clearing the sink stops delivery
// but does
// not tear down the queue or the drain goroutine, which lives for the
// lifetime of the Logger. SetSink is safe to call concurrently with logging;
// the call is not serialized against any particular emission.
func (l *Logger) SetSink(sink Sink) {
	l.sinkMu.Lock()
	defer l.sinkMu.Unlock()
	l.sink = sink
	if sink == nil {
		return
	}
	if l.loadHandoff() == nil {
		ch := make(chan LogRecord, asyncHandoffRecords)
		l.handoff.Store(ch)
		go l.drain(ch)
	}
}

// MaxErrorBytes returns the maximum retained error-message length in bytes.
func (l *Logger) MaxErrorBytes() int { return int(l.maxErr.Load()) }

// SetMaxErrorBytes sets the error-message size cap. Values <= 0 are ignored.
// It is safe to call concurrently with SanitizeError and MaxErrorBytes.
func (l *Logger) SetMaxErrorBytes(n int) {
	if n > 0 {
		l.maxErr.Store(int32(n))
	}
}

// Level reports the current minimum level.
func (l *Logger) Level() Level {
	return Level(l.level.Load())
}

// SetLevel sets the minimum level. Values outside the supported range are
// ignored (the previous level is retained).
func (l *Logger) SetLevel(level Level) {
	if !isValidLevel(level) {
		return
	}
	l.level.Store(int32(level))
}

// SanitizeError applies the safe error-message policy: stack frames and
// file:line references are removed, and the result is capped at the
// configured size. Callers must never pass credential material, tokens, or
// payloads; this function does not attempt to redact secret values.
func (l *Logger) SanitizeError(msg string) string {
	if msg == "" {
		return ""
	}
	lines := strings.Split(msg, "\n")
	kept := make([]string, 0, len(lines))
	for _, line := range lines {
		if strings.HasPrefix(line, "goroutine ") {
			break
		}
		if strings.Contains(line, ".go:") && strings.Contains(line, "(") {
			continue
		}
		kept = append(kept, line)
	}
	out := strings.Join(kept, "\n")
	out = strings.TrimSpace(out)
	maxErr := int(l.maxErr.Load())
	if len(out) > maxErr {
		out = out[:maxErr]
	}
	return out
}

// Record builds a fresh record with the event identifier set. Timestamp and
// level are intentionally left to the Logger, which assigns and validates them
// at emission time. The level argument is accepted for API symmetry but is not
// stored — the logger validates and assigns the real level when the record is
// emitted via Debug/Info/Warn/Error or Log.
func Record(_ Level, event string) *LogRecord {
	return &LogRecord{Event: event}
}

// Log emits one record. The timestamp and level are assigned and validated at
// emission time; the record is dropped if its level is below the current
// minimum. An invalid level causes the record to be dropped and replaced with
// a safe fallback record — the bogus level is never emitted.
//
// A record may be shared by concurrent callers: emissions are serialized, so
// sharing is safe against the logger. Callers must not mutate a record while
// it may be visible to the logger (i.e. while any other goroutine may emit it).
func (l *Logger) Log(level Level, rec *LogRecord) {
	if rec == nil {
		return
	}
	if !isValidLevel(level) {
		l.emit(LevelError, &LogRecord{
			Event:   "logging.invalid_level",
			Message: "invalid log level; record dropped",
		})
		return
	}
	if int(level) < int(l.Level()) {
		return
	}
	l.emit(level, rec)
}

// Debug emits a record at debug level.
func (l *Logger) Debug(rec *LogRecord) { l.Log(LevelDebug, rec) }

// Info emits a record at info level.
func (l *Logger) Info(rec *LogRecord) { l.Log(LevelInfo, rec) }

// Warn emits a record at warn level.
func (l *Logger) Warn(rec *LogRecord) { l.Log(LevelWarn, rec) }

// Error emits a record at error level.
func (l *Logger) Error(rec *LogRecord) { l.Log(LevelError, rec) }

// emit serializes the record and writes one line to the shared writer under
// the mutex. Timestamp and level are assigned here, at emission time, and the
// whole emission — mutation, marshal, and write — is serialized so a record
// shared across concurrent callers cannot race. After the mutex is released,
// a copy of the finalized record is handed off to the sink through a bounded
// drop-oldest queue — never synchronously, so a slow or blocked sink cannot
// delay the caller or the transport.
func (l *Logger) emit(level Level, rec *LogRecord) {
	l.mu.Lock()
	rec.Timestamp = time.Now().UnixMilli()
	rec.Level = levelNames[level]
	buf := sj.Marshal(rec, logRecordRegistry, make([]byte, 0, 512))
	buf = append(buf, '\n')
	_, _ = l.w.Write(buf)
	snapshot := *rec
	l.mu.Unlock()
	l.notifySink(snapshot)
}

// notifySink hands a copy of the emitted record to the drain goroutine. It
// never panics, never blocks the caller, and never invokes the sink on the
// caller's goroutine. The handoff queue is bounded and lossy by design: if
// the queue is full, the oldest pending record is discarded to make room for
// the newest one — the queue prefers recent information over stale records.
// The sink observes a best-effort, not guaranteed-delivery, view of the
// emitted stream.
func (l *Logger) notifySink(rec LogRecord) {
	ch := l.loadHandoff()
	if ch == nil {
		return
	}
	select {
	case ch <- rec:
		return
	default:
	}
	// The queue is full. Discard the oldest pending record to make room.
	// The drain goroutine may also be consuming concurrently, so this is
	// best effort and must never block.
	select {
	case <-ch:
	default: // the drain goroutine took the record concurrently — fine
	}
	select {
	case ch <- rec:
	default: // the freed slot was taken by another emitter — drop the newest record
	}
}

// loadHandoff reports the current handoff queue, or nil if no sink has ever
// been configured. Reads go through the atomic cell so the hot path needs no
// lock.
func (l *Logger) loadHandoff() chan LogRecord {
	v := l.handoff.Load()
	if v == nil {
		return nil
	}
	if ch, ok := v.(chan LogRecord); ok {
		return ch
	}
	return nil
}

// drain is the dedicated goroutine backing the sink handoff. It forwards
// records to the configured sink — the only place the sink is invoked. The
// queue is handed off from emit on the caller's goroutine; when it is full the
// oldest pending record is discarded by the emitter, so nothing here waits on
// the sink. A panic in the sink is recovered and dropped: the sink must never
// affect the logger, the caller, or the transport. The goroutine lives for the
// lifetime of the Logger and is started lazily on the first non-nil SetSink.
func (l *Logger) drain(ch <-chan LogRecord) {
	for rec := range ch {
		l.sinkMu.Lock()
		sink := l.sink
		l.sinkMu.Unlock()
		if sink == nil {
			continue
		}
		safeCall(sink, rec)
	}
}

// safeCall invokes the sink, recovering any panic so it cannot cross the drain
// goroutine.
func safeCall(sink Sink, rec LogRecord) {
	defer func() { _ = recover() }()
	sink(rec)
}
