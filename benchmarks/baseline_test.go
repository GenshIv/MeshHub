package benchmarks

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"reflect"
	"testing"
	"time"
	"unsafe"

	sj "github.com/GenshIv/silentjson/v2"

	sdk "meshhub/sdk/go"
)

// stubEnvelopeRegistry is the SilentJSON registry used by the no-op stub
// server to parse requests and serialize the echoed response envelope.
var stubEnvelopeRegistry = func() *sj.Registry {
	reg := sj.BuildRegistry(reflect.TypeOf(sdk.MessageEnvelope{}))
	if reg.Err() != nil {
		panic("failed to build stub registry: " + reg.Err().Error())
	}
	return reg
}()

// startStubServer boots the calibration stub: a minimal HTTP echo server on
// a fresh loopback port. POST /v1/messages/request parses the envelope and
// answers 200 with a response envelope correlated by ParentID/TraceID and
// the payload passed through byte-for-byte. There is no registry, no
// routing, no mailbox, no pending correlation, no logging and no responder
// side — the far end of the exchange does the minimum a wire-compatible
// echo requires. Every other path answers 404.
//
// This is the "холостой" baseline for the pure MeshHub price: the same
// generator, the same SDK client and the same loopback HTTP stack run
// against it, and the difference against the real hub at the same worker
// count attributes cpu_seconds / alloc_per_s / msg_s to everything MeshHub
// adds on top of a bare HTTP echo round trip.
func startStubServer(t *testing.T) string {
	t.Helper()

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/messages/request", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		env := new(sdk.MessageEnvelope)
		if err := sj.ParseObject(body, stubEnvelopeRegistry, unsafe.Pointer(env)); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		// Minimal echo: no correlation fields at all. The SDK parses the
		// response without validation and the generator checks only the
		// payload echo, so message_id/parent_id carry nothing here.
		resp := &sdk.MessageEnvelope{
			Source:      "stub-echo",
			Destination: env.Source,
			Method:      env.Method,
			Type:        sdk.TypeResponse,
			Timestamp:   time.Now().Unix(),
			Payload:     env.Payload,
		}
		out := sj.Marshal(resp, stubEnvelopeRegistry, nil)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(out)
	})

	addr := freeAddr(t)
	srv := &http.Server{Addr: addr, Handler: mux}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("stub listen: %v", err)
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		if err := <-errCh; err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Logf("stub server exit: %v", err)
		}
	})
	return "http://" + addr
}

// TestTransport_Baseline_StubNoOp measures what the load harness itself
// costs — generator + SDK client + loopback HTTP + minimal echo — with all
// MeshHub logic removed. It mirrors the capacity ladder's individual arm
// (same worker points, same 3 s points, same generator) against the stub,
// so each real-hub arm can be differenced against its stub counterpart:
//
// <MeshHub price per message> = <real-hub cost at W> − <stub cost at W>
//
// for cpu_seconds, alloc_per_s and the inverse of msg/s. The real-hub side
// of the difference also includes the responder-side work (push handler,
// echo, response write), because the stub exchange needs no responder —
// both sides are "everything that is not the caller's own
// generate/send/verify".
// The stub must stay wire-compatible with the SDK contract (parseable
// response envelope, payload echo) or the generator would measure errors
// instead of transport cost.
func TestTransport_Baseline_StubNoOp(t *testing.T) {
	requireBenchEnv(t)

	stubURL := startStubServer(t)
	c := newClient(t, stubURL)

	workerLadder := []int{16, 32, 64, 128, 256}
	const pointDuration = 3 * time.Second

	// Warmup: one request so the first point is not charged connection setup.
	runClosedLoop(t, c, loopOpts{
		SourceService:      "svc-stub-caller",
		DestinationService: "svc-stub",
		Method:             "echo",
		Workers:            1,
		RunsPerWorker:      1,
	})

	for _, w := range workerLadder {
		label := fmt.Sprintf("stub_w%d_individual", w)
		cpuBefore := cpuSeconds()
		memBefore := readMem()
		start := time.Now()
		out := runClosedLoop(t, c, loopOpts{
			SourceService:      "svc-stub-caller",
			DestinationService: "svc-stub",
			Method:             "echo",
			Workers:            w,
			Duration:           pointDuration,
		})
		elapsed := time.Since(start)
		m := mergeOutcomes(out)

		// The stub round trip must be perfectly clean: any mismatch or error
		// means the baseline would measure failures, not transport cost.
		if m.mismatch != 0 {
			t.Errorf("%s: payload echo mismatches: %d", label, m.mismatch)
		}
		for code, n := range m.errCodes {
			t.Errorf("%s: unexpected error %s: %d", label, code, n)
		}

		logMerged(t, label, m, elapsed)
		logMemDelta(t, label, cpuBefore, cpuSeconds(), memBefore, readMem(), elapsed)
		t.Logf("BENCH|%s|msg_s=%.0f", label, float64(m.ok)/elapsed.Seconds())
	}
}
