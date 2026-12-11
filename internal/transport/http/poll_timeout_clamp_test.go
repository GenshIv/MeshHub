package http

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"meshhub/internal/core"
)

// newPollClampTestServer builds a minimal register+poll mux with the given
// WriteTimeout and registers one instance (registration puts it in
// StateHealthy, registry impl.go) so polls against it block on the queue.
func newPollClampTestServer(t *testing.T, coreInstance core.Core, writeTimeout time.Duration, serviceID, instanceID string) *httptest.Server {
	t.Helper()
	config := DefaultServerConfig()
	config.WriteTimeout = writeTimeout
	server := NewServer(coreInstance, config, testLogger())

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/services/register", server.handleRegister)
	mux.HandleFunc("/v1/services/heartbeat", server.handleHeartbeat)
	mux.HandleFunc("/v1/messages/poll", server.handlePollQueue)
	ts := httptest.NewServer(mux)

	regBody := `{"service_id": "` + serviceID + `", "instance_id": "` + instanceID + `"}`
	req, _ := http.NewRequest("POST", ts.URL+"/v1/services/register", strings.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		ts.Close()
		t.Fatalf("register failed: %v", err)
	}
	regResp, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK {
		ts.Close()
		t.Fatalf("register failed: status=%d err=%v", resp.StatusCode, err)
	}

	// Registration alone does not make the instance healthy: an initial
	// heartbeat (as every real client sends, and as the benchmark harness
	// does) transitions it to StateHealthy, which Poll requires.
	genMatch := generationRe.FindSubmatch(regResp)
	if genMatch == nil {
		ts.Close()
		t.Fatalf("register response has no generation: %s", regResp)
	}
	hbBody := `{"service_id": "` + serviceID + `", "instance_id": "` + instanceID +
		`", "generation": ` + string(genMatch[1]) + `}`
	req, _ = http.NewRequest("POST", ts.URL+"/v1/services/heartbeat", strings.NewReader(hbBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		ts.Close()
		t.Fatalf("heartbeat failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		ts.Close()
		t.Fatalf("heartbeat failed: status=%d", resp.StatusCode)
	}
	return ts
}

var generationRe = regexp.MustCompile(`"generation":(\d+)`)

// pollEmptyOnce issues GET /v1/messages/poll with the given timeout query
// value (empty = omit the parameter, server default applies) against an empty
// queue, and returns the status and elapsed time.
func pollEmptyOnce(t *testing.T, ts *httptest.Server, serviceID, instanceID, timeoutQuery string) (int, time.Duration) {
	t.Helper()
	url := ts.URL + "/v1/messages/poll?service_id=" + serviceID + "&instance_id=" + instanceID
	if timeoutQuery != "" {
		url += "&timeout=" + timeoutQuery
	}
	start := time.Now()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("poll request failed: %v", err)
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, time.Since(start)
}

// Audit finding T-2: a poll window >= WriteTimeout cannot deliver its 408 —
// the connection write deadline expires first, the client sees a transport
// error, and net/http idempotently retries the GET (load doubling). The
// handler now clamps the effective window to WriteTimeout - WriteTimeout/6.

func TestPollTimeout_ClampedToWriteTimeoutHeadroom(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	// WriteTimeout=2s → max window = 2s - 2s/6 ≈ 1.67s.
	ts := newPollClampTestServer(t, coreInstance, 2*time.Second, "clamp-svc", "clamp-inst")
	defer ts.Close()

	// Request a 10s window; the server must clamp to ~1.67s and deliver a
	// real 408 well before the requested window elapses.
	status, elapsed := pollEmptyOnce(t, ts, "clamp-svc", "clamp-inst", "10s")
	if status != http.StatusRequestTimeout {
		t.Fatalf("expected 408, got %d", status)
	}
	if elapsed < time.Second {
		t.Errorf("poll returned after %s; expected the clamped window (~1.67s) to elapse", elapsed)
	}
	if elapsed > 5*time.Second {
		t.Errorf("poll returned after %s; a 10s window must be clamped (max ~1.67s)", elapsed)
	}
}

func TestPollTimeout_NotClampedBelowMax(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	// WriteTimeout=2s → max window ≈ 1.67s; a 300ms window is below it and
	// must be honored as-is.
	ts := newPollClampTestServer(t, coreInstance, 2*time.Second, "clamp-svc2", "clamp-inst2")
	defer ts.Close()

	status, elapsed := pollEmptyOnce(t, ts, "clamp-svc2", "clamp-inst2", "300ms")
	if status != http.StatusRequestTimeout {
		t.Fatalf("expected 408, got %d", status)
	}
	if elapsed > 1200*time.Millisecond {
		t.Errorf("poll returned after %s; a 300ms window below the clamp max must not be extended", elapsed)
	}
	if elapsed < 200*time.Millisecond {
		t.Errorf("poll returned after %s; the 300ms window elapsed too fast", elapsed)
	}
}

func TestPollTimeout_NoClampWhenWriteTimeoutZero(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	// WriteTimeout=0 means "no write deadline": the clamp must not apply
	// (a regression that clamped to 0 would return an immediate 408).
	ts := newPollClampTestServer(t, coreInstance, 0, "clamp-svc3", "clamp-inst3")
	defer ts.Close()

	status, elapsed := pollEmptyOnce(t, ts, "clamp-svc3", "clamp-inst3", "1s")
	if status != http.StatusRequestTimeout {
		t.Fatalf("expected 408, got %d", status)
	}
	if elapsed < 700*time.Millisecond {
		t.Errorf("poll returned after %s; with WriteTimeout=0 the 1s window must run unclamped", elapsed)
	}
	if elapsed > 2500*time.Millisecond {
		t.Errorf("poll returned after %s; expected ~1s", elapsed)
	}
}

func TestPollTimeout_DefaultWindowClamped(t *testing.T) {
	coreInstance := core.NewCore()
	ctx := context.Background()
	if err := coreInstance.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer coreInstance.Stop(ctx)

	// No timeout parameter → server default (30s) → clamped to ~1.67s with
	// WriteTimeout=2s. The default path is clamped too: that is the common
	// case the boundary defect hit (default 30s == default WriteTimeout).
	ts := newPollClampTestServer(t, coreInstance, 2*time.Second, "clamp-svc4", "clamp-inst4")
	defer ts.Close()

	status, elapsed := pollEmptyOnce(t, ts, "clamp-svc4", "clamp-inst4", "")
	if status != http.StatusRequestTimeout {
		t.Fatalf("expected 408, got %d", status)
	}
	if elapsed > 5*time.Second {
		t.Errorf("poll returned after %s; the default 30s window must be clamped (max ~1.67s)", elapsed)
	}
	if elapsed < time.Second {
		t.Errorf("poll returned after %s; expected the clamped window (~1.67s) to elapse", elapsed)
	}
}
