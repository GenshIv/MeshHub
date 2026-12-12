// Command harness is the control plane of the MeshHub visualization demo.
//
// It exists only for the demonstration and changes nothing in MeshHub's
// request/response semantics. Responsibilities:
//
//   - serve the console UI (embedded static files);
//   - proxy the browser's read-only access to MeshHub endpoints, injecting
//     the admin secret server-side so the browser never sees it (the
//     observability data endpoints are fail-closed without it);
//   - manage the demo service processes: real start (a new process that
//     registers itself with MeshHub) and real stop (SIGTERM → the service
//     deregisters and exits — the architecture-provided way to take a
//     service out);
//   - issue the demo scenario's real client HTTP request to Shop.
//
// The harness adds no transport behavior: every request it triggers is an
// ordinary HTTP call, and every event it shows comes from MeshHub's own
// endpoints or the registry.
package main

import (
	"bytes"
	"context"
	"embed"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"meshhub/demo/internal/meshsvc"
)

//go:embed static
var staticFS embed.FS

// serviceSpec is one demo service: the binary the harness spawns, the
// service_id it registers as, and its fixed local port.
type serviceSpec struct {
	ID     string
	Binary string
	Port   int
}

// The demo topology. Shop is the client entry point; the other four are
// called by Shop through MeshHub. Every service is an ordinary standalone
// process that registers itself on startup.
var serviceSpecs = []serviceSpec{
	{ID: "shop", Binary: "shop", Port: 9101},
	{ID: "catalog", Binary: "catalog", Port: 9102},
	{ID: "payments", Binary: "payments", Port: 9103},
	{ID: "loyalty", Binary: "loyalty", Port: 9104},
	{ID: "partner-api", Binary: "partner", Port: 9105},
}

// defaultScenarioBody is used when the console triggers the scenario
// without an explicit order. It is a real request body Shop validates.
const defaultScenarioBody = `{"order_id":"order-demo-001","customer_id":"customer-42","product_id":"sku-coffee-01","quantity":2}`

// --- wire types for the harness's own (small) JSON surface -------------------

type serviceState struct {
	ID        string `json:"id"`
	Port      int    `json:"port"`
	State     string `json:"state"` // running | stopped
	PID       int    `json:"pid,omitempty"`
	StartedAt string `json:"started_at,omitempty"`
	LastExit  string `json:"last_exit,omitempty"`
}

type servicesResponse struct {
	Services []serviceState `json:"services"`
}

type configResponse struct {
	HubURL   string `json:"hub_url"`
	Services []serviceSpecResponse `json:"services"`
}

type serviceSpecResponse struct {
	ID   string `json:"id"`
	Port int    `json:"port"`
}

type errorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message,omitempty"`
}

// --- process management -------------------------------------------------------

type managedService struct {
	spec      serviceSpec
	cmd       *exec.Cmd
	state     string // running | stopped
	startedAt time.Time
	lastExit  string
	exited    chan struct{}
}

type harness struct {
	hubURL      string
	adminSecret string
	binDir      string

	httpClient *http.Client

	mu       sync.Mutex
	services map[string]*managedService
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	hubURL := envOr("DEMO_HUB_URL", "http://127.0.0.1:8080")
	if _, err := url.Parse(hubURL); err != nil {
		log.Fatalf("[harness] invalid DEMO_HUB_URL: %v", err)
	}
	listenAddr := envOr("DEMO_LISTEN", "127.0.0.1:7700")
	binDir := envOr("DEMO_BIN_DIR", "demo/bin")

	h := &harness{
		hubURL:      hubURL,
		adminSecret: os.Getenv("DEMO_ADMIN_SECRET"),
		binDir:      binDir,
		httpClient:  &http.Client{},
		services:    make(map[string]*managedService, len(serviceSpecs)),
	}
	for _, spec := range serviceSpecs {
		h.services[spec.ID] = &managedService{spec: spec, state: "stopped"}
	}

	// Start every demo service. A missing binary or a failed spawn is
	// reported and the demo continues without that service.
	for _, spec := range serviceSpecs {
		if err := h.startService(h.services[spec.ID]); err != nil {
			log.Printf("[harness] failed to start %s: %v", spec.ID, err)
		}
	}

	staticRoot, err := fs.Sub(staticFS, "static")
	if err != nil {
		log.Fatalf("[harness] static assets: %v", err)
	}

	// Proxy for browser access to MeshHub. Observability data endpoints are
	// admin-protected and fail-closed: the secret is injected here, on the
	// server side; the browser never receives it.
	proxyTarget, _ := url.Parse(hubURL)
	proxy := httputil.NewSingleHostReverseProxy(proxyTarget)
	director := proxy.Director
	proxy.Director = func(req *http.Request) {
		director(req)
		if strings.HasPrefix(req.URL.Path, "/v1/observability/") && req.URL.Path != "/v1/observability/ui" {
			req.Header.Set("X-Admin-Secret", h.adminSecret)
		}
	}
	proxy.ModifyResponse = func(resp *http.Response) error {
		resp.Header.Set("Cache-Control", "no-store")
		return nil
	}

	mux := http.NewServeMux()
	mux.Handle("/", http.FileServer(http.FS(staticRoot)))
	mux.HandleFunc("/api/config", h.handleConfig)
	mux.HandleFunc("/api/services", h.handleListServices)
	mux.HandleFunc("/api/services/", h.handleServiceControl)
	mux.HandleFunc("/api/scenario/run", h.handleScenarioRun)
	mux.Handle("/api/hub/", http.StripPrefix("/api/hub", proxy))

	srv := &http.Server{Addr: listenAddr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		// Stop accepting, then take every demo service down for real.
		_ = srv.Close()
		h.shutdown()
	}()

	log.Printf("[harness] demo console: http://%s", listenAddr)
	log.Printf("[harness] MeshHub:     %s", hubURL)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("[harness] server failed: %v", err)
	}
}

// startService spawns the service process. The service registers itself with
// MeshHub and starts heartbeating on its own — the harness only owns the
// process lifecycle.
func (h *harness) startService(ms *managedService) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if ms.state == "running" {
		return nil
	}
	bin := filepath.Join(h.binDir, ms.spec.Binary)
	if _, err := os.Stat(bin); err != nil {
		return fmt.Errorf("binary %s: %w", bin, err)
	}
	cmd := exec.Command(bin)
	cmd.Env = append(os.Environ(),
		"MESHUB_BASE_URL="+h.hubURL,
		"MESHUB_SERVICE_ID="+ms.spec.ID,
		"MESHUB_INSTANCE_ID="+ms.spec.ID+"-1",
		fmt.Sprintf("MESHUB_ADDRESS_ADVERTISE=http://127.0.0.1:%d", ms.spec.Port),
	)
	cmd.Stdout = os.Stderr // service logs go to the harness log stream
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	ms.cmd = cmd
	ms.state = "running"
	ms.startedAt = time.Now()
	ms.lastExit = ""
	exited := make(chan struct{})
	ms.exited = exited
	log.Printf("[harness] started %s (pid %d, port %d)", ms.spec.ID, cmd.Process.Pid, ms.spec.Port)

	go func() {
		err := cmd.Wait()
		h.mu.Lock()
		ms.state = "stopped"
		ms.cmd = nil
		if err != nil {
			ms.lastExit = err.Error()
		} else {
			ms.lastExit = "exit 0"
		}
		h.mu.Unlock()
		close(exited)
		log.Printf("[harness] %s exited (%s)", ms.spec.ID, ms.lastExit)
	}()
	return nil
}

// stopService takes a service down the real way: SIGTERM → the service
// deregisters from MeshHub (MeshHub stops routing to it) and exits. A bounded
// wait is followed by SIGKILL only if the process refuses to exit.
func (h *harness) stopService(id string) error {
	h.mu.Lock()
	ms := h.services[id]
	h.mu.Unlock()
	if ms == nil || ms.state != "running" || ms.cmd == nil || ms.cmd.Process == nil {
		return nil
	}
	exited := ms.exited
	if err := ms.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return err
	}
	select {
	case <-exited:
		return nil
	case <-time.After(12 * time.Second):
		log.Printf("[harness] %s did not exit within 12s, forcing", id)
		_ = ms.cmd.Process.Signal(syscall.SIGKILL)
		<-exited
		return nil
	}
}

// shutdown stops every running service for real on harness exit.
func (h *harness) shutdown() {
	h.mu.Lock()
	running := make([]*managedService, 0, len(h.services))
	for _, ms := range h.services {
		if ms.state == "running" && ms.cmd != nil && ms.cmd.Process != nil {
			running = append(running, ms)
		}
	}
	h.mu.Unlock()

	for _, ms := range running {
		log.Printf("[harness] stopping %s (SIGTERM)", ms.spec.ID)
		_ = ms.cmd.Process.Signal(syscall.SIGTERM)
	}
	deadline := time.Now().Add(10 * time.Second)
	for _, ms := range running {
		remaining := time.Until(deadline)
		if remaining < 0 {
			remaining = 0
		}
		select {
		case <-ms.exited:
		case <-time.After(remaining):
			log.Printf("[harness] %s did not exit in time, forcing", ms.spec.ID)
			_ = ms.cmd.Process.Signal(syscall.SIGKILL)
		}
	}
}

// --- HTTP handlers -------------------------------------------------------------

func (h *harness) handleConfig(w http.ResponseWriter, r *http.Request) {
	specs := make([]serviceSpecResponse, 0, len(serviceSpecs))
	for _, spec := range serviceSpecs {
		specs = append(specs, serviceSpecResponse{ID: spec.ID, Port: spec.Port})
	}
	writeJSON(w, http.StatusOK, configResponse{HubURL: h.hubURL, Services: specs})
}

func (h *harness) handleListServices(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w)
		return
	}
	h.mu.Lock()
	states := make([]serviceState, 0, len(serviceSpecs))
	for _, spec := range serviceSpecs {
		ms := h.services[spec.ID]
		pid := 0
		if ms.cmd != nil && ms.cmd.Process != nil {
			pid = ms.cmd.Process.Pid
		}
		states = append(states, serviceState{
			ID:        spec.ID,
			Port:      spec.Port,
			State:     ms.state,
			PID:       pid,
			StartedAt: ms.startedAt.Format(time.RFC3339),
			LastExit:  ms.lastExit,
		})
	}
	h.mu.Unlock()
	writeJSON(w, http.StatusOK, servicesResponse{Services: states})
}

// handleServiceControl serves POST /api/services/{id}/stop and /start.
// Both act on real processes — there is no status toggle anywhere.
func (h *harness) handleServiceControl(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	segments := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(segments) != 4 {
		http.NotFound(w, r)
		return
	}
	id, action := segments[2], segments[3]

	var known bool
	for _, spec := range serviceSpecs {
		if spec.ID == id {
			known = true
			break
		}
	}
	if !known {
		writeJSON(w, http.StatusNotFound, errorResponse{Error: "unknown_service", Message: id})
		return
	}

	switch action {
	case "stop":
		if err := h.stopService(id); err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "stop_failed", Message: err.Error()})
			return
		}
	case "start":
		h.mu.Lock()
		ms := h.services[id]
		h.mu.Unlock()
		if err := h.startService(ms); err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "start_failed", Message: err.Error()})
			return
		}
	default:
		writeJSON(w, http.StatusNotFound, errorResponse{Error: "unknown_action", Message: action})
		return
	}

	h.mu.Lock()
	ms := h.services[id]
	pid := 0
	if ms.cmd != nil && ms.cmd.Process != nil {
		pid = ms.cmd.Process.Pid
	}
	state := serviceState{ID: id, Port: ms.spec.Port, State: ms.state, PID: pid, StartedAt: ms.startedAt.Format(time.RFC3339), LastExit: ms.lastExit}
	h.mu.Unlock()
	writeJSON(w, http.StatusOK, state)
}

// handleScenarioRun issues the real client HTTP request to Shop. The request
// body is passed through untouched (the default demo order is used when the
// console sends none); Shop's actual response — status and body — is streamed
// back to the browser. The harness adds no transport semantics of its own.
func (h *harness) handleScenarioRun(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "read_error", Message: err.Error()})
		return
	}
	if len(bytes.TrimSpace(body)) == 0 {
		body = []byte(defaultScenarioBody)
	}

	var shopSpec serviceSpec
	for _, spec := range serviceSpecs {
		if spec.ID == "shop" {
			shopSpec = spec
		}
	}
	target := fmt.Sprintf("http://127.0.0.1:%d/orders", shopSpec.Port)

	reqCtx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "request_error", Message: err.Error()})
		return
	}
	req.Header.Set("Content-Type", "application/json")

	start := time.Now()
	resp, err := h.httpClient.Do(req)
	if err != nil {
		// Shop itself is unreachable — an honest transport failure, reported
		// as-is (MeshHub has no retry semantics to hide behind).
		writeJSON(w, http.StatusBadGateway, errorResponse{Error: "shop_unreachable", Message: err.Error()})
		return
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	durUs := time.Since(start).Microseconds()

	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	// Whole milliseconds and microseconds for the full client→Shop round trip:
	// local exchanges are faster than a millisecond, so the µs value is the
	// informative one (the ms header stays for convenience).
	w.Header().Set("X-Harness-Duration-Ms", fmt.Sprint(durUs/1000))
	w.Header().Set("X-Harness-Duration-Us", fmt.Sprint(durUs))
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(data)
}

func writeJSON[T any](w http.ResponseWriter, status int, v T) {
	data, err := meshsvc.MarshalJSON(v)
	if err != nil {
		http.Error(w, "marshal failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func methodNotAllowed(w http.ResponseWriter) {
	writeJSON(w, http.StatusMethodNotAllowed, errorResponse{Error: "method_not_allowed"})
}