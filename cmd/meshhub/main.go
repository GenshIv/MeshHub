package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"meshhub/internal/auth"
	"meshhub/internal/config"
	"meshhub/internal/core"
	"meshhub/internal/logging"
	"meshhub/internal/monitoring"
	"meshhub/internal/observability"
	httptransport "meshhub/internal/transport/http"
)

func main() {
	// Resolve configuration first; the logger's level depends on it, so an
	// error is reported on stderr before any logging begins. The config
	// loader never includes secrets in its errors.
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "configuration error: %v\n", err)
		os.Exit(1)
	}

	logger := logging.New(log.Writer(), cfg.LogLevel)

	// Wire the observability processor as a passive sink for the records this
	// logger emits. The handoff is asynchronous and bounded: the logger hands
	// each record to a dedicated drain goroutine and never blocks on the sink,
	// so a slow or contended processor cannot delay the logging caller or the
	// transport. Records may be lost at this boundary — when the queue is full
	// the oldest pending record is discarded to make room for the newest — it
	// is not a guaranteed-delivery channel. The sink observes the already-written
	// records; it never influences the logger or the transport. It is
	// intentionally not attached to any transport path or query surface — no
	// records are invented and no facts are added.
	processor := observability.NewProcessor(0)
	logger.SetSink(processor.Add)

	banner := logging.Record(logging.LevelInfo, "startup")
	banner.Message = "MeshHub - Microservices Communication Hub"
	logger.Info(banner)

	starting := logging.Record(logging.LevelInfo, "startup")
	starting.Message = "Starting up..."
	logger.Info(starting)

	// Create Core, forwarding the request path's in-flight capacity and
	// delivery-backstop knobs from configuration.
	coreInstance := core.NewCore(
		core.WithMaxInflightRequests(cfg.MaxInflightRequests),
		core.WithPushDeliveryTimeout(cfg.PushDeliveryTimeout),
	)

	// Start Core
	ctx, cancel := context.WithTimeout(context.Background(), cfg.StartupTimeout)
	defer cancel()

	if err := coreInstance.Start(ctx); err != nil {
		rec := logging.Record(logging.LevelError, "startup.core_start_failed")
		rec.Message = "failed to start core"
		rec.Error = logger.SanitizeError(err.Error())
		logger.Error(rec)
		os.Exit(1)
	}

	coreReady := logging.Record(logging.LevelInfo, "startup")
	coreReady.Message = "Core started and ready"
	logger.Info(coreReady)

	// Configure HTTP server
	serverCfg := httptransport.ServerConfig{
		Address:          cfg.Address,
		ReadTimeout:      cfg.ReadTimeout,
		WriteTimeout:     cfg.WriteTimeout,
		IdleTimeout:      cfg.IdleTimeout,
		ShutdownTimeout:  cfg.ShutdownTimeout,
		MaxBodySizeBytes: cfg.MaxBodySizeBytes,
		MaxBatchRequests: cfg.MaxBatchRequests,
		AuthPhase:        cfg.AuthPhase,
		// The read-only Transport Activity view (Stage 9.7) serves the
		// processor the logger already feeds. The view only reads the
		// processor's existing surface — no records are invented, no
		// transport behavior changes.
		Processor: processor,
	}

	// External token (JWT HS256) validation is enabled only when a shared
	// secret is configured. The secret is never logged. When enforcement is
	// on but no secret is configured, warn once at startup: mh_ credentials
	// remain the only accepted authentication.
	if cfg.JWTSecret != "" {
		serverCfg.JWT = auth.NewTokenValidator(cfg.JWTSecret)
		jwtEnabled := logging.Record(logging.LevelInfo, "startup")
		jwtEnabled.Message = "External token authentication enabled (JWT HS256)"
		logger.Info(jwtEnabled)
	} else {
		if cfg.AuthPhase == auth.PhaseProtected || cfg.AuthPhase == auth.PhaseFull {
			jwtDisabled := logging.Record(logging.LevelWarn, "startup.jwt_disabled")
			jwtDisabled.Message = "External tokens disabled (jwt_secret not configured); only mh_ credentials are accepted"
			logger.Warn(jwtDisabled)
		}
	}

	// Load admin secret from configuration (environment or file)
	if cfg.AdminEnabled() {
		serverCfg.Admin = &httptransport.AdminConfig{
			Secret: cfg.AdminSecret,
		}
		adminEnabled := logging.Record(logging.LevelInfo, "startup")
		adminEnabled.Message = "Admin authentication enabled"
		logger.Info(adminEnabled)
	} else {
		adminDisabled := logging.Record(logging.LevelWarn, "startup.admin_disabled")
		adminDisabled.Message = "Admin endpoints disabled (admin_secret not configured)"
		logger.Warn(adminDisabled)
	}

	// Create HTTP server
	server := httptransport.NewServer(coreInstance, serverCfg, logger)

	// Start HTTP server in goroutine
	go func() {
		if err := server.Start(); err != nil && err != http.ErrServerClosed {
			rec := logging.Record(logging.LevelError, "startup.server_failed")
			rec.Message = "HTTP server error"
			rec.Error = logger.SanitizeError(err.Error())
			logger.Error(rec)
			os.Exit(1)
		}
	}()

	listening := logging.Record(logging.LevelInfo, "startup")
	listening.Message = fmt.Sprintf("HTTP server listening on %s", serverCfg.Address)
	logger.Info(listening)

	// Process context for components that must outlive the bounded startup
	// context. Cancelled when main returns (after graceful shutdown), so
	// long-running goroutines stop with the process.
	procCtx, stopProcesses := context.WithCancel(context.Background())
	defer stopProcesses()

	// Operational monitoring (Stage 9.9) is opt-in and inert: the Monitor is
	// created only when a Sink is supplied. MeshHub ships no Sink adapter —
	// concrete recipients are a deployment choice (design §12) — so this
	// wiring point supplies none and monitoring stays disabled; MeshHub's
	// behavior is unchanged. When a deployment supplies a sink, the Monitor
	// polls the processor read-only and pushes best-effort signals to it.
	startMonitoring(procCtx, processor, logger, nil)

	// Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	sig := <-sigCh
	received := logging.Record(logging.LevelInfo, "shutdown")
	received.Message = fmt.Sprintf("Received signal: %v. Shutting down...", sig)
	logger.Info(received)

	// Graceful shutdown
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), serverCfg.ShutdownTimeout)
	defer shutdownCancel()

	if err := server.Stop(shutdownCtx); err != nil {
		rec := logging.Record(logging.LevelWarn, "shutdown")
		rec.Message = "HTTP server shutdown error"
		rec.Error = logger.SanitizeError(err.Error())
		logger.Warn(rec)
	}

	if err := coreInstance.Stop(shutdownCtx); err != nil {
		rec := logging.Record(logging.LevelWarn, "shutdown")
		rec.Message = "Core shutdown error"
		rec.Error = logger.SanitizeError(err.Error())
		logger.Warn(rec)
	}

	stopped := logging.Record(logging.LevelInfo, "shutdown")
	stopped.Message = "MeshHub stopped"
	logger.Info(stopped)
}

// startMonitoring starts operational monitoring under the process context
// when and only when a Sink is supplied. With a nil sink — this build, which
// ships no Sink adapter — it returns without creating anything: no Monitor,
// no goroutine, no log records, no behavior change. The Monitor it would
// create polls the observability processor read-only (Behavior, ByEvent,
// Window) on its own goroutine and pushes best-effort signals to the sink;
// it never influences routing, admission, or logging, and it never reacts to
// a signal itself — notification, not control.
func startMonitoring(ctx context.Context, processor *observability.Processor, logger *logging.Logger, sink monitoring.Sink) {
	if sink == nil {
		return // monitoring disabled: inert, behavior unchanged
	}
	mon, err := monitoring.NewMonitor(processor, monitoring.DefaultConfig(), sink)
	if err != nil {
		rec := logging.Record(logging.LevelError, "startup.monitoring_failed")
		rec.Message = "operational monitoring not started"
		rec.Error = logger.SanitizeError(err.Error())
		logger.Error(rec)
		return
	}
	enabled := logging.Record(logging.LevelInfo, "startup")
	enabled.Message = fmt.Sprintf("Operational monitoring enabled (evaluation interval %s)", monitoring.DefaultConfig().EvaluationInterval)
	logger.Info(enabled)
	go mon.Run(ctx)
}
