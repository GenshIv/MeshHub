// Package config implements centralized, validated, immutable runtime
// configuration for MeshHub.
//
// Configuration is resolved once at startup from, in decreasing precedence:
//
//  1. environment variables (MESHUB_ADDRESS, MESHHUB_ADMIN_SECRET,
//     MESHUB_AUTH_PHASE, MESHUB_LOG_LEVEL, MESHUB_JWT_SECRET,
//     MESHUB_BATCH_MAX_REQUESTS, MESHUB_MAX_INFLIGHT_REQUESTS),
//  2. a flat JSON config file (MESHUB_CONFIG pointing at the file),
//  3. the built-in defaults (Default).
//
// A missing or empty environment variable is treated as unset; an absent or
// explicitly-null file key is treated as unset and falls back to the default.
// An explicitly-empty string in the file is an error (it is more likely a
// typo than an intentional reset).
//
// The result is an immutable value: there is no mutation API and no reload.
// Secrets are never included in returned errors or in logs.
package config

import (
	"fmt"
	"net"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unsafe"

	sj "github.com/GenshIv/silentjson/v2"
	"meshhub/internal/auth"
	"meshhub/internal/logging"
)

// Environment variables consumed by Load.
const (
	// EnvConfigFile names the JSON configuration file to load (path).
	EnvConfigFile = "MESHUB_CONFIG"
	// EnvAddress overrides the listen address (e.g. ":8080").
	EnvAddress = "MESHUB_ADDRESS"
	// EnvAdminSecret overrides the administrative secret. An empty value is
	// treated as unset; admin endpoints stay disabled.
	EnvAdminSecret = "MESHHUB_ADMIN_SECRET"
	// EnvAuthPhase overrides the authentication enforcement phase.
	EnvAuthPhase = "MESHUB_AUTH_PHASE"
	// EnvLogLevel overrides the structured log level.
	EnvLogLevel = "MESHUB_LOG_LEVEL"
	// EnvJWTSecret overrides the external token (JWT HS256) shared secret.
	// An empty value is treated as unset; external tokens stay disabled.
	EnvJWTSecret = "MESHUB_JWT_SECRET"
	// EnvBatchMaxRequests overrides the maximum number of envelopes accepted
	// in one batch request (JSON array body on /v1/messages/request).
	EnvBatchMaxRequests = "MESHUB_BATCH_MAX_REQUESTS"
	// EnvMaxInflightRequests overrides the size of the request path's in-flight
	// capacity array — the structural bound on concurrent request exchanges. A
	// full array rejects new requests with capacity_exhausted (503) instead of
	// buffering them.
	EnvMaxInflightRequests = "MESHUB_MAX_INFLIGHT_REQUESTS"
)

// auth phase lookup. Lowercase values map to the enforcement phases.
var authPhaseNames = map[string]auth.AuthPhase{
	"observe":   auth.PhaseObserve,
	"protected": auth.PhaseProtected,
	"full":      auth.PhaseFull,
}

// log level lookup. Lowercase values map to the severity levels.
var logLevelNames = map[string]logging.Level{
	"debug": logging.LevelDebug,
	"info":  logging.LevelInfo,
	"warn":  logging.LevelWarn,
	"error": logging.LevelError,
}

// Config is the validated runtime configuration. It is immutable by
// convention: no setter methods exist and Load returns a fresh value that the
// process never mutates after startup.
type Config struct {
	// Address is the listen address in "host:port" form (e.g. ":8080").
	// Port 0 means an ephemeral port.
	Address string
	// ReadTimeout bounds reading of a request.
	ReadTimeout time.Duration
	// WriteTimeout bounds writing a response.
	WriteTimeout time.Duration
	// IdleTimeout bounds keep-alive idle connections.
	IdleTimeout time.Duration
	// ShutdownTimeout bounds the graceful shutdown sequence.
	ShutdownTimeout time.Duration
	// StartupTimeout bounds the core startup sequence.
	StartupTimeout time.Duration
	// MaxBodySizeBytes bounds request body size in bytes.
	MaxBodySizeBytes int64
	// MaxBatchRequests bounds the number of envelopes accepted in one batch
	// request (JSON array body on /v1/messages/request).
	MaxBatchRequests int
	// MaxInflightRequests is the size of the request path's in-flight capacity
	// array: the structural bound on concurrent request exchanges. Each in-flight
	// push occupies one slot; a full array rejects new requests with
	// capacity_exhausted (503) rather than buffering. The array size is also the
	// request path's memory bound (slots × per-message body limit).
	MaxInflightRequests int
	// PushDeliveryTimeout is the backstop on how long a single push waits for the
	// destination to complete the exchange. The sender's own context always
	// governs first (a disconnected sender cancels its push); this only bounds
	// exchanges against a destination that accepts the connection but never
	// answers.
	PushDeliveryTimeout time.Duration
	// AuthPhase is the authentication enforcement phase (observe/protected/full).
	AuthPhase auth.AuthPhase
	// AdminSecret is the administrative secret. An empty value disables the
	// admin endpoints entirely. Never logged; never included in errors.
	AdminSecret string
	// JWTSecret is the shared secret for external token (JWT HS256)
	// validation and transit. An empty value disables external tokens; only
	// mh_ hub credentials are then accepted. Never logged; never included
	// in errors.
	JWTSecret string
	// LogLevel is the minimum structured log severity.
	LogLevel logging.Level
}

// Default returns the built-in default configuration. The values are the same
// as the historical hardcoded/ServerConfig defaults (address ":8080",
// 30s/30s/120s timeouts, 15s shutdown, 10s startup, 10 MiB max body, 100 batch
// envelopes, 65536 in-flight capacity slots, 30s push delivery timeout, observe
// auth phase, info log level, admin endpoints disabled).
func Default() Config {
	return Config{
		Address:          ":8080",
		ReadTimeout:      30 * time.Second,
		WriteTimeout:     30 * time.Second,
		IdleTimeout:      120 * time.Second,
		ShutdownTimeout:  15 * time.Second,
		StartupTimeout:   10 * time.Second,
		MaxBodySizeBytes: 10 * 1024 * 1024,
		MaxBatchRequests: 100,
		// Matches messaging.DefaultInflightCapacity and
		// messaging.DefaultPushDeliveryTimeout; config owns the effective value
		// because main.go passes it through to the core at startup.
		MaxInflightRequests: 65536,
		PushDeliveryTimeout: 30 * time.Second,
		AuthPhase:           auth.PhaseObserve,
		AdminSecret:         "",
		JWTSecret:           "",
		LogLevel:            logging.LevelInfo,
	}
}

// AdminEnabled reports whether admin endpoints are enabled. An empty
// AdminSecret disables them.
func (c *Config) AdminEnabled() bool {
	return c.AdminSecret != ""
}

// fileConfig is the on-disk JSON shape. Pointer fields distinguish absent /
// null keys (nil → default) from explicitly-set keys (including explicit
// empty strings, which are validation errors).
type fileConfig struct {
	Address             *string `json:"address"`
	ReadTimeout         *string `json:"read_timeout"`
	WriteTimeout        *string `json:"write_timeout"`
	IdleTimeout         *string `json:"idle_timeout"`
	ShutdownTimeout     *string `json:"shutdown_timeout"`
	StartupTimeout      *string `json:"startup_timeout"`
	MaxBodySizeBytes    *int64  `json:"max_body_size_bytes"`
	MaxBatchRequests    *int    `json:"max_batch_requests"`
	MaxInflightRequests *int    `json:"max_inflight_requests"`
	PushDeliveryTimeout *string `json:"push_delivery_timeout"`
	AuthPhase           *string `json:"auth_phase"`
	AdminSecret         *string `json:"admin_secret"`
	JWTSecret           *string `json:"jwt_secret"`
	LogLevel            *string `json:"log_level"`
}

// knownKeys lists every accepted top-level key. Unknown keys are rejected
// with a clear error (SilentJSON would silently skip them).
func isKnownKey(key string) bool {
	switch key {
	case "address",
		"read_timeout", "write_timeout", "idle_timeout",
		"shutdown_timeout", "startup_timeout", "max_body_size_bytes",
		"max_batch_requests", "max_inflight_requests", "push_delivery_timeout",
		"auth_phase", "admin_secret", "jwt_secret", "log_level":
		return true
	}
	return false
}

// Load resolves the runtime configuration from the environment, the file
// named by MESHUB_CONFIG (if any), and the built-in defaults. Env wins over
// file wins over defaults. A missing or empty MESHUB_CONFIG is not an error;
// an unreadable, malformed, or unknown-keyed file is. The returned *Config is
// safe to keep and share across goroutines.
func Load() (*Config, error) {
	return load(os.Getenv(EnvConfigFile), os.Getenv)
}

// load is the hermetic core of Load: the file path and environment accessor
// are injected so tests can control both.
func load(filePath string, getenv func(string) string) (*Config, error) {
	if getenv == nil {
		return nil, fmt.Errorf("config: environment accessor must not be nil")
	}

	// --- file ---
	var raw fileConfig
	if filePath != "" {
		data, err := os.ReadFile(filePath)
		if err != nil {
			return nil, fmt.Errorf("cannot read config file %q: %v", filePath, err)
		}
		keys, err := topLevelKeys(data)
		if err != nil {
			return nil, fmt.Errorf("cannot parse config file %q: %v", filePath, err)
		}
		for _, key := range keys {
			if !isKnownKey(key) {
				return nil, fmt.Errorf("unknown configuration key %q in config file %q", key, filePath)
			}
		}
		reg := sj.BuildRegistry(reflect.TypeOf(fileConfig{}))
		if reg.Err() != nil {
			return nil, fmt.Errorf("config: cannot build registry: %v", reg.Err())
		}
		reg.CopyStrings = true // strings must not alias the file buffer
		if err := sj.ParseObject(data, reg, unsafe.Pointer(&raw)); err != nil {
			return nil, fmt.Errorf("cannot parse config file %q: %v", filePath, err)
		}
	}
	fileOrigin := fmt.Sprintf("config file %q", filePath)

	// --- environment overrides ---
	envAddress := getenv(EnvAddress)
	envAdminSecret := getenv(EnvAdminSecret)
	envAuthPhase := getenv(EnvAuthPhase)
	envLogLevel := getenv(EnvLogLevel)
	envJWTSecret := getenv(EnvJWTSecret)

	cfg := Default()

	// --- address (env > file > default) ---
	addrVal, addrOrigin := cfg.Address, "default"
	if raw.Address != nil {
		addrVal, addrOrigin = *raw.Address, fileOrigin
	}
	if envAddress != "" {
		addrVal, addrOrigin = envAddress, "environment variable "+EnvAddress
	}
	if addrOrigin != "default" && addrVal == "" {
		return nil, fmt.Errorf("invalid configuration: field \"address\" (%s): must not be empty", addrOrigin)
	}
	if err := validateAddress(addrVal); err != nil {
		return nil, fmt.Errorf("invalid configuration: field \"address\" (%s): %v", addrOrigin, err)
	}
	cfg.Address = addrVal

	// --- timeouts (file applies only; env does not carry durations) ---
	for _, spec := range []struct {
		name string
		val  *string
		dst  *time.Duration
	}{
		{"read_timeout", raw.ReadTimeout, &cfg.ReadTimeout},
		{"write_timeout", raw.WriteTimeout, &cfg.WriteTimeout},
		{"idle_timeout", raw.IdleTimeout, &cfg.IdleTimeout},
		{"shutdown_timeout", raw.ShutdownTimeout, &cfg.ShutdownTimeout},
		{"startup_timeout", raw.StartupTimeout, &cfg.StartupTimeout},
		{"push_delivery_timeout", raw.PushDeliveryTimeout, &cfg.PushDeliveryTimeout},
	} {
		if spec.val == nil {
			continue
		}
		parsed, err := time.ParseDuration(*spec.val)
		if err != nil {
			return nil, fmt.Errorf("invalid configuration: field %q (%s): invalid duration: %v", spec.name, fileOrigin, err)
		}
		if parsed <= 0 {
			return nil, fmt.Errorf("invalid configuration: field %q (%s): must be greater than zero, got %s", spec.name, fileOrigin, parsed)
		}
		*spec.dst = parsed
	}

	// --- max body size (file only) ---
	if raw.MaxBodySizeBytes != nil {
		if *raw.MaxBodySizeBytes <= 0 {
			return nil, fmt.Errorf("invalid configuration: field \"max_body_size_bytes\" (%s): must be greater than zero, got %d", fileOrigin, *raw.MaxBodySizeBytes)
		}
		cfg.MaxBodySizeBytes = *raw.MaxBodySizeBytes
	}

	// --- max batch requests (env > file > default) ---
	envBatchMax := getenv(EnvBatchMaxRequests)
	batchVal, batchOrigin := cfg.MaxBatchRequests, "default"
	if raw.MaxBatchRequests != nil {
		batchVal, batchOrigin = *raw.MaxBatchRequests, fileOrigin
	}
	if envBatchMax != "" {
		parsed, err := strconv.Atoi(envBatchMax)
		if err != nil {
			return nil, fmt.Errorf("invalid configuration: field \"max_batch_requests\" (environment variable %s): must be an integer, got %q", EnvBatchMaxRequests, envBatchMax)
		}
		batchVal, batchOrigin = parsed, "environment variable "+EnvBatchMaxRequests
	}
	if batchOrigin != "default" && batchVal <= 0 {
		return nil, fmt.Errorf("invalid configuration: field \"max_batch_requests\" (%s): must be greater than zero, got %d", batchOrigin, batchVal)
	}
	cfg.MaxBatchRequests = batchVal

	// --- max inflight requests (env > file > default) ---
	envMaxInflight := getenv(EnvMaxInflightRequests)
	inflightVal, inflightOrigin := cfg.MaxInflightRequests, "default"
	if raw.MaxInflightRequests != nil {
		inflightVal, inflightOrigin = *raw.MaxInflightRequests, fileOrigin
	}
	if envMaxInflight != "" {
		parsed, err := strconv.Atoi(envMaxInflight)
		if err != nil {
			return nil, fmt.Errorf("invalid configuration: field \"max_inflight_requests\" (environment variable %s): must be an integer, got %q", EnvMaxInflightRequests, envMaxInflight)
		}
		inflightVal, inflightOrigin = parsed, "environment variable "+EnvMaxInflightRequests
	}
	if inflightOrigin != "default" && inflightVal <= 0 {
		return nil, fmt.Errorf("invalid configuration: field \"max_inflight_requests\" (%s): must be greater than zero, got %d", inflightOrigin, inflightVal)
	}
	cfg.MaxInflightRequests = inflightVal

	// --- auth phase (env > file > default) ---
	phaseStr, phaseOrigin := "", "default"
	if raw.AuthPhase != nil {
		phaseStr, phaseOrigin = *raw.AuthPhase, fileOrigin
	}
	if envAuthPhase != "" {
		phaseStr, phaseOrigin = envAuthPhase, "environment variable "+EnvAuthPhase
	}
	if phaseOrigin != "default" {
		if phaseStr == "" {
			return nil, fmt.Errorf("invalid configuration: field \"auth_phase\" (%s): must not be empty", phaseOrigin)
		}
		phase, err := parseAuthPhase(phaseStr)
		if err != nil {
			return nil, fmt.Errorf("invalid configuration: field \"auth_phase\" (%s): %v", phaseOrigin, err)
		}
		cfg.AuthPhase = phase
	}

	// --- log level (env > file > default) ---
	levelStr, levelOrigin := "", "default"
	if raw.LogLevel != nil {
		levelStr, levelOrigin = *raw.LogLevel, fileOrigin
	}
	if envLogLevel != "" {
		levelStr, levelOrigin = envLogLevel, "environment variable "+EnvLogLevel
	}
	if levelOrigin != "default" {
		if levelStr == "" {
			return nil, fmt.Errorf("invalid configuration: field \"log_level\" (%s): must not be empty", levelOrigin)
		}
		level, err := parseLogLevel(levelStr)
		if err != nil {
			return nil, fmt.Errorf("invalid configuration: field \"log_level\" (%s): %v", levelOrigin, err)
		}
		cfg.LogLevel = level
	}

	// --- admin secret (env > file > default; empty is valid and disables) ---
	secret := cfg.AdminSecret
	if raw.AdminSecret != nil {
		secret = *raw.AdminSecret
	}
	if envAdminSecret != "" {
		secret = envAdminSecret
	}
	cfg.AdminSecret = secret

	// --- jwt secret (env > file > default; empty is valid and disables
	// external token validation — same empty-string rule as admin_secret) ---
	jwtSecret := cfg.JWTSecret
	if raw.JWTSecret != nil {
		jwtSecret = *raw.JWTSecret
	}
	if envJWTSecret != "" {
		jwtSecret = envJWTSecret
	}
	cfg.JWTSecret = jwtSecret

	return &cfg, nil
}

// validateAddress checks that addr is a usable listen address in "host:port"
// form. An empty host is allowed (":8080"); port 0 is allowed (ephemeral).
func validateAddress(addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("must be a valid host:port address (e.g. \":8080\"): %v", err)
	}
	if port == "" {
		return fmt.Errorf("must include a port")
	}
	n, err := strconv.Atoi(port)
	if err != nil {
		return fmt.Errorf("port must be numeric: %v", err)
	}
	if n < 0 || n > 65535 {
		return fmt.Errorf("port must be between 0 and 65535, got %d", n)
	}
	return nil
}

// parseAuthPhase maps a lowercase name to the enforcement phase.
func parseAuthPhase(s string) (auth.AuthPhase, error) {
	phase, ok := authPhaseNames[strings.ToLower(s)]
	if !ok {
		return 0, fmt.Errorf("must be one of \"observe\", \"protected\", \"full\", got %q", s)
	}
	return phase, nil
}

// parseLogLevel maps a lowercase name to the severity.
func parseLogLevel(s string) (logging.Level, error) {
	level, ok := logLevelNames[strings.ToLower(s)]
	if !ok {
		return 0, fmt.Errorf("must be one of \"debug\", \"info\", \"warn\", \"error\", got %q", s)
	}
	return level, nil
}
