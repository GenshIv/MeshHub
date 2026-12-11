package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"meshhub/internal/auth"
	"meshhub/internal/logging"
)

// envFrom builds a hermetic getenv function returning exactly the given
// values (empty strings behave as "unset", matching the loader semantics).
func envFrom(values map[string]string) func(string) string {
	return func(name string) string {
		return values[name]
	}
}

// writeFile writes contents to a temp file and returns its path.
func writeFile(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	return path
}

func TestDefaultReturnsPreservedDefaults(t *testing.T) {
	cfg := Default()
	if cfg.Address != ":8080" {
		t.Errorf("Address = %q, want :8080", cfg.Address)
	}
	if cfg.ReadTimeout != 30*time.Second {
		t.Errorf("ReadTimeout = %v, want 30s", cfg.ReadTimeout)
	}
	if cfg.WriteTimeout != 30*time.Second {
		t.Errorf("WriteTimeout = %v, want 30s", cfg.WriteTimeout)
	}
	if cfg.IdleTimeout != 120*time.Second {
		t.Errorf("IdleTimeout = %v, want 120s", cfg.IdleTimeout)
	}
	if cfg.ShutdownTimeout != 15*time.Second {
		t.Errorf("ShutdownTimeout = %v, want 15s", cfg.ShutdownTimeout)
	}
	if cfg.StartupTimeout != 10*time.Second {
		t.Errorf("StartupTimeout = %v, want 10s", cfg.StartupTimeout)
	}
	if cfg.MaxBodySizeBytes != 10*1024*1024 {
		t.Errorf("MaxBodySizeBytes = %d, want %d", cfg.MaxBodySizeBytes, 10*1024*1024)
	}
	if cfg.MaxInflightRequests != 65536 {
		t.Errorf("MaxInflightRequests = %d, want 65536", cfg.MaxInflightRequests)
	}
	if cfg.PushDeliveryTimeout != 30*time.Second {
		t.Errorf("PushDeliveryTimeout = %v, want 30s", cfg.PushDeliveryTimeout)
	}
	if cfg.AuthPhase != auth.PhaseObserve {
		t.Errorf("AuthPhase = %v, want PhaseObserve", cfg.AuthPhase)
	}
	if cfg.AdminSecret != "" {
		t.Errorf("AdminSecret = %q, want empty", cfg.AdminSecret)
	}
	if cfg.LogLevel != logging.LevelInfo {
		t.Errorf("LogLevel = %v, want LevelInfo", cfg.LogLevel)
	}
	if cfg.AdminEnabled() {
		t.Error("AdminEnabled() = true, want false by default")
	}
}

func TestLoadWithoutFileOrEnvMatchesDefault(t *testing.T) {
	cfg, err := load("", envFrom(nil))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	want := Default()
	if *cfg != want {
		t.Errorf("loaded config = %+v, want defaults %+v", *cfg, want)
	}
}

func TestFileLoadsAllValues(t *testing.T) {
	path := writeFile(t, `{
		"address": "127.0.0.1:9090",
		"read_timeout": "5s",
		"write_timeout": "10s",
		"idle_timeout": "1m30s",
		"shutdown_timeout": "20s",
		"startup_timeout": "45s",
		"max_body_size_bytes": 4194304,
		"auth_phase": "protected",
		"log_level": "warn",
		"admin_secret": "file-secret"
	}`)
	cfg, err := load(path, envFrom(nil))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Address != "127.0.0.1:9090" {
		t.Errorf("Address = %q", cfg.Address)
	}
	if cfg.ReadTimeout != 5*time.Second {
		t.Errorf("ReadTimeout = %v", cfg.ReadTimeout)
	}
	if cfg.WriteTimeout != 10*time.Second {
		t.Errorf("WriteTimeout = %v", cfg.WriteTimeout)
	}
	if cfg.IdleTimeout != 90*time.Second {
		t.Errorf("IdleTimeout = %v", cfg.IdleTimeout)
	}
	if cfg.ShutdownTimeout != 20*time.Second {
		t.Errorf("ShutdownTimeout = %v", cfg.ShutdownTimeout)
	}
	if cfg.StartupTimeout != 45*time.Second {
		t.Errorf("StartupTimeout = %v", cfg.StartupTimeout)
	}
	if cfg.MaxBodySizeBytes != 4194304 {
		t.Errorf("MaxBodySizeBytes = %d", cfg.MaxBodySizeBytes)
	}
	if cfg.AuthPhase != auth.PhaseProtected {
		t.Errorf("AuthPhase = %v, want protected", cfg.AuthPhase)
	}
	if cfg.LogLevel != logging.LevelWarn {
		t.Errorf("LogLevel = %v, want warn", cfg.LogLevel)
	}
	if cfg.AdminSecret != "file-secret" {
		t.Errorf("AdminSecret = %q", cfg.AdminSecret)
	}
	if !cfg.AdminEnabled() {
		t.Error("AdminEnabled() = false, want true")
	}
}

func TestFileOverridesDefaultsOnlyForPresentKeys(t *testing.T) {
	path := writeFile(t, `{"address": ":1234", "read_timeout": "7s"}`)
	cfg, err := load(path, envFrom(nil))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Address != ":1234" {
		t.Errorf("Address = %q", cfg.Address)
	}
	if cfg.ReadTimeout != 7*time.Second {
		t.Errorf("ReadTimeout = %v", cfg.ReadTimeout)
	}
	// Everything else must remain at the default.
	if cfg.WriteTimeout != 30*time.Second || cfg.IdleTimeout != 120*time.Second ||
		cfg.ShutdownTimeout != 15*time.Second || cfg.StartupTimeout != 10*time.Second {
		t.Errorf("timeouts = read %v, write %v, idle %v, shutdown %v, startup %v",
			cfg.ReadTimeout, cfg.WriteTimeout, cfg.IdleTimeout, cfg.ShutdownTimeout, cfg.StartupTimeout)
	}
	if cfg.MaxBodySizeBytes != 10*1024*1024 {
		t.Errorf("MaxBodySizeBytes = %d", cfg.MaxBodySizeBytes)
	}
	if cfg.AuthPhase != auth.PhaseObserve || cfg.LogLevel != logging.LevelInfo {
		t.Errorf("phase/level = %v/%v", cfg.AuthPhase, cfg.LogLevel)
	}
	if cfg.AdminEnabled() {
		t.Error("AdminEnabled() = true, want false")
	}
}

func TestEnvOverridesDefaults(t *testing.T) {
	cfg, err := load("", envFrom(map[string]string{
		EnvAddress:     ":9090",
		EnvAdminSecret: "env-secret",
		EnvAuthPhase:   "full",
		EnvLogLevel:    "error",
	}))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Address != ":9090" {
		t.Errorf("Address = %q", cfg.Address)
	}
	if cfg.AdminSecret != "env-secret" {
		t.Errorf("AdminSecret = %q", cfg.AdminSecret)
	}
	if cfg.AuthPhase != auth.PhaseFull {
		t.Errorf("AuthPhase = %v, want full", cfg.AuthPhase)
	}
	if cfg.LogLevel != logging.LevelError {
		t.Errorf("LogLevel = %v, want error", cfg.LogLevel)
	}
	if !cfg.AdminEnabled() {
		t.Error("AdminEnabled() = false, want true")
	}
}

func TestFileWinsOverDefaultsButEnvWinsOverFile(t *testing.T) {
	path := writeFile(t, `{
		"address": ":1111",
		"read_timeout": "5s",
		"auth_phase": "protected",
		"log_level": "info",
		"admin_secret": "file-secret"
	}`)
	cfg, err := load(path, envFrom(map[string]string{
		EnvAddress:     ":2222",
		EnvAuthPhase:   "full",
		EnvAdminSecret: "env-secret",
	}))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Address != ":2222" {
		t.Errorf("Address = %q, want env override :2222", cfg.Address)
	}
	if cfg.ReadTimeout != 5*time.Second {
		t.Errorf("ReadTimeout = %v, want file value 5s", cfg.ReadTimeout)
	}
	if cfg.AuthPhase != auth.PhaseFull {
		t.Errorf("AuthPhase = %v, want env override full", cfg.AuthPhase)
	}
	if cfg.LogLevel != logging.LevelInfo {
		t.Errorf("LogLevel = %v, want file value info", cfg.LogLevel)
	}
	if cfg.AdminSecret != "env-secret" {
		t.Errorf("AdminSecret = %q, want env override env-secret", cfg.AdminSecret)
	}
}

func TestFileOnlyEnvDefaultsStillApplied(t *testing.T) {
	path := writeFile(t, `{"read_timeout": "3s"}`)
	cfg, err := load(path, envFrom(map[string]string{
		EnvLogLevel: "debug",
	}))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.ReadTimeout != 3*time.Second {
		t.Errorf("ReadTimeout = %v", cfg.ReadTimeout)
	}
	if cfg.LogLevel != logging.LevelDebug {
		t.Errorf("LogLevel = %v, want env override debug", cfg.LogLevel)
	}
	if cfg.Address != ":8080" {
		t.Errorf("Address = %q, want default", cfg.Address)
	}
}

// --- invalid values ---

func TestInvalidAddressRejected(t *testing.T) {
	for _, addr := range []string{"not-an-address", ":abc", ":0x10000", ":65536", "host:port", "127.0.0.1"} {
		_, err := load("", envFrom(map[string]string{EnvAddress: addr}))
		if err == nil {
			t.Errorf("addr %q: expected error, got none", addr)
			continue
		}
		if !strings.Contains(err.Error(), "address") {
			t.Errorf("addr %q: error %q does not name the field", addr, err.Error())
		}
	}
}

func TestEmptyAddressRejected(t *testing.T) {
	_, err := load("", envFrom(map[string]string{EnvAddress: ""}))
	// Empty env is treated as unset, not as an error.
	if err != nil {
		t.Errorf("empty env address: unexpected error: %v", err)
	}
	path := writeFile(t, `{"address": ""}`)
	if _, err := load(path, envFrom(nil)); err == nil {
		t.Error("explicit empty address in file: expected error, got none")
	} else if !strings.Contains(err.Error(), "address") {
		t.Errorf("error %q does not name the field", err.Error())
	}
}

func TestInvalidTimeoutRejected(t *testing.T) {
	for _, content := range []string{
		`{"read_timeout": "not-a-duration"}`,
		`{"read_timeout": "0s"}`,
		`{"read_timeout": "-1s"}`,
		`{"shutdown_timeout": "0"}`,
		`{"startup_timeout": ""}`,
	} {
		path := writeFile(t, content)
		if _, err := load(path, envFrom(nil)); err == nil {
			t.Errorf("content %s: expected error, got none", content)
		} else if !strings.Contains(err.Error(), "timeout") {
			t.Errorf("content %s: error %q does not name the field", content, err.Error())
		}
	}
}

func TestInvalidMaxBodySizeRejected(t *testing.T) {
	for _, content := range []string{
		`{"max_body_size_bytes": 0}`,
		`{"max_body_size_bytes": -1}`,
	} {
		path := writeFile(t, content)
		if _, err := load(path, envFrom(nil)); err == nil {
			t.Errorf("content %s: expected error, got none", content)
		} else if !strings.Contains(err.Error(), "max_body_size_bytes") {
			t.Errorf("content %s: error %q does not name the field", content, err.Error())
		}
	}
}

// TestMaxInflightRequestsFromEnv verifies MESHUB_MAX_INFLIGHT_REQUESTS is
// honored, and wins over a file value when both are set.
func TestMaxInflightRequestsFromEnv(t *testing.T) {
	cfg, err := load("", envFrom(map[string]string{
		EnvMaxInflightRequests: "2048",
	}))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.MaxInflightRequests != 2048 {
		t.Errorf("MaxInflightRequests = %d, want 2048", cfg.MaxInflightRequests)
	}

	path := writeFile(t, `{"max_inflight_requests": 512}`)
	cfg, err = load(path, envFrom(map[string]string{
		EnvMaxInflightRequests: "1024",
	}))
	if err != nil {
		t.Fatalf("load with file: %v", err)
	}
	if cfg.MaxInflightRequests != 1024 {
		t.Errorf("MaxInflightRequests = %d, want 1024 (env wins over file)", cfg.MaxInflightRequests)
	}
}

// TestRequestPathKnobsFromFile verifies the file-only push_delivery_timeout and
// the file form of max_inflight_requests.
func TestRequestPathKnobsFromFile(t *testing.T) {
	path := writeFile(t, `{"max_inflight_requests": 512, "push_delivery_timeout": "5s"}`)
	cfg, err := load(path, envFrom(nil))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.MaxInflightRequests != 512 {
		t.Errorf("MaxInflightRequests = %d, want 512", cfg.MaxInflightRequests)
	}
	if cfg.PushDeliveryTimeout != 5*time.Second {
		t.Errorf("PushDeliveryTimeout = %v, want 5s", cfg.PushDeliveryTimeout)
	}
}

// TestInvalidRequestPathKnobsRejected verifies non-positive or malformed values
// for the new knobs are rejected with errors naming the offending field.
func TestInvalidRequestPathKnobsRejected(t *testing.T) {
	cases := []struct {
		content string
		field   string
	}{
		{`{"max_inflight_requests": 0}`, "max_inflight_requests"},
		{`{"max_inflight_requests": -1}`, "max_inflight_requests"},
		{`{"push_delivery_timeout": "0s"}`, "push_delivery_timeout"},
		{`{"push_delivery_timeout": "-5s"}`, "push_delivery_timeout"},
		{`{"push_delivery_timeout": "not-a-duration"}`, "push_delivery_timeout"},
	}
	for _, tc := range cases {
		path := writeFile(t, tc.content)
		if _, err := load(path, envFrom(nil)); err == nil {
			t.Errorf("content %s: expected error, got none", tc.content)
		} else if !strings.Contains(err.Error(), tc.field) {
			t.Errorf("content %s: error %q does not name the field %q", tc.content, err.Error(), tc.field)
		}
	}

	// A non-integer env value is rejected too.
	if _, err := load("", envFrom(map[string]string{
		EnvMaxInflightRequests: "many",
	})); err == nil {
		t.Error("env max_inflight_requests=many: expected error, got none")
	} else if !strings.Contains(err.Error(), "max_inflight_requests") {
		t.Errorf("env error %q does not name the field", err.Error())
	}
}

func TestInvalidAuthPhaseRejected(t *testing.T) {
	for _, content := range []string{
		`{"auth_phase": "bogus"}`,
		`{"auth_phase": ""}`,
	} {
		path := writeFile(t, content)
		if _, err := load(path, envFrom(nil)); err == nil {
			t.Errorf("content %s: expected error, got none", content)
		} else if !strings.Contains(err.Error(), "auth_phase") {
			t.Errorf("content %s: error %q does not name the field", content, err.Error())
		}
	}
	// Env-set phase is validated too.
	_, err := load("", envFrom(map[string]string{EnvAuthPhase: "bogus"}))
	if err == nil || !strings.Contains(err.Error(), "auth_phase") {
		t.Errorf("env-set bogus phase: error = %v", err)
	}
}

func TestInvalidLogLevelRejected(t *testing.T) {
	for _, content := range []string{
		`{"log_level": "fatal"}`,
		`{"log_level": ""}`,
	} {
		path := writeFile(t, content)
		if _, err := load(path, envFrom(nil)); err == nil {
			t.Errorf("content %s: expected error, got none", content)
		} else if !strings.Contains(err.Error(), "log_level") {
			t.Errorf("content %s: error %q does not name the field", content, err.Error())
		}
	}
	_, err := load("", envFrom(map[string]string{EnvLogLevel: "fatal"}))
	if err == nil || !strings.Contains(err.Error(), "log_level") {
		t.Errorf("env-set bogus level: error = %v", err)
	}
}

func TestInvalidAuthPhaseErrorListsValidValues(t *testing.T) {
	_, err := load("", envFrom(map[string]string{EnvAuthPhase: "bogus"}))
	if err == nil {
		t.Fatal("expected error")
	}
	for _, v := range []string{"observe", "protected", "full"} {
		if !strings.Contains(err.Error(), v) {
			t.Errorf("error %q does not list valid value %q", err.Error(), v)
		}
	}
}

// --- unknown keys ---

func TestUnknownKeyRejected(t *testing.T) {
	path := writeFile(t, `{"address": ":8080", "readtimout": "30s"}`)
	_, err := load(path, envFrom(nil))
	if err == nil {
		t.Fatal("expected error for unknown key")
	}
	if !strings.Contains(err.Error(), "readtimout") {
		t.Errorf("error %q does not name the unknown key", err.Error())
	}
}

func TestNestedValueRejectedAsUnknownKey(t *testing.T) {
	path := writeFile(t, `{"server": {"address": ":8080"}}`)
	_, err := load(path, envFrom(nil))
	if err == nil {
		t.Fatal("expected error for nested value")
	}
	if !strings.Contains(err.Error(), "server") {
		t.Errorf("error %q does not name the unknown key", err.Error())
	}
}

// --- missing / unreadable / malformed ---

func TestMissingFileRejected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "does-not-exist.json")
	_, err := load(path, envFrom(nil))
	if err == nil {
		t.Fatal("expected error for missing file")
	}
	if !strings.Contains(err.Error(), "does-not-exist.json") {
		t.Errorf("error %q does not name the file path", err.Error())
	}
}

func TestUnreadableFileRejected(t *testing.T) {
	// A directory path cannot be read as a file — a portable stand-in for
	// permission-denied and broken symlink cases.
	_, err := load(t.TempDir(), envFrom(nil))
	if err == nil {
		t.Fatal("expected error for directory path")
	}
}

func TestMalformedFileRejected(t *testing.T) {
	for _, content := range []string{
		`{"address": ":8080",}`,         // trailing comma
		`{"address": ":8080"`,           // unterminated
		`{"address": ":8080"} trailing`, // trailing data
		`[1, 2, 3]`,                     // root is an array
		`{"address": ":8080:extra"`,     // unterminated
	} {
		path := writeFile(t, content)
		if _, err := load(path, envFrom(nil)); err == nil {
			t.Errorf("content %q: expected error, got none", content)
		}
	}
}

func TestRootNullYieldsDefaults(t *testing.T) {
	path := writeFile(t, `null`)
	cfg, err := load(path, envFrom(nil))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	want := Default()
	if *cfg != want {
		t.Errorf("loaded config = %+v, want defaults %+v", *cfg, want)
	}
}

func TestRootEmptyObjectYieldsDefaults(t *testing.T) {
	path := writeFile(t, `{}`)
	cfg, err := load(path, envFrom(nil))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	want := Default()
	if *cfg != want {
		t.Errorf("loaded config = %+v, want defaults %+v", *cfg, want)
	}
}

// --- explicit null / explicit empty file values ---

func TestExplicitNullYieldsDefault(t *testing.T) {
	path := writeFile(t, `{"address": null, "log_level": null, "max_body_size_bytes": null}`)
	cfg, err := load(path, envFrom(nil))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Address != ":8080" || cfg.LogLevel != logging.LevelInfo || cfg.MaxBodySizeBytes != 10*1024*1024 {
		t.Errorf("null keys should yield defaults, got %+v", *cfg)
	}
}

func TestExplicitEmptyAdminSecretIsValid(t *testing.T) {
	path := writeFile(t, `{"admin_secret": ""}`)
	cfg, err := load(path, envFrom(nil))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.AdminSecret != "" {
		t.Errorf("AdminSecret = %q, want empty", cfg.AdminSecret)
	}
	if cfg.AdminEnabled() {
		t.Error("AdminEnabled() = true, want false")
	}
}

func TestCaseInsensitiveNamesAccepted(t *testing.T) {
	path := writeFile(t, `{"auth_phase": "PROTECTED", "log_level": "Warn"}`)
	cfg, err := load(path, envFrom(nil))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.AuthPhase != auth.PhaseProtected {
		t.Errorf("AuthPhase = %v", cfg.AuthPhase)
	}
	if cfg.LogLevel != logging.LevelWarn {
		t.Errorf("LogLevel = %v", cfg.LogLevel)
	}
}

// --- env-var compatibility with the existing pre-config behavior ---

func TestLegacyEnvVarCompatibility(t *testing.T) {
	// MESHUB_ADDRESS behaves exactly as before: non-empty env wins, empty
	// env is treated as unset.
	cfg, err := load("", envFrom(map[string]string{EnvAddress: ":9999"}))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Address != ":9999" {
		t.Errorf("Address = %q, want :9999", cfg.Address)
	}

	// The admin secret env var spelling (MESHHUB_ADMIN_SECRET) is preserved.
	cfg, err = load("", envFrom(map[string]string{EnvAdminSecret: "secret-abc"}))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.AdminSecret != "secret-abc" {
		t.Errorf("AdminSecret = %q", cfg.AdminSecret)
	}
	if !cfg.AdminEnabled() {
		t.Error("AdminEnabled() = false, want true")
	}

	// Missing / empty admin secret disables admin endpoints.
	cfg, err = load("", envFrom(map[string]string{EnvAdminSecret: ""}))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.AdminEnabled() {
		t.Error("AdminEnabled() = true with empty secret, want false")
	}
}

// --- secret handling ---

func TestSecretNeverAppearsInErrorMessages(t *testing.T) {
	secret := "sup3r-s3cr3t-v4lue"

	// File-with-secret + invalid field.
	path := writeFile(t, `{"admin_secret": "`+secret+`", "auth_phase": "bogus"}`)
	_, err := load(path, envFrom(nil))
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Errorf("error %q leaks the admin secret", err.Error())
	}

	// Env-secret + invalid field.
	_, err = load("", envFrom(map[string]string{
		EnvAdminSecret: secret,
		EnvAuthPhase:   "bogus",
	}))
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Errorf("error %q leaks the admin secret", err.Error())
	}

	// Missing file — no secret is present anywhere, but confirm the message is sane.
	_, err = load(filepath.Join(t.TempDir(), "nope.json"), envFrom(map[string]string{
		EnvAdminSecret: secret,
	}))
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Errorf("error %q leaks the admin secret", err.Error())
	}
}

func TestSecretIsNeverInLoadedErrorPathsInInnerLoaders(t *testing.T) {
	// A malformed-file error includes only the file path and the parse error —
	// never the secret value.
	secret := "another-hidden-secret"
	path := writeFile(t, `{"admin_secret": "`+secret+`", "address": ":8080:extra"`)
	_, err := load(path, envFrom(nil))
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Errorf("error %q leaks the admin secret", err.Error())
	}
}

func TestErrorMessagesIdentifyOrigin(t *testing.T) {
	path := writeFile(t, `{"auth_phase": "bogus"}`)
	_, err := load(path, envFrom(nil))
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "config file") {
		t.Errorf("error %q does not identify the file origin", err.Error())
	}

	_, err = load("", envFrom(map[string]string{EnvLogLevel: "fatal"}))
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "MESHUB_LOG_LEVEL") {
		t.Errorf("error %q does not identify the env origin", err.Error())
	}
}

// --- edge shapes ---

func TestLoadWithUnknownEnvVarIgnored(t *testing.T) {
	cfg, err := load("", envFrom(map[string]string{
		"MESHHUB_NONEXISTENT": "value",
		"MESHUB_ADDRESS":      ":7777",
	}))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Address != ":7777" {
		t.Errorf("Address = %q", cfg.Address)
	}
}

func TestLoadAppliesSnakeCaseKeysOnly(t *testing.T) {
	// Keys with a camelCase spelling must not silently override defaults.
	path := writeFile(t, `{"AppAddress": ":1111"}`)
	if _, err := load(path, envFrom(nil)); err == nil {
		t.Error("expected error for unrecognized camelCase key")
	}
}
