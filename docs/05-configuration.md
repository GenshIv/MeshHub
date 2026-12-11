# Configuration

MeshHub configuration is **resolved once at startup and is immutable**:
there is no reload API and no runtime mutation. Change the config, restart
the process.

## Sources and precedence

In decreasing order of precedence:

1. **Environment variables** — a non-empty value wins; empty/unset is treated
   as unset.
2. **Flat JSON config file** — path given by `MESHUB_CONFIG`; if the variable
   is unset/empty, no file is loaded.
3. **Built-in defaults.**

There are **no command-line flags**.

## Settings

| File key | Type | Default | Environment variable | Validation |
|----------|------|---------|----------------------|------------|
| `address` | string | `:8080` | `MESHUB_ADDRESS` | host:port must parse; port 0–65535 (0 = ephemeral) |
| `read_timeout` | duration | `30s` | — (file only) | Go duration string, > 0 |
| `write_timeout` | duration | `30s` | — (file only) | Go duration string, > 0 |
| `idle_timeout` | duration | `120s` | — (file only) | Go duration string, > 0 |
| `shutdown_timeout` | duration | `15s` | — (file only) | Go duration string, > 0 |
| `startup_timeout` | duration | `10s` | — (file only) | Go duration string, > 0 |
| `max_body_size_bytes` | int | `10485760` (10 MiB) | — (file only) | > 0 |
| `max_batch_requests` | int | `100` | `MESHUB_BATCH_MAX_REQUESTS` | > 0; max envelopes in one batch request (JSON array body on `/v1/messages/request`) |
| `max_inflight_requests` | int | `65536` | `MESHUB_MAX_INFLIGHT_REQUESTS` | > 0; size of the request path's in-flight capacity array — a full array rejects with `503 capacity_exhausted` |
| `push_delivery_timeout` | duration | `30s` | — (file only) | Go duration string, > 0; backstop on how long a push waits for the destination's answer — expiry fails the exchange with `504 delivery_timeout` |
| `auth_phase` | string | `observe` | `MESHUB_AUTH_PHASE` | `observe` / `protected` / `full` (case-insensitive) |
| `log_level` | string | `info` | `MESHUB_LOG_LEVEL` | `debug` / `info` / `warn` / `error` (case-insensitive) |
| `admin_secret` | string | `""` (admin disabled) | `MESHHUB_ADMIN_SECRET` | empty is valid and disables admin endpoints |
| `jwt_secret` | string | `""` (JWT disabled) | `MESHUB_JWT_SECRET` | empty is valid and disables external token (JWT) auth |

Notes:

- **The env var names are legacy-intentional**: `MESHUB_ADDRESS` (missing a
  "B") and `MESHHUB_ADMIN_SECRET` (extra "H"). They are spelled this way on
  purpose — do not "fix" them.
- Durations use Go's duration syntax (`"30s"`, `"1m30s"`, `"500ms"`).
- Timeouts, body size, and log level have **no environment variables** —
  file or defaults only. (This is deliberate; only the env vars listed in
  the table above — plus `MESHUB_CONFIG` for the file path — exist.)
- An **explicitly empty string in the config file is a validation error**
  (treated as a likely typo) — except `admin_secret` and `jwt_secret`,
  where `""` validly means "disabled".
- **Unknown top-level keys are rejected** with a clear error.
- The secret is never logged and never appears in error messages.

## Example config file

```json
{
  "address": ":8080",
  "read_timeout": "30s",
  "write_timeout": "30s",
  "idle_timeout": "120s",
  "shutdown_timeout": "15s",
  "startup_timeout": "10s",
  "max_body_size_bytes": 10485760,
  "max_batch_requests": 100,
  "max_inflight_requests": 65536,
  "push_delivery_timeout": "30s",
  "auth_phase": "protected",
  "log_level": "info",
  "admin_secret": "change-me",
  "jwt_secret": ""
}
```

## Starting MeshHub

```bash
# defaults (observe mode, :8080, admin disabled)
go run ./cmd/meshhub
# or
./meshhub

# with a config file
MESHUB_CONFIG=/etc/meshhub/config.json ./meshhub

# with env overrides (env wins over file)
MESHUB_CONFIG=/etc/meshhub/config.json \
MESHUB_ADDRESS=0.0.0.0:9090 \
MESHUB_AUTH_PHASE=full \
MESHHUB_ADMIN_SECRET=... \
./meshhub
```

## Startup sequence

1. `config.Load` — resolve env → file → defaults; **any invalid configuration
   aborts startup** with `configuration error: <err>` on stderr and exit 1
   (before the logger exists).
2. Logger creation (stderr, NDJSON) at the configured level.
3. Observability processor sink wiring.
4. Core start, bounded by `startup_timeout`.
5. HTTP server construction (timeouts, body limit, processor) and start.
6. Admin/observability endpoints enabled only if `admin_secret` is non-empty;
   external token (JWT) auth enabled only if `jwt_secret` is non-empty
   (startup warns in `protected`/`full` phases when it is not).
7. SIGINT/SIGTERM → graceful shutdown bounded by `shutdown_timeout`
   (server stop, then core stop).

## Tuning guidance

- **`write_timeout` bounds request exchanges and event-poll windows.** A
  request/response exchange happens inside one POST, so it cannot outlive
  `write_timeout`. The effective event-poll window is clamped to
  `write_timeout − write_timeout/6` (25 s at the default 30 s) so the 408
  response can always be written before the deadline. Raising `write_timeout`
  raises both ceilings; lowering it lowers both. See
  [Reliability](08-reliability.md#long-poll-semantics-events-only).
- **`max_inflight_requests`** sizes the request path's in-flight capacity
  array (fixed CAS slots — the only structural backpressure). A full array
  rejects with `503 capacity_exhausted`; the memory bound is roughly
  capacity × max body size. Raising it only makes sense when measured
  concurrent in-flight pushes approach it.
- **`push_delivery_timeout`** is the backstop on a silent destination: a
  push that gets no answer within the window fails the exchange with
  `504 delivery_timeout`. The sender's own context deadline governs first;
  set this above your destinations' legitimate worst-case work time.
- **`max_body_size_bytes`** applies to the message endpoints **and** the
  five lifecycle endpoints (register/heartbeat/unregister/subscribe/
  unsubscribe) — all reject oversized bodies with `413`.
- **`shutdown_timeout`** should exceed your clients' typical request
  deadlines so in-flight work can finish draining.
- **`auth_phase`** semantics are documented in
  [Security](09-security.md).
- **`jwt_secret`** enables external token (JWT HS256) auth and transit to
  destinations; empty keeps `mh_` credentials as the only accepted tokens.
  See [Security](09-security.md#external-token-auth-jwt-transit).