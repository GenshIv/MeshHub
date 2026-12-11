# Monitoring

MeshHub exposes four observability surfaces: **Prometheus metrics**, **health
probes**, **structured logs**, and an **in-process observability window**
(behavior analysis + trace views + a built-in UI). All are built into the
single binary; nothing external is required.

---

## Prometheus metrics

`GET /metrics` serves the Prometheus text exposition format
(`client_golang`, private per-server registry). **Unauthenticated in every
auth phase** — firewall it or expose it only on a private interface.

### Metric reference

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `meshhub_http_requests_total` | Counter | `route`, `status_class` | Completed HTTP requests, including panic paths (`status_class` ∈ `2xx`/`3xx`/`4xx`/`5xx`/`other`) |
| `meshhub_http_request_duration_seconds` | Histogram | `route` | Full request duration; buckets 1 ms … 10 s (1ms, 5ms, 10ms, 25ms, 50ms, 100ms, 250ms, 500ms, 1s, 2.5s, 5s, 10s) |
| `meshhub_active_http_requests` | Gauge | — | In-flight requests |
| `meshhub_long_poll_requests_active` | Gauge | — | Long-poll requests currently waiting |
| `meshhub_long_poll_timeouts_total` | Counter | — | Polls completed with 408 (window expired empty); client cancellations (499) do **not** increment it |
| `meshhub_queue_depth` | Gauge | — | Scrape-time snapshot: total **pub/sub events** queued across live instance queues (the request path never queues — it pushes, and a full in-flight capacity array rejects with `503 capacity_exhausted`); 0 after clean shutdown |
| `meshhub_pubsub_events_delivered_total` | Counter | — | Subscriber copies **enqueued** by publish fan-out (enqueue attempts, not acknowledged processing) |
| `meshhub_pubsub_events_failed_total` | Counter | — | Fan-out enqueues that failed (e.g. queue full); a partial fan-out can increment both counters |
| `meshhub_admission_rejections_total` | Counter | — | Requests refused by the core admission gate (503 `not_ready` during startup/shutdown) |

**Route labels** are bounded by design (no service/instance/topic/message/
trace IDs — cardinality is capped): exact labels for
`/v1/messages/request`, `/v1/messages/poll`, `/v1/messages/publish`,
`/health*` (all three health paths share the
`/health` label); prefixes `/v1/services*` → `/v1/services`, `/v1/topics*` →
`/v1/topics`, `/v1/auth/*` → `/v1/auth/{path}`; everything else → `other`.
Labeled vectors emit **zero series until the first matching request**.

### What to alert on

| Signal | Alert basis | Interpretation |
|--------|-------------|----------------|
| Server errors | `rate(meshhub_http_requests_total{status_class="5xx"}[5m])` | Request-path failures carry typed codes (502/503/504/404/408/499); a sustained `capacity_exhausted` share means in-flight capacity is the bottleneck (raise it or spread load); a sustained `delivery_failed`/`delivery_timeout` share means destinations are unreachable or too slow; 500 here means a genuinely unexpected failure |
| Admission refusals | `rate(meshhub_admission_rejections_total[5m])` | Hub is starting up or draining |
| Consumer starvation | `rate(meshhub_long_poll_timeouts_total[10m])` | Polls returning 408 = no event for the whole window — consumers idle or publishers absent |
| Fan-out failures | `meshhub_pubsub_events_failed_total` vs `_delivered_total` | Subscribers' queues full — backpressure on the pub/sub path |
| Latency | p95/p99 of `meshhub_http_request_duration_seconds` per route | Long-poll waits dominate the upper buckets; interpret together with `meshhub_long_poll_requests_active` |

### Capacity planning

- `meshhub_queue_depth` — the key **event** backlog gauge (the request path
  does not buffer; scrape-time sum across live event queues; it reads 0 after
  shutdown, so scrape liveness separately).
- `meshhub_active_http_requests` — sustained elevation = stuck requests.
- `meshhub_long_poll_requests_active` — parked long-pollers; each occupies a
  server goroutine for up to the poll window.
- Counters reset on restart; pub/sub counters count enqueue attempts, not
  durable deliveries.

---

## Health probes

| Endpoint | Success | Failure | Semantics |
|----------|---------|---------|-----------|
| `GET /health/live` | 200 `{"status":"alive"}` | never fails while the HTTP stack responds | Process liveness only; never consults the core; stays 200 during graceful-shutdown drain |
| `GET /health/ready` | 200 `{"status":"ready"}` | 503 `{"error":"not_ready","message":"service not ready"}` | Startup complete AND shutdown not begun; flips to not-ready at the start of shutdown, before draining |
| `GET /health` (legacy) | same as `/health/ready` | same | Retained unchanged for backward compatibility |

All three are **anonymous-exempt in every auth phase** and JSON responses.
Use `/health/live` for Kubernetes liveness probes and `/health/ready` for
readiness probes (no manifests ship with the repo).

---

## Structured logging

- **Format:** one JSON object per line (NDJSON), serialized with SilentJSON,
  written to **stderr**.
- **Level:** `log_level` config / `MESHUB_LOG_LEVEL` (`debug` < `info`
  (default) < `warn` < `error`); invalid values at startup are rejected,
  invalid runtime levels are ignored.

### Log record schema

| Field | JSON key | Notes |
|-------|----------|-------|
| Timestamp | `timestamp` | Unix milliseconds, assigned at emission |
| Level | `level` | `debug` / `info` / `warn` / `error` |
| Event | `event` | short event identifier (required) |
| Message | `message` | human-readable detail |
| TraceID | `trace_id` | propagated verbatim from the envelope |
| Method / Path / Status / Duration | `method` / `path` / `status` / `duration_ms` | HTTP request context |
| ServiceID / InstanceID | `service_id` / `instance_id` | poll requests |
| RemoteAddr | `remote_addr` | auth observation |
| Source / Destination | `source` / `destination` | envelope from/to, preserved exactly |
| Error | `error` | always sanitized (stack frames stripped, capped at 256 bytes) |
| BatchSize | `batch_size` | batch calls: envelopes multiplexed in the one HTTP call. A batch emits **one `http.request` record per envelope** (each with its own `trace_id`/`source`/`destination`), all sharing the call's `status`/`duration_ms`; omitted for non-batch records |

Empty fields are omitted. Log events cover startup/shutdown lifecycle,
HTTP request/response/publish/poll/register handling, and auth observation.

---

## Observability window and UI

Behind the logger sits an in-process analytics pipeline:

```
handlers → Logger (NDJSON to stderr)
         → async sink handoff (chan, capacity 1024, drop-oldest)
         → Processor (trailing window, capacity 4096, drop-oldest by arrival)
         → read-only views → HTTP endpoints + built-in UI
```

**The pipeline is lossy by design** (bounded memory, drop-oldest at both
stages). It is a diagnostic window, not an audit trail: absence of a record
is not proof that an event did not happen. A high `Dropped` rate means the
window/handoff sizes are undersized for your traffic (both are compile-time
constants: 1024 and 4096).

### When the window is a complete picture vs. a sample

The lossiness is confined to the sink→processor chain. The logger writes each
record to its writer (stderr by default) **synchronously, before** the sink
handoff (`logging.Logger.emit`); the stderr NDJSON stream therefore contains
every record that passed the level filter, even while the window drops
records. Use the stderr log for exact accounting; use the window for
recent-activity analysis.

To decide which mode the window is in for an observation interval, read the
UI banner counters (also exposed via `behavior`): `Retained` = records
currently held, `Dropped` = cumulative evictions since startup.

- **`Dropped` = 0 since startup:** nothing has been lost yet — the window is
  an exact map of all retained traffic; process reconstruction, trace views,
  and deviation detection are exhaustive for it.
- **`Dropped` > 0:** the window is a recency-biased sample. Statements of the
  form "X never happened" or "there were exactly N exchanges" are **not**
  supported by window data; corroborate against the stderr log or metrics.
  Deviation findings remain valid as positive evidence (a detected deviation
  cites verbatim retained records), but their absence is weak evidence.

### HTTP endpoints

| Endpoint | Auth | Data |
|----------|------|------|
| `GET /v1/observability/ui` | anonymous | built-in single-page UI ("Transport Activity") |
| `GET /v1/observability/behavior` | `X-Admin-Secret` | window bounds, exchange counts, duration stats, per-direction (source→destination) analysis, per-service overlay, deviations |
| `GET /v1/observability/events` | `X-Admin-Secret` | all retained log records |
| `GET /v1/observability/trace/{trace_id}` | `X-Admin-Secret` | all records for one trace chain |
| `GET /v1/observability/processes` | `X-Admin-Secret` | process overview derived from behavior analysis |
| `GET /v1/observability/process/{trace_id}` | `X-Admin-Secret` | per-process reconstruction (one process = one TraceID group) |

Admin checks are **fail-closed**: if no `admin_secret` is configured, every
data endpoint returns 401 and the UI degrades to an empty shell. Serving
views emits no log records (no observer effect).

### The UI

One static page (no build step, no external assets) with four panels:

- **A — Activity overview:** exchange count, duration stats, time buckets.
- **B — Directions (source→destination):** click a direction to filter panel C.
- **C — Trace chains:** per-TraceID participant lists and exchange sequences.
- **D — Deviations:** detected anomalies with verbatim evidence; click to
  jump to the trace detail.

A persistent honesty banner shows window bounds, retained/dropped counts,
and the "trailing sample" caveat.

### Detected deviation kinds

`exchange_disappearance`, `exchange_volume_drop` (< 0.25× earlier half),
`exchange_volume_increase` (≥ 3×), `exchange_interval_increase` (≥ 3× mean,
≥ 100 ms floor), `exchange_duration_increase` (≥ 3× mean, ≥ 100 ms),
`service_disappearance`, `service_volume_drop`, `trace_delay` (max gap ≥ 3×
median). Heuristics are stateless and recomputed per query.

---

## Operational monitoring (push signals)

An optional `Monitor` component evaluates the behavior window on a tick
(default **5 s**) and pushes `MonitoringSignal` notifications to a
deployment-supplied `Sink` (interface with a single `Emit` method; synchronous,
best-effort, no retry/ack/persistence).

- **Status in the current build: wired but inert** — it ships with a nil sink,
  so no signals are emitted until a deployment supplies one.
- **Signal categories:** `deviation_detected` (new behavior deviations,
  forwarded verbatim) and `threshold_exceeded` (retained `http.request`
  records with status ≥ 400 ≥ error threshold; per-direction last-duration
  above threshold when enabled).
- **Firing:** edge-triggered with a per-key quiet period (default 60 s);
  persisting deviations stay silent; suppressed firings are not retried.
- **Config** (constructor-validated, no reload): evaluation interval 5 s,
  error threshold 1, duration threshold 0 (disabled), quiet period 60 000 ms.
- **Limitations:** detection is end-to-end lossy (lossy handoff + evicting
  window + discrete ticks); **absence of signals is not absence of problems**;
  the error condition counts window-presence, not a live event stream;
  single-node, in-process only.

---

## Quick checklist

1. Scrape `GET /metrics` from Prometheus (private network — it is unauthenticated).
2. Point liveness/readiness probes at `/health/live` and `/health/ready`.
3. Collect stderr NDJSON logs into your log pipeline (timestamped, traceable).
4. Set `admin_secret` to enable the observability UI at
   `http://<host>:<port>/v1/observability/ui` for interactive diagnosis.
5. Watch `meshhub_queue_depth` and `meshhub_long_poll_timeouts_total` first —
   they expose backlog and consumer starvation earliest.