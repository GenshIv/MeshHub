# HTTP API Reference

Complete reference for MeshHub's HTTP surface. Any language can integrate —
the API is plain HTTP/1.1 + JSON. The Go SDK
([03 — SDK Usage](03-sdk-usage.md)) wraps these endpoints but adds no
semantics of its own.

## Conventions

- **Serialization:** all JSON is produced/parsed with SilentJSON. Every
  response (including errors) uses the same canonical shapes below.
- **Content type:** message endpoints require `Content-Type:
  application/json` (else `415 unsupported_media_type`). Registry/topic
  endpoints do not check it.
- **Body limits:** message endpoints **and** the five lifecycle endpoints
  (register/heartbeat/unregister/subscribe/unsubscribe) enforce
  `max_body_size_bytes` (default 10 MiB; else `413 request_entity_too_large`)
  via `http.MaxBytesReader`. Admin endpoints enforce a 1 KiB limit
  (`413 body_too_large`).
- **Error shape:** every error body is
  `{"error": "<stable_code>", "message": "<human>", "field": "<name>?"}`
  (`message`/`field` omitted when empty). The full code table is below.
- **Internal status recording:** the server records each response status in
  an internal `X-HTTP-Status` header-map entry read in-process by the
  logging/observability layer. It is set after `WriteHeader`, so it is never
  sent to clients and is not part of the public contract. Two direct-write
  success paths — `POST /v1/messages/request` and `GET /v1/messages/poll` —
  do not record it; their observability entries then carry no HTTP status,
  and the UI renders "—" for them. That is the normal shape of a completed
  exchange, not a missing or failed response.
- **Always anonymous** (exempt from auth in every phase): `/health`,
  `/health/live`, `/health/ready`, `/metrics`.
- **Authentication:** governed by `auth_phase` — summary below, full model in
  [Security](09-security.md).

## MessageEnvelope — the only wire structure

| Field | JSON name | Required | Notes |
|-------|-----------|----------|-------|
| MessageID | `message_id` | yes | informational identifier — never a correlation key (each exchange correlates through its own synchronous push call); duplicates are harmless |
| ParentID | `parent_id` | on responses | = the request's `message_id`; stamped by the destination's push handler onto its response envelope |
| TraceID | `trace_id` | yes | carried end-to-end |
| WorkflowID | `workflow_id` | no | opaque passthrough; never interpreted by the server |
| Auth | `auth` | no | the single authentication field, mapped per hop: the `Authorization` header toward the hub, this field toward the destination. On **requests** the caller may set it explicitly to a per-destination key — transited as-is (`mh_` values are rejected with `400 validation_error`, `field: "auth"`); when empty, the hub fills it from the caller's header token (pass-through). On **events** the hub always overwrites any client-supplied value with the publisher's transited token. Response envelopes never transit the hub — they are the push call's own HTTP response, constructed by the destination's push handler without auth |
| Source | `source` | yes | a **service_id** (not an instance) |
| Destination | `destination` | requests/responses | not required for events (server sets it per subscriber) |
| Method | `method` | request/response | must be empty for events |
| HTTPMethod | `http_method` | no (requests) | caller-declared HTTP verb the destination should treat this message as (e.g. `"DELETE"`). Distinct from `method`, the application-level operation. Validated against the standard verb list (`GET`, `POST`, `PUT`, `PATCH`, `DELETE`, `HEAD`, `OPTIONS`, case-insensitive), normalized to upper case, and transited unchanged — the hub never executes the request itself. Only meaningful on requests; a non-empty value on any other type is `400 validation_error`. Empty means standard behavior |
| Topic | `topic` | events | |
| Type | `type` | yes | `request` \| `response` \| `event` |
| Timestamp | `timestamp` | yes | Unix seconds, non-zero |
| Payload | `payload` | no | opaque JSON — passed through byte-for-byte, never interpreted |

Unknown JSON fields are ignored. Payload is arbitrary JSON (object, array,
scalar) carried as raw bytes.

---

## Message endpoints

### `POST /v1/messages/request`

Send a `type=request` envelope. **The call is fully synchronous:** the hub
validates and routes the envelope, claims one in-flight capacity slot, and
pushes it to the destination instance over a single HTTP POST to the
instance's registered `address` (path `/meshhub/request` — the SDK push
handler). The destination's application handler runs inside that push call;
its business response **is** the push call's HTTP response and comes back
inline as the 200 body — a response MessageEnvelope JSON (not wrapped).

There is no queue, no mailbox, no pending registry, and no separate response
delivery: a request exists only inside the two in-flight HTTP calls that
carry it. `POST /v1/messages/response` no longer exists — a response
envelope posted to `/v1/messages/request` is rejected with `400
validation_error` (`field: "type"`), and the old path answers `404
not_found` like any unknown endpoint.

The body may also be a **JSON array of envelopes** — the batch form (below).

- Request: MessageEnvelope with `type=request`, `method` set, `destination`
  = target service_id. The routed instance must have a registered `address`
  (an instance without one fails the exchange with `502 delivery_failed`).
- 200: response MessageEnvelope (`parent_id` = request's `message_id`, same
  `trace_id`, swapped source/destination, fresh `message_id`).
- Errors: `400 invalid_json` / `validation_error` / `read_error` /
  `batch_too_large`;
  `403 source_mismatch` (authenticated caller, envelope `source` ≠ principal
  service); `413`; `415`; `405`; `404 not_found` (unknown destination
  service, or the service does not implement `method`; also a target that
  deregistered mid-flight); `408 timeout` (sender deadline); `499 cancelled`
  (sender context cancelled); `502 delivery_failed` (the destination is
  unreachable, answered non-2xx, or answered malformed JSON — no retry is
  performed, the sender re-issues); `503 not_ready` / `no_healthy_instances`
  / `capacity_exhausted` / `messaging_shutdown`. Send failures carry their
  **specific typed codes** — see [Error contract](#error-contract).
- **Backpressure is the capacity array.** Every in-flight push holds one
  slot in a fixed pre-allocated array (default 65,536; `max_inflight_requests`).
  A request arriving when the array is full is rejected immediately with
  `503 capacity_exhausted` — nothing is buffered or arbitrated; scale a hot
  destination by registering more instances (round-robin spreads pushes) or
  raise the capacity.
- **Bounded wait, two clocks.** The sender's own context governs the
  exchange (the server's `write_timeout`, default 30 s, bounds the HTTP
  call); a `push_delivery_timeout` backstop (default 30 s, config file)
  fails the exchange with `504 delivery_timeout` when the destination
  accepts the push but never answers. There is **no native async pattern**
  (no 202 + result polling) — a responder operation that legitimately needs
  minutes cannot run on this path; use `publish` + event poll instead, or
  raise the timeouts.

#### Batch form (JSON array body)

A body starting with `[` is treated as a batch: an array of `type=request`
envelopes in one call. Semantics:

- **All-or-nothing validation and routing.** Every envelope is validated and
  every destination is route-checked exactly once *before* the first push. A
  single invalid envelope or a destination without healthy instances fails
  the whole call — nothing is pushed. Duplicate `message_id` values inside
  the batch are harmless (IDs are informational).
- **Synchronous outside, parallel inside.** Every leg claims an in-flight
  capacity slot and pushes synchronously; the legs fan out in parallel
  through a fixed worker pool (no goroutine is spawned per leg). The 200
  body is a JSON array of response envelopes **in the same order as the
  request envelopes**. The client's own deadline governs the whole call
  (same as the single form).
- **First failure cancels the siblings.** A leg that fails aborts the batch
  immediately: the remaining legs are cancelled mid-push and the call
  returns that leg's typed error. Already-pushed legs are not rolled back —
  their destinations may still complete the work; the hub keeps no state
  for them, so their late answers go nowhere.
- **Per-envelope auth stamping** follows the single-form rules for each
  element: an explicit `auth` in the envelope is transited as-is; an empty
  one is stamped from the caller's `Authorization` header. The
  principal/source check applies per envelope.
- **Size limit:** the number of envelopes is bounded by `max_batch_requests`
  (default 100; see [Configuration](05-configuration.md)). Exceeding it
  returns `400 batch_too_large`. An empty array `[]` returns
  `400 validation_error` with `field: "batch"`.
- **Resource accounting:** a batch of N holds up to N in-flight capacity
  slots (one per leg) while it runs — the same structural bound as N
  individual requests.
- **Access log:** one `http.request` record per envelope — every logical
  exchange keeps its own `trace_id`/`source`/`destination` in the analytics
  model. All records of a call carry the call's shared `status` and
  `duration_ms` (individual leg latencies are not measured at this layer)
  and are marked `batch_size: N`. A pre-push rejection (invalid JSON,
  empty or oversized batch, source mismatch) logs the bare HTTP-level
  record with no envelope attributes.

### `GET /v1/messages/poll`

Long-poll the instance's **event queue** — pub/sub only. Request delivery
never lands here: under the push model a request is delivered synchronously
inside the sender's own call, and the poll path carries events exclusively.

- Query params: `service_id`, `instance_id` (required in observe mode; with
  an authenticated principal the identity comes from the credential and the
  params are ignored); `timeout` optional Go duration (default 30 s).
- **Window clamp:** the effective window is clamped to
  `write_timeout − write_timeout/6` (25 s at the default 30 s) so the 408 is
  always deliverable; longer values are silently clamped, never rejected.
- **Generation binding:** the poll captures the registration generation
  before waiting — an in-flight poll can never read messages of a newer
  registration.
- 200: the delivered MessageEnvelope JSON.
- **408 `timeout`: the window elapsed with no message — a NORMAL idle
  outcome, not an error. Re-poll.** (Counted in
  `meshhub_long_poll_timeouts_total`.)
- `400 missing_required_field` (no identity in observe mode) /
  `invalid_timeout`; `404 not_found` (unknown instance, or instance not
  healthy — e.g. `"instance X is not healthy (state: unhealthy)"`);
  `503 not_ready`.
- Your HTTP client timeout must outlive the poll window; client
  cancellation surfaces as `499 cancelled` internally.

### `POST /v1/messages/publish`

Fan a `type=event` envelope out to every instance subscribed to `topic`.

- Request: MessageEnvelope with `type=event`, `topic` set, `method` empty;
  `destination` not required.
- **200** `{"status":"published","message_id":...,"topic":...,"subscribers":N,"delivered":N,"failed":0}` — all enqueued.
- **206** same shape with `"status":"partially_published"` and `"errors":[...]` — some subscriber enqueues failed (e.g. queue full). A success status, not an error.
- **500** `{"status":"publish_failed",...}` — nothing delivered. Note this
  body is a PublishResponse, not an error envelope.
- `400 validation_error` (e.g. `source` service not registered);
  `403 source_mismatch`; `413`; `415`; `503 not_ready`.
- `delivered`/`failed` are per-subscriber **enqueue** results, not delivery
  guarantees.
- **Per-instance copies, not per-service:** a service with N instances
  subscribed to the topic gets N copies of every event (one per instance
  queue). There are no consumer groups / competing consumers; to have each
  event processed once, subscribe exactly one instance. This is deliberate —
  pub/sub is an auxiliary mechanism (see
  [Overview](01-overview.md#pubsub)).

---

## Service registry endpoints

### `POST /v1/services/register`

Register a service instance.

- Request: `{"service_id":"...","instance_id":"...","name":...?,"version":...?,"address":...?,"methods":[...]}` (metadata fields optional).
- `address` is the base URL the hub pushes requests to — the SDK push
  handler is mounted at `address` + `/meshhub/request`. It is **required for
  instances that receive request traffic**: a routed instance without an
  address fails the exchange with `502 delivery_failed`.
- 200: `{"status":"registered","service_id":...,"instance_id":...,"generation":N}` — **keep `generation`**; heartbeat and unregister require it.
- The instance is `registered`, **not healthy** — it becomes routable/pollable only after a heartbeat.
- Re-registering the same pair replaces the identity with a NEW generation.
- `409 already_registered`; `403 identity_mismatch` (authenticated);
  `400 invalid_json`/`validation_error`; `503 not_ready`.

### `POST /v1/services/heartbeat`

Refresh health; flips `registered` → `healthy`.

- Request: `{"service_id":...,"instance_id":...,"generation":N}` — generation
  must be non-zero (`400 validation_error` otherwise).
- 200: `{"status":"ok"}`.
- `404 not_found` (unregistered); `409 stale_generation`;
  `403 identity_mismatch`; `503 not_ready`.
- Heartbeat timeout is 30 s; stale instances are marked `unhealthy`
  (excluded from routing/polling, **not** removed — they can recover by
  heartbeating).

### `POST /v1/services/unregister`

Deregister. The instance leaves the registry immediately and is excluded
from routing and polling. In-flight pushes to it complete or fail on their
own — the synchronous call carries its own outcome, and senders are never
left waiting on hub state. Subscriptions are cleaned up as well
(see [Reliability](08-reliability.md)).

- Request: same shape as heartbeat (generation required).
- 200: `{"status":"unregistered","service_id":...,"instance_id":...}`.
- `404 not_found`; `409 stale_generation`; `403 identity_mismatch`.

### `GET /v1/services`

200: `{"services":["a","b"]}` — registered service IDs.

### `GET /v1/services/{service_id}`

200: `{"service_id":"...","instances":[<instance>,...]}`. `404 not_found`
for unknown service.

**Instance wire shape** (each element):

```json
{
  "service_id": "svc-b",
  "instance_id": "svc-b-001",
  "name": "billing",
  "version": "1.2.0",
  "address": "10.0.0.5:9000",
  "state": "healthy",
  "generation": 3,
  "methods": ["calculate"],
  "registered_at": "2026-12-07T09:24:45Z",
  "last_heartbeat": "2026-12-07T09:24:51Z"
}
```

`state` is `registered` | `healthy` | `unhealthy` | `offline`; timestamps
are RFC3339 (UTC). **Registration metadata is deliberately not projected**
onto the wire — instance objects are an explicit projection of the internal
registry struct, not a serialization of it.

### `GET /v1/services/{service_id}/{instance_id}`

200: `{"service_info":<instance>}` (the instance wire shape above).
`404 not_found`; `400 invalid_path` for malformed paths.

---

## Topic / pub-sub endpoints

### `POST /v1/topics/subscribe`

Subscribe an instance to a topic (idempotent). The instance must be
registered first.

- Request: `{"service_id":...,"instance_id":...,"topic":"..."}`.
- 200: `{"status":"subscribed","service_id":...,"instance_id":...,"topic":...}`.
- `400 validation_error` (empty topic; unregistered instance);
  `403 identity_mismatch`.

### `POST /v1/topics/unsubscribe`

Remove a subscription (idempotent no-op if absent). Same request shape;
200: `{"status":"unsubscribed",...}`.

### `GET /v1/topics`

200: `{"topics":["events",...]}` — topics with at least one subscriber.

### `GET /v1/topics/subscriptions`

200: `{"subscriptions":[<subscription>,...]}`.

### `GET /v1/topics/{topic}`

200: `{"topic":"...","subscribers":[<subscription>,...]}`.

**Subscription wire shape** (each element):

```json
{
  "service_id": "svc-b",
  "instance_id": "svc-b-001",
  "topic": "orders",
  "created_at": "2026-12-07T09:24:50Z",
  "generation": 1
}
```

> `created_at` currently serializes as the zero timestamp
> (`"0001-01-01T00:00:00Z"`): the subscription manager does not populate
> the field yet. The shape above is the contract; the value is a placeholder
> until that is fixed.

---

## Health endpoints

| Endpoint | 200 | Non-200 |
|----------|-----|---------|
| `GET /health/live` | `{"status":"alive"}` — unconditional while the HTTP stack responds; stays 200 during shutdown drain | never |
| `GET /health/ready` | `{"status":"ready"}` | `503 {"error":"not_ready","message":"service not ready"}` before startup completes / after shutdown begins |
| `GET /health` (legacy) | same as `/health/ready` | same |

Details and probe guidance: [Monitoring](06-monitoring.md#health-probes).

## Metrics endpoint

`GET /metrics` — Prometheus text format, anonymous. Full metric reference:
[Monitoring](06-monitoring.md#prometheus-metrics).

---

## Admin endpoints

Registered **only when an admin secret is configured**
(`admin_secret` / `MESHHUB_ADMIN_SECRET`; empty = routes not registered).
Auth: `X-Admin-Secret` header, constant-time compared, **fail-closed**.
Client IP taken from `RemoteAddr` only — `X-Forwarded-For` is not trusted.
Per-IP sliding-window rate limits apply; exceeding them yields
`429 rate_limited` (no `Retry-After` header).

### `POST /v1/auth/register-client`

Issue a new API credential for an instance (the instance need **not** be
registered yet). Rate limit: 10/min per IP. Body limit: 1 KiB.

- Request: `{"service_id":...,"instance_id":...}`.
- 200: `{"status":"issued","api_key":"mh_<service_id>_<64hex>","service_id":...,"instance_id":...,"version":N}` —
  the raw credential is returned **exactly once** (only SHA-256 hashes are
  stored).
- `409 credential_already_issued` — the instance already has an active
  credential; revoke (or rotate at the Core level) first.
- `401 unauthorized`; `400 invalid_json`/`missing_fields`; `429`; `413`; `415`.

### `DELETE /v1/auth/credentials/{service_id}/{instance_id}`

Revoke all credentials for an instance (idempotent). Rate limit: 30/min per
IP.

- 200: `{"status":"revoked","service_id":...,"instance_id":...}`.
- `400 invalid_path` (must be exactly two non-empty segments); `401`; `429`.

Credential lifecycle details (grace periods, rotation): 
[Security](09-security.md#credentials).

---

## Observability endpoints

Six routes in total: `GET /v1/observability/ui` (anonymous HTML shell) plus
**five** admin-protected data endpoints (`X-Admin-Secret`): `behavior`,
`events`, `trace/{trace_id}`, `processes`, `process/{trace_id}` — a process
is one TraceID group, so the `process/` path takes a trace id. Full
description: [Monitoring](06-monitoring.md#observability-window-and-ui).

---

## Authentication summary

| Phase | Enforced on |
|-------|-------------|
| `observe` (default) | nothing — complete pass-through; identity comes from body/query fields |
| `protected` | the 8 operation endpoints: messages request/poll/publish + services register/heartbeat/unregister + topics subscribe/unsubscribe (discovery GETs stay anonymous) |
| `full` | everything except health, metrics, and `/v1/auth/*` |

With a principal present: poll identity comes from the credential (query
params ignored); lifecycle/subscription endpoints enforce
principal == body identity (`403 identity_mismatch`); request/publish enforce
envelope `source` == principal's service (`403 source_mismatch`).
Rejections: `401 {"error":"unauthorized","message":...}`.

Bearer tokens are dispatched by prefix: `mh_...` is a hub credential; any
other token is an external JWT, accepted when `jwt_secret` is configured and
**transited to the destination in the envelope's `auth` field**. On requests
an explicitly caller-set `auth` in the body takes precedence (per-destination
key scheme) and is transited as-is; `mh_` values are rejected with `400`. On
publishes the hub-stamped value always overwrites a client-supplied one.
Without `jwt_secret`, non-`mh_` tokens are rejected with `401` in
`protected`/`full` phases. Full model:
[Security](09-security.md#external-token-auth-jwt-transit).

---

## Error contract

Error body: `{"error":"<code>","message":"<human>","field":"<name>?"}`.

| HTTP | `error` code | Condition |
|------|--------------|-----------|
| 400 | `validation_error` | field validation failed (optional `field`) |
| 400 | `format_error` | envelope format error |
| 400 | `invalid_json` | body not parseable |
| 400 | `read_error` | body read failure |
| 400 | `batch_too_large` | batch body exceeds `max_batch_requests` envelopes (empty array `[]` is `validation_error` with `field: "batch"`) |
| 400 | `missing_required_field` | poll without identity in observe mode |
| 400 | `invalid_timeout` | poll `timeout` not a Go duration |
| 400 | `invalid_path` | malformed path segments |
| 400 | `missing_fields` | register-client without required fields |
| 401 | `unauthorized` | missing/invalid admin secret or Bearer credential (hub `mh_` key or external JWT) |
| 403 | `identity_mismatch` | principal ≠ requested identity |
| 403 | `source_mismatch` | envelope `source` ≠ principal's service |
| 404 | `not_found` | unknown service/instance; instance not healthy for poll; request to an unknown destination service or a method it does not implement; a request target that deregistered mid-flight. Unknown **paths** also answer `404 not_found` (JSON, `"unknown endpoint"`) — never the Go mux plain-text default |
| 405 | `method_not_allowed` | wrong method; the response carries an `Allow` header naming the permitted method (RFC 9110) |
| 408 | `timeout` | long-poll window elapsed empty — **normal**; or a request whose sender deadline expired mid-push |
| 409 | `stale_generation` | heartbeat/unregister with an outdated generation |
| 409 | `already_registered` | register for an already-registered instance |
| 409 | `credential_already_issued` | instance already has an active credential |
| 413 | `request_entity_too_large` | message endpoint over `max_body_size_bytes` |
| 413 | `body_too_large` | admin endpoint over 1 KiB |
| 415 | `unsupported_media_type` | wrong Content-Type on message endpoints |
| 429 | `rate_limited` | admin rate limit exceeded |
| 499 | `cancelled` | the sender's context was cancelled — it gave up on the exchange (non-standard nginx-extension code) |
| 500 | `internal_error` | internal failure; message sanitized |
| 500 | `serialization_error` | response serialization failure |
| 502 | `delivery_failed` | the push to the destination did not produce a business response: unreachable, non-2xx answer, malformed answer, or no registered address — no retry; the sender re-issues |
| 503 | `not_ready` | core starting up or draining (counts in `meshhub_admission_rejections_total`) |
| 503 | `no_healthy_instances` | destination service has no healthy instance that implements the method |
| 503 | `budget_exceeded` | aggregate pub/sub event-queue memory budget exceeded (the request path reserves no budget) |
| 503 | `capacity_exhausted` | the in-flight request capacity array is full — structural backpressure on the request path; retry with backoff or spread across instances |
| 503 | `messaging_shutdown` | messaging component shutting down |
| 504 | `delivery_timeout` | the destination accepted the push but did not answer within `push_delivery_timeout` — the request is not buffered anywhere |
| 507 | `queue_full` | legacy — no longer produced on the wire (the mapping is kept defensively); a full event queue surfaces inside a publish `206` partial failure |

Some codes are classified from error message text (a workaround for untyped
internal errors); the table above reflects actual wire behavior.

### Request-path error semantics (E-1 — fixed 2026-12-07)

`POST /v1/messages/request` surfaces delivery failures with their **specific
typed codes**: `404 not_found` (unknown destination service, a method the
service does not implement, or a target that deregistered mid-flight),
`503 no_healthy_instances`, `503 capacity_exhausted` (the in-flight array
is full — structural backpressure, not buffering), `502 delivery_failed`
(the push produced no business response: unreachable destination, non-2xx
answer, malformed answer, or no registered address), `504 delivery_timeout`
(the destination accepted the push but never answered within the delivery
window), `408 timeout` / `499 cancelled` (the sender's own deadline or
cancellation), and `503 messaging_shutdown`. Clients can branch on the code:
`404` is permanent (fix the destination), `408`/`499` are
deadline/cancellation outcomes, and `502`/`503`/`504` are transient signals
worth retrying with backoff (for `capacity_exhausted`: back off, or spread
across more instances). `507 queue_full` is no longer reachable from this
path. `500 internal_error` on this path means a genuinely unexpected
failure only. A request whose destination is registered but has no healthy
instance **and** does not declare the method returns `404 not_found` (method
is checked before health).

---

## Server resource limits

Core defaults; the request-path knobs are config keys, the rest are
hardcoded (`core.NewCore()`):

| Limit | Value |
|-------|-------|
| Heartbeat timeout | 30 s |
| Max services | 1,000 |
| Max instances per service | 100 |
| Max total instances | 10,000 |
| In-flight request capacity (global) | 65,536 CAS slots (`max_inflight_requests` / `MESHUB_MAX_INFLIGHT_REQUESTS`) — a full array answers `503 capacity_exhausted` |
| Push delivery backstop | 30 s (`push_delivery_timeout`, config file) — a silent destination answers `504 delivery_timeout` |
| Per-instance event-queue capacity | 1,000 messages (pub/sub events only; the request path never queues) |
| Aggregate pub/sub payload memory budget | 512 MiB (atomic reserve/release) |
| Credential grace period (rotation) | 24 h |

Exceeding the pub/sub memory budget surfaces inside a publish result.
Registry-cap rejections (max services/instances) are untyped registry
errors and still map to `500 internal_error`.