# Security

This document describes MeshHub's security model as implemented in the
current code: the trust model, authentication and authorization, credential
handling, resource boundaries, transport security, and deployment guidance.
Open findings are listed honestly at the end.

---

## Trust model

The current architecture rests on four principles:

1. **Per-instance API-key authentication.** Every service instance can hold
   its own credential; identity is proven by the credential, **never by
   client-declared fields**.
2. **Hub-side credential store.** Credentials live in the hub's in-memory
   store; only SHA-256 hashes are kept, the raw credential is returned once
   at issuance.
3. **Generation binding at operation time.** Registrations carry a
   monotonically increasing generation; operations validate it when they act
   (heartbeat, unregister, poll binding, response authorization), not at
   authentication time.
4. **Server-side response authorization.** A response is accepted only from
   the exact responder identity (service, instance, generation) that the
   router tagged onto the pending request — validated and completed under
   the registry lock (no TOCTOU).

**Owner decision (2026-12-07):** external bearer tokens (JWT, HS256) are
accepted in addition to `mh_` credentials and are transited to message
destinations — see [External token auth (JWT transit)](#external-token-auth-jwt-transit).
The earlier concerns (shared-secret blast radius, revocation difficulty)
still apply to the hub's primary credential model, which remains `mh_` keys.
mTLS was rejected (PKI complexity at this scale).

---

## Authentication phases

Configured via `auth_phase` / `MESHUB_AUTH_PHASE`
(`observe` | `protected` | `full`, case-insensitive; default `observe`).

| Phase | Behavior |
|-------|----------|
| `observe` (default) | **Complete pass-through.** No credential evaluation at all — zero auth cost. Identity comes from body/query fields. (Older design docs described "evaluate, log, allow"; the code does not evaluate in observe.) |
| `protected` | Auth required on exactly the 9 operation endpoints: `/v1/messages/request`, `/response`, `/poll`, `/publish`, `/v1/services/register`, `/heartbeat`, `/unregister`, `/v1/topics/subscribe`, `/unsubscribe`. Discovery GETs stay anonymous. |
| `full` | Everything except health, metrics, and `/v1/auth/*` requires a credential. Note: observability **data** endpoints then require both a service credential and the admin secret. |

Always anonymous in every phase: `/health`, `/health/live`,
`/health/ready`, `/metrics`. `/v1/auth/*` bypasses service auth and uses the
admin secret instead.

Rejection: `401 {"error":"unauthorized","message":...}`.

### Credential format and verification

- Format: `mh_<service_id>_<64hex>` — a 256-bit `crypto/rand` value,
  hex-encoded. Sent as `Authorization: Bearer <credential>`.
- Verification: SHA-256 hash of the token, constant-time comparison against
  stored hashes, status/expiry checks → yields a `Principal{ServiceID,
  InstanceID}`. The lookup is a linear scan over credentials (open finding
  S-4 — O(N) in credential count; fine at the supported fleet sizes).
- The principal is derived **solely** from the credential — never from
  headers or body fields.

### Identity enforcement with a principal

| Endpoint class | Enforcement |
|----------------|-------------|
| poll | queue identity taken from the principal; query params ignored |
| register / heartbeat / unregister / subscribe / unsubscribe | principal must equal the body identity → else `403 identity_mismatch` |
| request / publish | envelope `source` must equal the principal's service → else `403 source_mismatch` |
| response delivery | responder authorized against the pending request's expected (service, instance, generation) |

Heartbeat/unregister also require a non-zero generation, validated
atomically by the registry (the sole generation authority); stale generations
are rejected (`409 stale_generation`). Credentials are bound to the
`(service_id, instance_id)` pair, **not** to a generation — after a
re-registration the old credential still works, but operations carrying a
stale generation are rejected.

### External token auth (JWT transit)

**Owner decision (2026-12-07):** in addition to `mh_` credentials, the hub
accepts **external bearer tokens** — JWTs signed with HS256 — and transits
the caller's original token to the message's destination. This lets the
destination authenticate the original caller and make its own role decisions
locally; the role/permission model derived from claims is a follow-up step
and is not implemented yet.

**Single header, prefix dispatch.** Everything rides on
`Authorization: Bearer <token>`:

| Token | Handling |
|-------|----------|
| `mh_...` | Hub credential — existing store lookup path; **never transited** |
| Anything else | External token — validated as JWT (HS256) when `jwt_secret` is set |

**Validation** (only when `jwt_secret` / `MESHUB_JWT_SECRET` is non-empty;
stdlib-only HMAC — no external JWT dependency):

- Exactly three base64url segments; the header is parsed and the
  **algorithm is pinned to `HS256`** (`none`, `RS256`, etc. → `401`).
- The signature is verified over the exact `header.payload` bytes as sent,
  with constant-time comparison.
- `exp` is optional; when present and non-zero it must not be in the past
  (no clock-skew allowance).
- Claims the hub reads: `service_id`, `instance_id`, `sub`. All other claims
  are ignored by the hub but travel with the transited token.
- Every token failure maps to the existing `401 unauthorized` — no new wire
  error codes. Error messages never leak token material.

**Principal rules.** A validated JWT carrying **both** `service_id` and
`instance_id` claims yields a full `Principal` — all existing identity
enforcement applies to JWT clients exactly as it does to `mh_` credentials
(poll binding, `identity_mismatch`, `source_mismatch`). A JWT without both
identity claims is rejected with `401` in `protected`/`full` phases
(otherwise it would bypass source enforcement). In `observe` phase nothing
is evaluated at all: no principal is produced, and any non-`mh_` token is
transited as-is.

**Transit.** The envelope's `auth` field is the **single authentication
field**, mapped per hop: the `Authorization` header toward the hub, this
field toward the destination. Two schemes coexist:

- **Pass-through (default):** when the request body leaves `auth` empty, the
  hub stamps the caller's original external token from the header — one token
  for everything, as before.
- **Per-destination key:** the caller may set `auth` explicitly in a
  **request** envelope body; the hub transits it as-is. This carries the
  key the author wants the destination to authenticate against (e.g. a
  different credential per target microservice), while the caller's own
  identity at the hub is still established by its transport credential and
  `source`/`trace_id` — the request's author is never lost.

Stamping rules per path:

- **Requests:** conditional — an explicit body value wins; an empty one is
  filled from the header.
- **Publishes (events):** unconditional — a client-supplied `auth` in the
  body is overwritten, so a subscriber can never see a forged token.
- **Responses:** the value is cleared — the response path carries no `auth`
  in any case.
- `mh_` hub credentials are **never transited**: the field is empty (omitted)
  for `mh_` callers, and an `mh_`-prefixed value supplied explicitly in a
  request body is rejected with `400 validation_error` (`field: "auth"`);
  the rejected value never appears in the error message.
- The destination receives the token (or the caller's explicit key) in the
  envelope it polls and can validate and interpret it locally.

**Without `jwt_secret`** external tokens are not accepted: in
`protected`/`full` phases any non-`mh_` token → `401` (the hub logs a
warning at startup). In `observe` phase non-`mh_` tokens are transited
**without validation** (pure transit), which lets callers migrate before
validation is enabled.

The secret and token values are never logged and never appear in error
messages.

---

## Credentials

### Lifecycle

States: `ACTIVE → GRACE → EXPIRED`, plus `REVOKED`.

- **Issuance** (`POST /v1/auth/register-client`, admin): creates an ACTIVE
  credential; the raw key is returned exactly once. Duplicate active
  issuance is rejected (`409 credential_already_issued`). Credentials may be
  issued **before** the instance registers.
- **Rotation** (Core-level API; no HTTP endpoint ships): moves ACTIVE →
  GRACE with a **24 h grace period** (hardcoded); at most two valid versions
  per instance; older GRACE versions expire.
- **Revocation** (`DELETE /v1/auth/credentials/{service_id}/{instance_id}`,
  admin): marks all ACTIVE+GRACE versions REVOKED; idempotent.
- Expiry is checked at verify time, not by a background job.

### Storage

- In-memory only (`internal/auth/store.go`); no persistence, no file
  backend. A restart loses all issued credentials — re-issue after restart.
- Only SHA-256 hashes stored; two-level locking (store + per instance).
- **No cleanup on deregistration** — deliberate: credentials survive
  deregistration/re-registration because they are bound to the identity pair
  and generations are checked at operation time. Terminal versions are
  removed opportunistically at issuance/rotation; instance records are
  bounded indirectly by the registry's max-instance caps.

### Admin surface protection

- Admin endpoints exist only when `admin_secret` / `MESHHUB_ADMIN_SECRET` is
  non-empty (empty = routes not registered, startup warns).
- `X-Admin-Secret` header, constant-time comparison; **fail-closed**: no
  configured secret → every admin/data endpoint returns 401.
- The secret is never logged and never appears in error messages.
- Client IP comes from `RemoteAddr` only — `X-Forwarded-For` is **not**
  trusted.
- Per-IP sliding-window rate limits: 10/min (issuance), 30/min (other admin
  ops); `429 rate_limited` without a `Retry-After` header. Admin auth is
  checked before rate limiting.
- There is no SIGHUP/config reload — changing the secret requires a restart.

---

## Resource boundaries

### Implemented limits

| Boundary | Limit | Enforcement |
|----------|-------|-------------|
| Service count | 1,000 | registry, at registration |
| Instances per service | 100 | registry, at registration |
| Total instances | 10,000 | registry, at registration |
| Per-instance queue | 1,000 messages | non-blocking enqueue; overflow rejected |
| Payload memory budget | 512 MiB aggregate | atomic reserve/release before admission |
| Pending requests | 10,000 | atomic, per service AND global; tokens released on every terminal path |
| Request body (message + lifecycle endpoints) | `max_body_size_bytes` (default 10 MiB) | `MaxBytesReader` → `413` |
| Admin request body | 1 KiB | `MaxBytesReader` → `413` |
| Admin rate limits | 10/min issuance, 30/min ops per IP | sliding window → `429` |
| Heartbeat timeout | 30 s | stale instances marked `unhealthy` (never auto-removed) |
| Poll window | clamped to `write_timeout − write_timeout/6` | silent clamp (fix T-2) |
| Credential grace | 24 h | rotation |

### Not implemented (specified in the security baseline, absent in code)

Connection limits, concurrent-request limits, per-instance/aggregate poll
limits, unhealthy-instance eviction TTL, subscription/topic limits,
per-service issuance limiting, auth-failure rate limiting. The system's
primary defense against these remains network-level isolation (below).

---

## Transport security

**Current code state: HTTP-only.** The server calls `ListenAndServe` — there
is no TLS listener, no certificate configuration, no trusted-proxy
configuration anywhere in the codebase.

**Proposed policy — not yet approved; awaiting an explicit owner decision.**
The proposal is: TLS mandatory for all production deployments including
private networks; plain HTTP acceptable only for localhost development;
termination at the hub or a reverse proxy both acceptable; TLS 1.2 minimum;
forwarded headers trusted only from configured proxy CIDRs. Until the owner
decides, treat this section as a recommendation, not a settled requirement.

**Working assumption today: MeshHub belongs on a trusted private network.**
It is not suitable for untrusted or public deployment as-is.

### Recommended deployment pattern (today)

```
[services] --HTTPS/mTLS--> [reverse proxy: TLS termination, body limits,
                             IP allowlists, rate limiting] --> [MeshHub :8080,
                             private network only]
```

- Terminate TLS at a reverse proxy (nginx/traefik/envoy); keep MeshHub on a
  private interface or localhost.
- Enforce at the proxy what MeshHub does not: request body limits on the five
  unbounded endpoints, connection limits, IP allowlists.
- Firewall `/metrics` and the observability UI — both are unauthenticated or
  admin-secret-protected but should not be internet-exposed.
- Set `MESHHUB_ADMIN_SECRET` in production; with it empty, all admin and
  observability data endpoints are dead (401) — which is safe but also means
  no credential issuance.
- Run with `auth_phase=protected` (operations authenticated) or `full`
  (everything authenticated) in anything beyond development; `observe` is a
  migration/development mode with zero auth.

---

## Open security findings

Documented, measured, and not fixed pending separate approval:

| ID | Severity | Finding | Mitigation today |
|----|----------|---------|------------------|
| S-4 | P3 | Credential lookup O(N) when auth enforced | fleet sizes within registry caps keep N small |
| S-5 | P3 | Admin rate limiters use a global mutex + O(IPs) cleanup | admin endpoints are off the hot path |
| S-3 | P3 | Single-responder loop caps ~7–8k RPS per instance | run more instances (operational, not security) |

Resolved during the audit: T-1/S-1 (poll wakeup collapse), T-2 (poll window
clamp), M-1 (serialization pooling) — see
[Performance](07-performance.md#optimizations-applied-during-the-audit).

Fixed 2026-12-07: E-1 (request-path errors now carry typed codes — 507
queue_full, 503 no_healthy_instances/budget_exceeded/pending_limit_exceeded,
404 not_found, 408, 499; see
[HTTP API](04-http-api.md#error-contract). 507 queue_full was later
superseded by 503 destination_busy when the request queue was removed —
requests are handed off directly, never buffered); E-2 (admission rejections are
typed `503` codes, no longer flattened to 500); M-3/H-1 (all five lifecycle
endpoints enforce `max_body_size_bytes` via `MaxBytesReader` → `413`,
closing the unauthenticated observe-phase memory-exhaustion vector).

---

## Security checklist for operators

1. `auth_phase` = `protected` or `full` outside development.
2. `MESHHUB_ADMIN_SECRET` set; stored outside the repo; rotated by restart.
3. Issue one credential per instance via `/v1/auth/register-client`; store
   each service's key in its secret manager; the key is shown once.
4. Revoke credentials on instance decommission (`DELETE /v1/auth/credentials/...`).
5. MeshHub on a private network; TLS + body limits + IP allowlists at a
   reverse proxy.
6. `/metrics` and `/v1/observability/*` firewalled from untrusted networks.
7. Clients generate globally unique MessageIDs (the server trusts callers —
   duplicate IDs corrupt correlation; finding E-4).
8. Remember: credentials do not survive a hub restart (in-memory store) —
   re-issue or re-provision after restarts.