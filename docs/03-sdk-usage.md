# Go SDK Usage

The official client library is `meshhub/sdk/go` (package `sdk`) — a typed,
transport-faithful client for the MeshHub HTTP API. It adds **no broker
semantics**: no persistence, no ACKs, no retries, no consumer groups. What
you see is what MeshHub does (see
[Reliability](08-reliability.md)).

Dependencies: Go standard library + SilentJSON only.

## Installation

The SDK lives inside the MeshHub repository as part of module `meshhub`.
For an application in the same repository, import it directly:

```go
import sdk "meshhub/sdk/go"
```

For an external module, point Go at the repository with a `replace`
directive:

```
require meshhub v0.0.0
replace meshhub => /path/to/meshProject
```

## Client construction

```go
client, err := sdk.NewClient("http://localhost:8080")
```

`NewClient(baseURL string, opts ...Option) (*Client, error)` — the URL must
be non-empty, parseable, scheme `http`/`https`, with a host. The returned
`*Client` is immutable and **safe for concurrent use**.

Options:

| Option | Effect |
|--------|--------|
| `WithHTTPClient(h *http.Client)` | Replace the underlying HTTP client (nil ignored). Default: `&http.Client{}` — **no timeout**; deadlines are governed solely by your contexts |
| `WithCredential(token string)` | Send `Authorization: Bearer <token>` on every request. Empty = no credential (observe mode). The token may be an `mh_` hub credential or an external JWT — the hub dispatches on prefix and transits non-`mh_` tokens to destinations in the envelope's `auth` field. The SDK never generates or validates tokens |

Every call sends `Accept: application/json`, and `Content-Type:
application/json` when there is a body.

> **High-concurrency note.** The SDK's default transport keeps only **2 idle
> connections per host**. Under heavy load, connection churn — not the
> server — becomes the bottleneck. The benchmark harness uses a tuned
> transport; do the same in production load generators:
>
> ```go
> transport := &http.Transport{
>     MaxIdleConns:        4096,
>     MaxIdleConnsPerHost: 1024,
>     IdleConnTimeout:     2 * time.Minute,
> }
> client, _ := sdk.NewClient(baseURL, sdk.WithHTTPClient(&http.Client{Transport: transport}))
> ```

## Service lifecycle: register → heartbeat → healthy

A registered instance is **not** reachable yet. Only a heartbeat flips it to
`healthy`; only healthy instances are routed to and polled.

```go
reg, err := client.Register(ctx, sdk.RegisterRequest{
    ServiceID: "payments",
    InstanceID: "payments-1",
    Name:      "payments",          // optional metadata
    Version:   "1.0.0",             // optional
    Methods:   []string{"charge"},  // optional
})
if err != nil {
    return err
}
// reg.Generation is server-assigned — the ONLY handle later calls need.

// Keep the instance healthy: heartbeat on a cadence well inside the
// 30 s heartbeat timeout (examples use 10 s).
if _, err := client.Heartbeat(ctx, reg.ServiceID, reg.InstanceID, reg.Generation); err != nil {
    return err
}

// On shutdown (fresh bounded context — not the cancelled one):
sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
_, _ = client.Deregister(sctx, reg.ServiceID, reg.InstanceID, reg.Generation)
```

**Generations.** The server assigns a monotonically increasing `generation`
per `(service_id, instance_id)` registration. Re-registering the same pair
replaces the identity with a NEW generation; heartbeats/deregistrations
carrying an old generation fail with `409 stale_generation`. Heartbeat and
unregister require a non-zero generation.

## Request/response

### Caller — one blocking call

`SendRequest` sends a `type=request` envelope and **blocks until the
destination's response returns through MeshHub**; the response envelope is
the return value (no second call needed):

```go
reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
defer cancel()

resp, err := client.SendRequest(reqCtx, &sdk.MessageEnvelope{
    MessageID:   "req-1",              // MUST be globally unique
    TraceID:     "trace-1",            // carried end-to-end
    Source:      "caller",             // your service_id
    Destination: "payments",           // target service_id
    Method:      "charge",
    Type:        sdk.TypeRequest,
    Timestamp:   time.Now().Unix(),
    Payload:     sdk.RawMessage(`{"amount":42}`),
})
if err != nil {
    // resp.ParentID == "req-1", resp.TraceID == "trace-1",
    // resp.Source/Destination swapped. Validate correlation client-side.
}
```

Behavior under failure:

- The context deadline governs the wait. On expiry the error is a
  `*TransportError` wrapping `context.DeadlineExceeded` — **the server may
  still complete the exchange internally**. The SDK never retries.
- The SDK pre-validates the envelope locally (message_id, trace_id, source,
  destination, `type=request`, method, non-zero timestamp, and — when set —
  `http_method` against the standard verb list, plus rejection of `mh_`
  hub credentials in `auth`) — invalid envelopes never reach the wire.
- Any server-side send failure surfaces as `*APIError` carrying the
  server's typed code: `404 not_found` (unknown destination/method),
  `503 no_healthy_instances` / `budget_exceeded` / `pending_limit_exceeded`,
  `503 destination_busy`, `408 timeout`, `499 cancelled` — branch on
  `apiErr.Code`/`apiErr.StatusCode` to tell permanent from transient
  failures ([HTTP API](04-http-api.md#error-contract)).

### Caller — one batch call

`SendRequestBatch` sends several `type=request` envelopes in a single call
and **blocks until all responses return**; the response envelopes come back
as a slice **in the same order as the input**:

```go
resps, err := client.SendRequestBatch(reqCtx, []*sdk.MessageEnvelope{
    {MessageID: "req-1", TraceID: "trace-1", Source: "caller",
     Destination: "payments", Method: "charge", Type: sdk.TypeRequest,
     Timestamp: time.Now().Unix(), Payload: sdk.RawMessage(`{"amount":42}`)},
    {MessageID: "req-2", TraceID: "trace-2", Source: "caller",
     Destination: "shipping", Method: "label", Type: sdk.TypeRequest,
     Timestamp: time.Now().Unix(), Auth: "per-service-key"},
})
// resps[0].ParentID == "req-1", resps[1].ParentID == "req-2", ...
```

- Every envelope is pre-validated locally with the same rules as
  `SendRequest` (plus: no duplicate `message_id` inside the batch, and the
  batch must not be empty) — one invalid envelope fails the whole call
  **before anything reaches the wire**.
- Server-side admission is all-or-nothing and the batch is size-bounded
  (`400 batch_too_large` over the hub's `max_batch_requests`); see
  [HTTP API — batch form](04-http-api.md#batch-form-json-array-body).
- Legs parallelize across **distinct destinations**: a destination instance
  holds one outstanding request (mailbox(1)), so two legs landing on the
  same instance fail the call with `503 destination_busy`.
- Non-2xx answers surface as `*APIError` exactly like `SendRequest`.

### Responder — poll and deliver

```go
for {
    env, err := client.Poll(ctx, "payments", "payments-1", 2*time.Second)
    if err != nil {
        var apiErr *sdk.APIError
        if errors.As(err, &apiErr) && apiErr.Code == "timeout" {
            continue // 408: idle window elapsed — NORMAL, not an error
        }
        if ctx.Err() != nil {
            return // shutting down
        }
        time.Sleep(250 * time.Millisecond)
        continue
    }
    if env.Type != sdk.TypeRequest {
        continue // events arrive through the same poll
    }

    _, err = client.DeliverResponse(ctx, &sdk.MessageEnvelope{
        MessageID:   newMessageID(),          // fresh, unique
        ParentID:    env.MessageID,           // the request's message_id
        TraceID:     env.TraceID,             // same trace
        Source:      "payments",              // responder
        Destination: env.Source,              // SWAPPED
        Method:      env.Method,              // same method
        Type:        sdk.TypeResponse,
        Timestamp:   time.Now().Unix(),
        Payload:     appPayload,              // your application's bytes
    })
    var apiErr *sdk.APIError
    if errors.As(err, &apiErr) && apiErr.Code == "unknown_pending" {
        // 404: the requester already gave up — expected race; log and continue
    }
}
```

`DeliverResponse` is validated server-side for correlation (ParentID,
TraceID, swapped identity, method) — a mismatched response gets
`404 unknown_pending`.

> **One poll loop handles both message types.** A single poll serves both a
> request handed off to the instance's poll slot and subscribed pub/sub
> events; switch on `env.Type` (see `examples/combined/worker/`).

## Pub/Sub

> **Auxiliary mechanism.** Pub/sub in MeshHub is a lightweight notification
> path around the request/response core — not an event backbone: no consumer
> groups, no per-service balancing, no guarantees beyond enqueue. Fan-out is
> per-instance: N subscribed instances of one service receive N copies of
> every event (subscribe a single instance if each event must be processed
> once).

### Publisher

```go
res, err := client.Publish(ctx, &sdk.MessageEnvelope{
    MessageID: "evt-1",
    TraceID:   "trace-1",
    Source:    "notifier",       // publisher's service_id
    Type:      sdk.TypeEvent,
    Topic:     "orders.created",
    Timestamp: time.Now().Unix(),
    Payload:   sdk.RawMessage(`{"id":7}`),
    // Method MUST be empty; Destination is NOT required (server sets it
    // per subscriber).
})
switch res.Status {
case "published":            // HTTP 200 — all subscribers enqueued
case "partially_published":  // HTTP 206 — res.Failed > 0, see res.Errors[]
case "publish_failed":       // HTTP 500 as *APIError — nothing delivered
}
```

`Delivered`/`Failed` are per-subscriber **enqueue** results, not delivery
guarantees. Partial publication is reported, not retried.

### Subscriber

```go
// Register + Heartbeat FIRST (subscription requires a registered instance), then:
if _, err := client.Subscribe(ctx, "notifier", "notifier-1", "orders.created"); err != nil {
    return err
}
defer func() {
    sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    _, _ = client.Unsubscribe(sctx, "notifier", "notifier-1", "orders.created")
    _, _ = client.Deregister(sctx, "notifier", "notifier-1", generation)
}()

// Events arrive through Poll — same loop as the responder above.
```

`Subscribe` and `Unsubscribe` are idempotent (subscribe twice = one
subscription; unsubscribe when absent = no-op). Each subscriber receives an
**independent copy** of every event.

## Discovery

```go
services, err := client.ListServices(ctx) // current service IDs; never nil
topics, err := client.ListTopics(ctx)     // topics with subscribers; never nil
```

Not exposed by the SDK (deliberately): instance-inspection GETs, admin
credential endpoints ("this SDK is a service client, not an admin tool"),
queue diagnostics.

## Types

### MessageEnvelope (the only wire structure)

| Field | JSON | Required | Notes |
|-------|------|----------|-------|
| MessageID | `message_id` | yes | unique per message (server trusts callers — see E-4) |
| ParentID | `parent_id` | on responses | = request's `message_id` |
| TraceID | `trace_id` | yes | carried end-to-end |
| WorkflowID | `workflow_id` | no | opaque passthrough; server does not interpret it |
| Auth | `auth` | no | the single authentication field, mapped per hop (header toward the hub, this field toward the destination). On `SendRequest` you may set it explicitly to a per-destination key — the server transits it as-is; when empty, the server fills it from your bearer token. `mh_` credentials are never transited (the SDK rejects them locally, the server with `400`); events: the server overwrites any value; responses carry none. On `Poll` it carries what the sender/hub placed there |
| Source | `source` | yes | a **service_id**, not an instance |
| Destination | `destination` | requests/responses | NOT required for events |
| Method | `method` | request/response | MUST be empty for events |
| HTTPMethod | `http_method` | no (requests) | caller-declared HTTP verb transited to the destination (e.g. `"DELETE"`); distinct from `method`, the application-level operation. The server validates it against the standard verb list (case-insensitive), normalizes to upper case, and transits it unchanged. MUST be empty for events (the SDK rejects non-empty values locally) |
| Topic | `topic` | events | |
| Type | `type` | yes | `sdk.TypeRequest` / `TypeResponse` / `TypeEvent` |
| Timestamp | `timestamp` | yes | Unix seconds, non-zero |
| Payload | `payload` | no | opaque bytes (`sdk.RawMessage = sj.RawMessage`); never interpreted by MeshHub |

**Payload ownership:** on the send path the bytes are caller-owned — don't
mutate them while the call is in flight. On the receive path (`Poll`,
`SendRequest`) the payload is freshly allocated and yours to keep. Payloads
are preserved byte-for-byte end to end.

### Response types

| Type | Fields |
|------|--------|
| `RegisterRequest` | ServiceID, InstanceID, Name?, Version?, Address?, Methods? |
| `RegistrationResponse` | Status, ServiceID, InstanceID, Generation (omitted on deregister) |
| `StatusResponse` | Status |
| `SubscriptionResponse` | Status, ServiceID, InstanceID, Topic |
| `PublishResponse` | Status (`published`/`partially_published`/`publish_failed`), MessageID, Topic, Subscribers, Delivered, Failed, Errors[] |

## Error model

Three distinct error classes — distinguish them with `errors.As`:

| Class | Meaning | Inspect |
|-------|---------|---------|
| `*sdk.APIError` | The server answered non-2xx | `StatusCode`, `Code` (stable wire code), `Message`, `Field`. When the body has no structured shape, `Code` is empty and `Message` holds the raw body (≤512 bytes). A 2xx with an undecodable body yields `Code: "invalid_response"` |
| `*sdk.TransportError` | The exchange itself failed (connection, client timeout, cancellation, unreadable body) | `Unwrap()` — use `errors.Is(err, context.Canceled / context.DeadlineExceeded)`. Non-2xx is never a TransportError and vice versa |
| plain `error` (`"meshhub: ..."`) | Local pre-validation failed — no wire traffic | message text |

```go
resp, err := client.SendRequest(ctx, env)
switch {
case err == nil:
    // success
case errors.Is(err, context.DeadlineExceeded):
    // indeterminate: the server may still complete the exchange
default:
    var apiErr *sdk.APIError
    if errors.As(err, &apiErr) {
        log.Printf("meshhub rejected: %s (http %d) field=%q", apiErr.Code, apiErr.StatusCode, apiErr.Field)
    }
}
```

The full server error-code table is in [HTTP API](04-http-api.md#error-contract).
Remember: `408 timeout` from `Poll` is a **normal** idle outcome, and
request-path failures carry typed codes (`503 destination_busy`,
`503 no_healthy_instances`, `404 not_found`, …) you can branch on.

## Best practices

1. **Generate globally unique MessageIDs** (e.g. atomic sequence + service
   prefix). The server keys pending requests by MessageID and silently
   overwrites duplicates — reusing an ID space across processes corrupts
   correlation (finding E-4).
2. **Heartbeat every ~10 s** for long-lived services; timeout is 30 s. A
   program that never heartbeats can neither receive nor be routed to.
3. **Bound every call with a context**; make the caller's deadline exceed
   the responder's poll window plus expected work time.
4. **Client deadline ≠ delivery outcome.** A `DeadlineExceeded` on
   `SendRequest` is indeterminate — the response may still arrive and be
   dropped as an orphan. Decide per business case whether to retry with a
   NEW MessageID and idempotency handling.
5. **Clean up with a fresh bounded context** on shutdown (5 s is the example
   convention): unsubscribe → deregister.
6. **Treat poll 408 as "try again"**, not an error.
7. **Tune the transport** under high concurrency (2 idle conns/host by
   default — see the note above).
8. **Don't mutate send-path payloads in flight**; received payloads are
   yours immediately.

## Runnable references

- `examples/request-response/` — requester + responder
- `examples/pubsub/` — publisher + subscriber
- `examples/combined/` — one worker handling requests AND events, one client
  doing both per round

Full run instructions and expected output:
[`examples/README.md`](../examples/README.md).