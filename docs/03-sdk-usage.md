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
`healthy`; only healthy instances are routed to. Services that **receive**
requests must register with `Address` set — the URL the hub pushes to (their
`sdk.PushHandler` is mounted at `Address` + `sdk.PushPath`); a routed
instance without an address fails the exchange with `502 delivery_failed`.

```go
reg, err := client.Register(ctx, sdk.RegisterRequest{
    ServiceID: "payments",
    InstanceID: "payments-1",
    Name:      "payments",          // optional metadata
    Version:   "1.0.0",             // optional
    Address:   "http://10.0.0.5:9092", // required to RECEIVE requests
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

`SendRequest` sends a `type=request` envelope. The hub pushes it to the
destination in one synchronous HTTP call; the destination's handler runs
inside that call and its business response comes back **inline** — the
response envelope is the return value (no second call, no polling):

```go
reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
defer cancel()

resp, err := client.SendRequest(reqCtx, &sdk.MessageEnvelope{
    MessageID:   "req-1",              // informational; unique for readable logs
    TraceID:     "trace-1",            // carried end-to-end
    Source:      "caller",             // your service_id
    Destination: "payments",           // target service_id
    Method:      "charge",
    Type:        sdk.TypeRequest,
    Timestamp:   time.Now().Unix(),
    Payload:     sdk.RawMessage(`{"amount":42}`),
})
if err == nil {
    // resp.ParentID == "req-1", resp.TraceID == "trace-1",
    // resp.Source/Destination swapped.
}
```

Behavior under failure:

- The context deadline governs the wait. On expiry the error is a
  `*TransportError` wrapping `context.DeadlineExceeded` — **the destination
  may still complete the work** (nothing is pending in the hub; the answer
  simply has nowhere to go). The SDK never retries.
- The SDK pre-validates the envelope locally (message_id, trace_id, source,
  destination, `type=request`, method, non-zero timestamp, and — when set —
  `http_method` against the standard verb list, plus rejection of `mh_`
  hub credentials in `auth`) — invalid envelopes never reach the wire.
- Any server-side delivery failure surfaces as `*APIError` carrying the
  server's typed code: `404 not_found` (unknown destination/method),
  `503 no_healthy_instances` / `capacity_exhausted` (in-flight array full),
  `502 delivery_failed` (unreachable / non-2xx / malformed answer / no
  registered address), `504 delivery_timeout`, `408 timeout`, `499
  cancelled` — branch on `apiErr.Code`/`apiErr.StatusCode` to tell permanent
  from transient failures ([HTTP API](04-http-api.md#error-contract)).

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
  `SendRequest` (plus: the batch must not be empty) — one invalid envelope
  fails the whole call **before anything reaches the wire**. Duplicate
  `message_id` values are harmless (IDs are informational).
- Server-side validation and routing are all-or-nothing and the batch is
  size-bounded (`400 batch_too_large` over the hub's `max_batch_requests`);
  see [HTTP API — batch form](04-http-api.md#batch-form-json-array-body).
- Legs push **in parallel** through a fixed worker pool (synchronous
  outside, parallel inside); each leg holds one in-flight capacity slot, so
  a batch of N holds up to N slots. The first leg failure cancels the
  siblings and fails the call.
- Non-2xx answers surface as `*APIError` exactly like `SendRequest`.

### Responder — serve the push

The destination runs a real HTTP server with `sdk.PushHandler` mounted at
`sdk.PushPath` (`/meshhub/request`) and registers with that server's URL as
its `Address`. The hub pushes each routed request there; your handler runs
**synchronously inside the push call**, and its return value becomes the
caller's response:

```go
mux := http.NewServeMux()
mux.Handle(sdk.PushPath, sdk.PushHandler("payments",
    func(ctx context.Context, req *sdk.IncomingRequest) (sdk.RawMessage, error) {
        // req.Payload is the caller's raw request bytes — decode with
        // SilentJSON (see examples/request-response/responder/).
        // req carries MessageID, TraceID, Source, Destination, Method,
        // HTTPMethod, and Auth (the caller's transit credential — never
        // logged, never validated by the SDK).
        out, err := charge(ctx, req.Payload)
        if err != nil {
            return nil, err // → 500 handler_error; the error text is NEVER transmitted
        }
        return out, nil // → 200; the hub wraps it into the response envelope
    }))
srv := &http.Server{Addr: ":9092", Handler: mux}
```

The handler builds nothing itself: on success the SDK writes the response
envelope (`parent_id` = the request's `message_id`, same `trace_id`,
swapped source/destination, echoed `method`, fresh `message_id`, no `auth`)
as the push call's HTTP response. Contract details the handler can rely on:

- The handler's `ctx` is cancelled when the sender gives up or the hub's
  delivery window expires — long-running handlers must watch it.
- A returned error answers `500 handler_error` **without leaking the error
  text**; business-level failures belong in the response payload with a nil
  error.
- Non-POST pushes get `405`; malformed JSON `400 invalid_json`; a
  non-`request` envelope `400 validation_error`; a body over 10 MiB `413`.
  The hub maps any non-2xx to `502 delivery_failed` for the sender.
- `PushHandler(serviceID, handler)` panics on an empty service ID or a nil
  handler — a construction-time programming error.

> **Poll carries events only.** `GET /v1/messages/poll` no longer serves
> requests — under the push model a request never waits in a queue. See the
> Pub/Sub section below and `examples/combined/worker/` (push handler for
> requests + poll loop for events in one service).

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

// Events arrive through Poll — the poll path carries events only; requests
// are pushed to the destination's push handler and never land in a queue.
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
| MessageID | `message_id` | yes | informational identifier — never a correlation key (correlation happens through the synchronous push call); duplicates are harmless |
| ParentID | `parent_id` | on responses | = request's `message_id`; stamped by the destination's `PushHandler` onto the response envelope |
| TraceID | `trace_id` | yes | carried end-to-end |
| WorkflowID | `workflow_id` | no | opaque passthrough; server does not interpret it |
| Auth | `auth` | no | the single authentication field, mapped per hop (header toward the hub, this field toward the destination). On `SendRequest` you may set it explicitly to a per-destination key — the server transits it as-is; when empty, the server fills it from your bearer token. `mh_` credentials are never transited (the SDK rejects them locally, the server with `400`); events: the server overwrites any value. Response envelopes are constructed by the destination's `PushHandler` and carry no auth. On `Poll` (events) it carries the publisher's transited token |
| Source | `source` | yes | a **service_id**, not an instance |
| Destination | `destination` | requests/responses | NOT required for events |
| Method | `method` | request/response | MUST be empty for events |
| HTTPMethod | `http_method` | no (requests) | caller-declared HTTP verb transited to the destination (e.g. `"DELETE"`); distinct from `method`, the application-level operation. The server validates it against the standard verb list (case-insensitive), normalizes to upper case, and transits it unchanged. Only meaningful on requests; MUST be empty for events (the SDK rejects non-empty values locally) |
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
request-path failures carry typed codes (`502 delivery_failed`,
`503 capacity_exhausted`, `504 delivery_timeout`, `404 not_found`, …) you
can branch on.

## Best practices

1. **Keep MessageIDs unique for readability** (e.g. atomic sequence +
   service prefix). They are informational — correlation happens through the
   synchronous push call and duplicate IDs are harmless — but unique IDs
   make logs, traces, and analytics readable.
2. **Heartbeat every ~10 s** for long-lived services; timeout is 30 s. A
   program that never heartbeats can neither receive nor be routed to.
3. **Bound every call with a context**; make the caller's deadline exceed
   the destination's expected work time (and stay inside the hub's push
   delivery backstop, `push_delivery_timeout`, default 30 s).
4. **Client deadline ≠ delivery outcome.** A `DeadlineExceeded` on
   `SendRequest` is indeterminate — the destination may have already
   completed the work; nothing is pending in the hub, so the answer simply
   has nowhere to go. Decide per business case whether to retry with
   idempotency handling.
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