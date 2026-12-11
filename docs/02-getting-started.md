# Getting Started

This guide takes you from a fresh checkout to a working message exchange:
build and run MeshHub, send your first request/response, publish your first
event — first with `curl` (to see the wire protocol), then with the Go SDK
(the recommended integration path).

## Prerequisites

- Go toolchain (the repository is developed with go1.27.4).
- No external services: MeshHub is a single self-contained binary; all state
  is in memory.

## Build and run the server

```bash
# build
go build -o meshhub ./cmd/meshhub

# run with defaults: observe auth mode, listen on :8080, admin disabled
./meshhub
# or during development
go run ./cmd/meshhub
```

There are **no command-line flags** — configuration comes from environment
variables and an optional JSON file (see
[Configuration](05-configuration.md)):

```bash
MESHUB_ADDRESS=:9090 ./meshhub
MESHUB_CONFIG=/etc/meshhub/config.json MESHHUB_ADMIN_SECRET=... ./meshhub
```

Verify the server is up:

```bash
curl -s http://localhost:8080/health/ready
# => {"status":"ready"}
```

## Hello world: the example applications

The repository ships three runnable reference applications
(`examples/`, full guide in [`examples/README.md`](../examples/README.md)):

```bash
# terminal 1 — long-lived responder (registers with its push address,
#              heartbeats, answers each request inside the push call)
go run ./examples/request-response/responder/ \
  -base-url http://localhost:8080 -service-id echo-responder

# terminal 2 — bounded requester (sends 3 requests, exits 0 only if all delivered)
go run ./examples/request-response/requester/ \
  -base-url http://localhost:8080 -destination echo-responder \
  -count 3 -request-timeout 10s -interval 500ms
```

Pub/Sub variant:

```bash
# terminal 1 — subscriber
go run ./examples/pubsub/subscriber/ \
  -base-url http://localhost:8080 -service-id event-subscriber -topic events

# terminal 2 — publisher
go run ./examples/pubsub/publisher/ \
  -base-url http://localhost:8080 -topic events -count 3 -interval 2s
```

## First exchange with curl (the wire protocol)

Everything below works against a default-mode server (observe: no
credentials). Three concepts matter up front:

1. **Registration is not enough.** A freshly registered instance is
   `registered`, *not* `healthy`. Only a heartbeat flips it to healthy, and
   only healthy instances can be routed to.
2. **Generations.** `register` returns a server-assigned `generation`.
   Heartbeat and unregister must carry the current generation; a stale one
   gets `409 stale_generation`.
3. **Requests are pushed.** The hub delivers a request with a single
   synchronous HTTP POST to the destination's registered `address` — the
   SDK push handler mounted at `/meshhub/request`. The business response is
   that call's HTTP response and comes back inline in the sender's POST
   body. A responder is therefore a real HTTP server, and there is no
   response-delivery call to make.

### Terminal 1 — the responder

Run the example responder: it registers **with its push address**,
heartbeats, and answers every request inside the push call:

```bash
go run ./examples/request-response/responder/ \
  -base-url http://localhost:8080 -service-id echo \
  -address http://localhost:9092
```

Its wire steps, if you want to replicate them with curl: `POST
/v1/services/register` with `"address":"http://localhost:9092"` and
`"methods":["echo"]`, then `POST /v1/services/heartbeat` with the returned
generation (full shapes in [HTTP API](04-http-api.md)).

### Terminal 2 — the requester

```bash
# register + heartbeat yourself
curl -s -X POST http://localhost:8080/v1/services/register \
  -d '{"service_id":"echo-requester","instance_id":"echo-requester-1"}'
# => {"status":"registered",...,"generation":1}
curl -s -X POST http://localhost:8080/v1/services/heartbeat \
  -d '{"service_id":"echo-requester","instance_id":"echo-requester-1","generation":1}'
# => {"status":"ok"}

# send a request — this POST blocks while the hub pushes the envelope to
# the responder and the responder's handler runs; the response envelope
# IS the 200 body
curl -s -X POST http://localhost:8080/v1/messages/request \
  -H 'Content-Type: application/json' \
  -d '{"message_id":"req-1","trace_id":"trace-1","source":"echo-requester","destination":"echo","type":"request","method":"echo","timestamp":'$(date +%s)',"payload":{"text":"hello"}}'
# => {"message_id":"<fresh>","parent_id":"req-1","trace_id":"trace-1",
#     "source":"echo","destination":"echo-requester","method":"echo",
#     "type":"response","timestamp":...,"payload":{"text":"echoed by echo: hello"}}
```

One exchange, one call: nothing else to send, nothing to poll for. If the
destination is unreachable or its handler fails, this same POST answers
with a typed error (`502 delivery_failed`, `504 delivery_timeout`, ...)
instead of a response envelope.

## First pub/sub exchange with curl

```bash
# terminal 1 — subscriber: register + heartbeat "sub"/"sub-1" (as above), then:
curl -s -X POST http://localhost:8080/v1/topics/subscribe \
  -d '{"service_id":"sub","instance_id":"sub-1","topic":"events"}'
# => {"status":"subscribed",...}
curl -s "http://localhost:8080/v1/messages/poll?service_id=sub&instance_id=sub-1&timeout=30s"
# events arrive through this poll — the poll path carries events only
# (requests never land here; they are pushed to the destination directly)

# terminal 2 — publisher: register + heartbeat "pub"/"pub-1", then:
curl -s -X POST http://localhost:8080/v1/messages/publish \
  -H 'Content-Type: application/json' \
  -d '{"message_id":"evt-1","trace_id":"trace-2","source":"pub","type":"event","topic":"events","timestamp":'$(date +%s)',"payload":{"order":7}}'
# => 200 {"status":"published","topic":"events","subscribers":1,"delivered":1,"failed":0}
#    206 {"status":"partially_published",...,"errors":[...]} — some subscriber queues were full
#    500 {"status":"publish_failed",...} — nothing delivered
```

Note: for events, `destination` is not required (the server sets it per
subscriber) and `method` must be empty; `topic` is required.

## Minimal Go integration

The typed SDK (`meshhub/sdk/go`) is the recommended way to integrate —
full guide in [SDK Usage](03-sdk-usage.md):

```go
client, err := sdk.NewClient("http://localhost:8080") // observe mode: no credential
if err != nil {
    log.Fatal(err)
}

reg, err := client.Register(ctx, sdk.RegisterRequest{
    ServiceID: "orders", InstanceID: "orders-1", Methods: []string{"create"},
})
if err != nil {
    log.Fatal(err)
}
if _, err := client.Heartbeat(ctx, reg.ServiceID, reg.InstanceID, reg.Generation); err != nil {
    log.Fatal(err) // registration alone is NOT healthy
}

resp, err := client.SendRequest(ctx, &sdk.MessageEnvelope{
    MessageID: "req-1", TraceID: "trace-1",
    Source: "orders", Destination: "echo",
    Method: "echo", Type: sdk.TypeRequest,
    Timestamp: time.Now().Unix(),
    Payload:   sdk.RawMessage(`{"text":"hello"}`),
})
// resp.ParentID == "req-1", resp.TraceID == "trace-1", identity swapped
```

If your service also *receives* requests, register it with `Address` set
(the URL the hub pushes to) and mount `sdk.PushHandler` on your HTTP
server — the full pattern is in [SDK Usage](03-sdk-usage.md).

## Clean shutdown

- SDK/example services: on SIGINT/SIGTERM, stop heartbeating, then
  `Unsubscribe` (subscribers) and `Deregister` with a **fresh bounded
  context** (~5 s) that the shutdown signal cannot cancel.
- MeshHub itself: SIGINT/SIGTERM triggers graceful shutdown bounded by
  `shutdown_timeout` (default 15 s); `/health/ready` flips to 503 at the
  start of shutdown while `/health/live` stays 200 until the process exits.

## What's next

| You want to... | Read |
|----------------|------|
| Integrate a Go service deeply | [03 — SDK Usage](03-sdk-usage.md) |
| Call MeshHub from any language / see every endpoint and error code | [04 — HTTP API](04-http-api.md) |
| Configure timeouts, auth phase, admin secret | [05 — Configuration](05-configuration.md) |
| Scrape metrics, watch the observability UI | [06 — Monitoring](06-monitoring.md) |
| Understand delivery guarantees and failure behavior | [08 — Reliability](08-reliability.md) |
| Enable authentication | [09 — Security](09-security.md) |