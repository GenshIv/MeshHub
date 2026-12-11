# MeshHub Example Applications

Small, runnable Go programs that demonstrate how microservices communicate
through MeshHub using the official Go SDK (`meshhub/sdk/go`).

These are reference implementations, not a framework. Each program is a
self-contained `package main` with concrete application types for its
payloads. No broker, workflow engine, persistence, retry, ACK, DLQ, or
consumer-group semantics are introduced anywhere in the examples.

## Prerequisites

- Go (matching the repository's toolchain)
- A running MeshHub instance (see below)
- The official Go SDK — `meshhub/sdk/go` (built into this repository)

No credentials are hardcoded. Every example is configured from environment
variables (`MESHUB_BASE_URL`, `MESHUB_SERVICE_ID`, `MESHUB_INSTANCE_ID`,
`MESHUB_CREDENTIAL`) or command-line flags, with observe-mode (no
credential) defaults.

## Prerequisites: start MeshHub

From the repository root:

```bash
go run ./cmd/meshhub
```

or build and run it:

```bash
go build -o /tmp/meshhub-server ./cmd/meshhub
MESHUB_ADDRESS=127.0.0.1:8080 /tmp/meshhub-server
```

The default is observe mode on `:8080` (no authentication). Health check:

```bash
curl -s http://localhost:8080/health
# => {"status":"ready"}
```

The commands below assume the default observe-mode instance on
`http://localhost:8080` — leave `-base-url` off, or pass
`-base-url http://<host>:<port>` to point elsewhere.

## Example A — Request/Response

**Purpose.** Show a client/server request/response exchange: a requester
service sends a request, a responder service receives and produces the
response, and the requester correlates the response (ParentID/TraceID) and
processes it.

**Layout.**

```
examples/request-response/
├── requester/   # client: sends bounded number of requests
└── responder/   # server: push handler answers each request inside the push call
```

**Run** (two terminals):

```bash
# terminal 1 — the responder (long-lived; keep running)
go run ./examples/request-response/responder/ \
  -base-url http://localhost:8080 -service-id echo-responder

# terminal 2 — the requester (bounded run, exits on failure)
go run ./examples/request-response/requester/ \
  -base-url http://localhost:8080 -destination echo-responder \
  -count 3 -request-timeout 10s -interval 500ms
```

**Expected flow.**

1. The responder runs an HTTP server with `sdk.PushHandler` mounted at
   `sdk.PushPath`, `Register`s **with its push `Address`** (and heartbeats).
   The requester `Register`s and heartbeats the same way. Registration
   marks an instance `registered`, not `healthy` — only a heartbeat flips it
   to healthy, and only healthy instances can be routed to.
2. The requester sends `Type=request` envelopes (`Method=echo`) with a
   bounded per-request context.
3. The hub pushes each request to the responder's registered address; the
   responder's handler parses the payload and answers **inside that same
   call** (the SDK builds the response envelope: same ParentID/TraceID,
   fresh MessageID).
4. The response envelope comes back inline in the requester's POST body.
5. The requester parses the response payload, reports the round-trip time,
   and exits with code 0 only if every request was delivered.

**Expected output (requester).**

```
[requester] registered as echo-requester/echo-requester-1 (generation 1)
[requester] request 1: response in 170ms from echo-responder: echoed by echo-responder: hello from the requester (request 1/3) (parent=req-... trace=trace-...)
...
[requester] all 3 request(s) delivered
[requester] deregistered
```

If the destination is unavailable or never answers, the requester reports
the actual outcome (`failed (HTTP 502, code "delivery_failed")`,
`failed (HTTP 504, code "delivery_timeout")`, or
`timed out after ... (destination ... did not answer)`), prints
`NOT delivered`, and exits with code 1 — without silently retrying or
hiding the failure.

**Flags.** `base-url`, `service-id`, `instance-id`, `credential`,
`destination`, `method` (default `echo`), `text`, `count`,
`request-timeout`, `interval` (requester); `address` (responder — the URL
the hub pushes to, default `http://localhost:9092`).

## Example B — Pub/Sub

**Purpose.** Show a topic subscription and an event publisher: one service
subscribes to a topic, another publishes events to it, and the subscriber
receives each event through the existing long-polling mechanism.

**Layout.**

```
examples/pubsub/
├── subscriber/   # long-lived; polls a topic
└── publisher/   # bounded run; publishes events
```

**Run** (two terminals):

```bash
# terminal 1 — the subscriber (keep running)
go run ./examples/pubsub/subscriber/ \
  -base-url http://localhost:8080 -service-id event-subscriber -topic events

# terminal 2 — the publisher (bounded run)
go run ./examples/pubsub/publisher/ \
  -base-url http://localhost:8080 -topic events -count 3 -interval 2s
```

**Expected flow.**

1. Both services `Register` (and heartbeat).
2. The subscriber `Subscribe`s to the topic and enters the receive loop
   (`long-poll`, default 1s window). A 408 `timeout` from Poll is a normal
   idle-window outcome — not an error.
3. The publisher `Publish`s `Type=event` envelopes carrying the topic.
4. The subscriber receives each event (same Topic, same MessageID, same
   Source, shared read-only payload bytes) through `Poll`.
5. Both sides clean up: the subscriber unsubscribes and deregisters on
   shutdown; the publisher deregisters on exit.

**Expected output (publisher).**

```
[publisher] registered as event-publisher/event-publisher-1 (generation 1)
[publisher] event 1/3: published — topic=events subscribers=1 delivered=1 failed=0
...
[publisher] all 3 events published
[publisher] deregistered
```

**Expected output (subscriber).**

```
[subscriber] subscribed to topic "events" (status=subscribed)
[subscriber] event received evt-... (topic=events source=event-publisher): notification — event 1/3 published by event-publisher
...
[subscriber] unsubscribed from "events"
[subscriber] deregistered
```

**Flags.** `base-url`, `service-id`, `instance-id`, `topic`,
`credential`, `poll-timeout` (subscriber); `count`, `interval` (publisher).

## Example C — Combined communication

**Purpose.** Show request/response and pub/sub coexisting between the same
two services without introducing a broker or workflow engine: a single
worker serves requests through its push handler and events through an event
poll loop, and a client alternates between publishing an event and sending
a task per round.

**Layout.**

```
examples/combined/
├── worker/   # long-lived; push handler (requests) + event poll loop (events)
└── client/   # bounded run; publishes an event + sends a task per round
```

**Run** (two terminals):

```bash
# terminal 1 — the worker (keep running)
go run ./examples/combined/worker/ \
  -base-url http://localhost:8080 -service-id worker -topic events

# terminal 2 — the client (bounded run)
go run ./examples/combined/client/ \
  -base-url http://localhost:8080 -destination worker -topic events \
  -count 2 -request-timeout 10s
```

**Expected flow.**

1. Both services `Register` (and heartbeat) — the worker registers **with
   its push `Address`**; it also `Subscribe`s to the topic.
2. Per round, the client (a) publishes an event to the topic and (b) sends
   a request with `Method=process-task` and waits for the response.
3. The worker serves both paths independently:
   - requests arrive as pushes (`sdk.PushHandler`) → parse the task, build
     the result, answer inside the push call;
   - the event loop `Poll`s the queue (events only) → parse the event and
     log it (with the explicit note that receiving an event means it was
     delivered to the queue — **not** that it was durably processed).
4. Both sides deregister on shutdown.

**Expected output (client).**

```
[client] registered as client/client-1 (generation 1)
[client] round 1: published (published): subscribers=1 delivered=1 failed=0
[client] round 1: response in 343ms from worker: task=task-1 result=processed by worker: task-1
...
[client] all 2 rounds completed
[client] deregistered
```

**Expected output (worker).**

```
[worker] push server listening on :9093 at http://localhost:9093
[worker] registered as worker/worker-1 (generation 1, address http://localhost:9093)
[worker] subscribed to topic "events" (status=subscribed)
[worker] event evt-... (topic=events source=client): task-submitted — task 1/2 submitted by client
[worker] request req-... (method=process-task) from client: task=task-1
[worker] responding to req-... (to client)
...
[worker] unsubscribed from "events"
[worker] deregistered
```

**Flags.** `base-url`, `service-id`, `instance-id`, `topic`, `destination`,
`credential`, `count`, `request-timeout` (client); `poll-timeout` (event
window, worker); `address` (worker — the URL the hub pushes to, default
`http://localhost:9093`).

## Keys: configuration and graceful shutdown

- **Configuration**: `-base-url`, `-service-id`, `-instance-id`,
  `-credential`, plus per-example flags; all have environment-variable
  equivalents (`MESHUB_BASE_URL`, `MESHUB_SERVICE_ID`,
  `MESHUB_INSTANCE_ID`, `MESHUB_CREDENTIAL`) and sensible observe-mode
  defaults. No credentials are hardcoded anywhere.
- **Heartbeats are required.** Registration marks an instance `registered`,
  not `healthy`. Only a heartbeat (`Heartbeat`) flips it to `healthy`, and
  only healthy instances can be routed to or polled. The long-lived
  programs (responder, subscriber, worker) heartbeat immediately on
  startup and on a 10-second cadence until shutdown; the short-lived
  programs heartbeat once after registration (they finish well inside the
  30-second heartbeat timeout). A program that never heartbeats will fail
  to receive or to be routed to.
- **Graceful shutdown**: every example handles SIGINT/SIGTERM via
  `signal.NotifyContext`. On shutdown, long-lived programs stop the
  heartbeat goroutine, wait for it to exit (no goroutines are left
  running), then unsubscribe/deregister. Short-lived programs deregister on
  exit. Cleanup uses a bounded, fresh 5-second context, so it is not
  cancelled by the shutdown signal itself.
- **Exit codes**: the bounded programs exit non-zero when one or more
  operations fail. The long-lived programs exit cleanly when stopped.

## Known limitations

- **No at-least-once semantics.** Messages are not persisted. There is no
  durable processing guarantee: receiving an event or a response does not
  mean it was durably processed. If a service crashes before processing a
  message, the message is lost — this is by design (no persistence,
  retries, ACKs, DLQ, or consumer groups are introduced).
- **No automatic retries.** Each example performs each operation once and
  reports the actual outcome. A failed publish or request is not
  silently retried. An indeterminate outcome after a transport failure is
  reported as such.
- **Poll timeout is normal.** `Poll` is a long-poll; a 408 `timeout` is
  the expected idle-window outcome and is not treated as an error.
- **Deregistration on `os.Exit` is skipped.** The bounded programs set the
  exit code from a `run()` function so the deferred deregistration runs
  before the process exits. (In-process fatal exits before registration
  skip cleanup, but nothing is registered at that point.)
- **Fresh `registered` state is not healthy.** A newly registered instance
  cannot receive messages until it heartbeats. Long-lived programs send an
  immediate heartbeat and then a periodic one; short-lived programs send an
  immediate one and finish well inside the timeout window.
- **Routing requires healthy instances, pushes require addresses.** If the
  destination has no healthy instance, requests fail with `503
  no_healthy_instances` (or `404 not_found` when the method is unknown);
  if a routed instance is unreachable or silent, they fail with `502
  delivery_failed` / `504 delivery_timeout` — all reported as not delivered.
- **Partial publication is reported, not retried.** A publish that returns
  `206 partially_published` (or a `publish_failed` result with
  failed > 0) is reported with the per-subscriber error details, not
  treated as an error to retry.
- **The publish endpoint reports the counts and error strings from the
  last server attempt.** It does not guarantee delivery to every
  subscriber — a server crash mid-fan-out leaves partial state.
