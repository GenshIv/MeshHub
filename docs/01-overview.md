# MeshHub — Overview

**MeshHub** is a standalone, in-memory communication hub for microservices.
It gives a mesh of services four things natively, over plain HTTP:

1. **Service registry and discovery** — services register, heartbeat, and are
   discoverable by other services.
2. **Synchronous request/response** — a caller sends a request and receives
   the correlated response in one blocking operation.
3. **Asynchronous pub/sub (auxiliary)** — publishers emit events to topics;
   every subscribed instance receives an independent copy. A secondary,
   lightweight notification mechanism, not an event backbone.
4. **Reliable in-process delivery mechanics** — direct request handoff into
   per-instance poll slots (one outstanding request each), round-robin load
   balancing across healthy instances, and long-poll message retrieval with
   backpressure.

MeshHub is a single Go binary with no external dependencies: no database, no
broker, no message queue infrastructure. All state is in memory (single-node
by design), and all communication happens over HTTP with JSON payloads.

---

## The problem it solves

A microservice mesh accumulates communication infrastructure faster than it
accumulates features. To make services talk to each other, a team typically
assembles and operates several separate systems:

- a **service registry** (e.g., Consul, etcd) for discovery and health;
- a **message broker** for asynchronous messaging and event fan-out;
- **glue code** in every service that ties the two together — matching
  responses to requests, transport-level failure paths;
- and the operational overhead of each additional system: provisioning,
  configuration, monitoring, security updates, upgrade coordination, and a
  larger surface for misconfiguration.

None of these pieces owns the communication problem *as a whole*. Discovery,
routing, delivery, correlation, and observability end up split across
components and teams, and every failure mode is assembled from the seams
between them — which is exactly where debugging time and operational cost
go.

MeshHub's answer is to own the whole problem in one place: **a single
transparent component that covers registry, request/response, pub/sub, and
delivery mechanics natively**, deployed as one process that services talk to
over plain HTTP. Correlation and transport-level failure paths belong to
MeshHub; retries and business-level reactions to errors remain the
responsibility of the calling service — MeshHub never retries and never hides
retries (see [Reliability](08-reliability.md)).

## Why MeshHub

- **One component, the whole problem.** Registry, routing, request/response
  correlation, pub/sub fan-out, bounded delivery, and observability live in
  one process instead of being stitched together from three or more
  infrastructure pieces plus per-service glue code.
- **Wire transparency.** Every message is a plain JSON envelope over plain
  HTTP. You can read, log, replay by hand, and debug any exchange with
  `curl` and standard tools — no binary protocols, no SDK-only wire formats,
  no proprietary tooling required to understand what is on the wire.
- **Runtime transparency.** The in-process observability window reconstructs
  exchanges, trace chains, and per-process sequences by TraceID without any
  service modification ([Monitoring](06-monitoring.md)). The window is a
  bounded, lossy diagnostic view, not an audit trail — where it is exact and
  where it is a sample is specified in that document.
- **Operations built in, not bolted on.** Prometheus `/metrics`, `/health/live`
  and `/health/ready` probes, structured NDJSON logging with trace IDs,
  graceful shutdown, and a phased authentication model ship with the binary.
- **Bounded and predictable.** Mailbox(1) request handoff, bounded event
  queues, a payload memory budget, registry caps, and pending-request limits
  mean the hub's resource use is finite and observable by construction —
  overload surfaces as typed errors (`503 destination_busy` and friends),
  not as silent degradation.
- **Honest semantics.** At-most-once delivery, in-memory state, explicit
  failure reporting. MeshHub states precisely what it guarantees and what it
  does not (see [Reliability](08-reliability.md)) — no hidden retries, no
  pretended durability.

## What this means for your business

- **Smaller infrastructure footprint.** One binary consolidates service
  discovery, inter-service request/response, lightweight notifications, and
  the transport infrastructure connecting them: fewer systems to provision,
  secure, monitor, patch, and upgrade — and less of them on the critical path
  of every request.
- **Faster time to market.** A typed Go SDK reduces integration to a
  register → heartbeat → send/poll loop. A caller's request/response is one
  blocking call with correlated results; no per-integration plumbing code.
- **Lower operational burden.** Health probes, metrics, structured logs, and
  graceful shutdown are built in from day one; capacity limits are explicit
  configuration, not surprises under load.
- **Cheaper debugging and incident response.** Wire-level transparency plus
  TraceID-based observability windows help a team identify the observed
  exchanges involved and understand how services interacted around the
  incident — without instrumenting services or decoding proprietary formats.
- **Security that fits existing infrastructure.** HTTP works with the
  reverse proxies, TLS termination, and network policies a team already
  operates; per-instance `mh_` credentials, phased auth (`observe` /
  `protected` / `full`), and external JWT transit to message destinations
  cover both hub-side and destination-side authentication
  ([Security](09-security.md)).

## Who it is for

MeshHub targets **small and medium service fleets on a trusted private
network** — within its registry caps (1,000 services, 100 instances per
service, 10,000 instances total) — whose communication needs are
request/response between services plus lightweight notifications, and where
running a registry, a broker, and their glue code costs more than the mesh
is worth.

Typical fits:

- internal service meshes where every hop is plain HTTP/JSON on a private
  network;
- request/response orchestration — one blocking call, one correlated
  response, round-robin across healthy instances;
- lightweight event/notification fan-out alongside the request core;
- constrained deployments (edge, on-premises, closed contours) where a
  single dependency-free binary is the entire infrastructure story.

## Guiding principles

- **Transparency.** At the wire level: plain JSON over plain HTTP, readable
  and debuggable with standard tools. At the runtime level: the observability
  window reconstructs exchanges by TraceID without service modification
  ([Monitoring](06-monitoring.md)).
- **HTTP-first, performance-conscious.** HTTP is chosen for its universality,
  compatibility with the security infrastructure a team already operates, and
  ease of integration — not as a trade-off against speed. Benchmarks
  demonstrate 48.7k–59.7k completed request/response exchanges per second on
  a 32-core test machine under the documented saturation scenarios, with zero
  observed errors (see [Performance](07-performance.md)).
- **Operational simplicity.** One binary, one config file, six environment
  variables, built-in metrics and probes.
- **Honest semantics.** MeshHub does not pretend to guarantee what it does
  not provide (see [Reliability](08-reliability.md)).

A future native binary protocol for closed contours (where connection
security is organized at the network level) is a possible evolution — not the
current design.

---

## Capabilities

### Service lifecycle and discovery

- `Register` — a service instance joins the mesh with a `service_id` and
  `instance_id`; registration yields a generation counter.
- `Heartbeat` — keeps an instance `healthy`; only healthy instances are
  routable and pollable. Timeout-based detection removes stale instances from
  routing (default 30 s timeout, checker runs at 1/4 of the interval).
- `Deregister` — explicit removal; seals the instance's poll slot (drains the
  mailbox, wakes parked pollers), cleans up pending requests and
  subscriptions.
- Discovery — list services, instances, and topics; instance and
  subscription listings carry full field data (wire shapes in
  [HTTP API](04-http-api.md#service-registry-endpoints)).

### Request/response

- A caller sends a `Type=request` envelope with a destination service and
  method; MeshHub routes it to a healthy instance (round-robin) and hands it
  off **directly** into that instance's poll slot — a mailbox holding one
  outstanding request. A second concurrent request to the same instance is
  rejected immediately with `503 destination_busy` (backpressure by
  rejection, never by buffering); scale hot destinations with more instances.
- The SDK's `SendRequest` is **one blocking call**: the response envelope is
  returned in the POST body of the original request.
- Correlation via `ParentID` and `TraceID`; the responder builds the response
  with the same ParentID/TraceID and a fresh MessageID.
- Multi-field validation on response delivery (ParentID, TraceID, method,
  source/destination) prevents mismatched or spoofed responses.

### Pub/Sub

- Topics are plain strings; subscribers register interest per instance.
- `Publish` fans the event out to every subscribed instance — each receives an
  independent copy through its own queue.
- Fan-out is independent: one subscriber's full queue does not block the
  others; partial publication is reported with per-subscriber counts.
- No consumer groups, no wildcards, no filtering — simple fan-out semantics.

**Positioning: auxiliary.** Pub/sub in MeshHub is a secondary, lightweight
notification mechanism — not an event backbone and not a replacement for a
broker. There are no delivery guarantees beyond enqueue, no consumer groups,
and no per-service load balancing. Note the asymmetry with request/response
(round-robin, one instance serves each request): pub/sub fan-out is
**per-instance** — a service with N subscribed instances receives N copies of
every event. If each event should be processed exactly once, subscribe
exactly one instance, or deduplicate on the consumer side.

### Delivery mechanics

- **Direct request handoff, no queueing.** Each instance's poll slot holds at
  most one outstanding request (buffered(1) mailbox); a concurrent second
  request is rejected immediately with `503 destination_busy`. Pub/sub events
  keep the per-instance bounded queue (default capacity 1000); event enqueue
  is non-blocking and fails when full.
- **Long-poll retrieval** (`Poll`) — the receiver blocks server-side until a
  message arrives or the window expires; a 408 timeout is a normal idle
  outcome, not an error.
- **Round-robin load balancing** across healthy instances of the destination
  service.

### Operations

- Health probes: `GET /health/live` (process alive), `GET /health/ready`
  (ready for traffic); legacy `GET /health` retained.
- Prometheus metrics at `GET /metrics`: request rates, latency histograms,
  queue depths, active/long-poll gauges, admission rejections, pub/sub
  fan-out outcomes.
- Structured JSON logging with trace IDs.
- Graceful shutdown on SIGINT/SIGTERM with a bounded drain timeout.
- Authentication in phases: `observe` (pass-through), `protected`, `full`
  (see [Security](09-security.md)).

---

## Architecture

MeshHub is a single process composed of interface-based components wired
together by `Core`, which acts as the central facade: all external
interactions (HTTP transport, SDK) go through Core; components do not call
each other directly.

```mermaid
flowchart LR
    subgraph Mesh["Service mesh"]
        S1[Service A<br/>SDK client]
        S2[Service B<br/>SDK client]
        S3[Service C<br/>SDK client]
    end

    subgraph MH["MeshHub (single process)"]
        T[HTTP Transport<br/>/v1/... endpoints]
        CORE[Core<br/>facade: validation,<br/>routing, correlation]
        REG[Registry<br/>services, instances,<br/>heartbeats, generations]
        RT[Router<br/>round-robin over<br/>healthy instances]
        MSG[Messaging]
        QM[QueueManager<br/>event FIFOs + poll slots]
        PR[PendingRegistry<br/>request/response correlation]
        SM[SubscriptionManager<br/>topic fan-out]
        MSG --- QM
        MSG --- PR
        MSG --- SM
        CORE --- REG
        CORE --- RT
        CORE --- MSG
        T --- CORE
    end

    S1 -- "register / heartbeat / send / poll / publish" --> T
    S2 -- "register / heartbeat / poll / respond" --> T
    S3 -- "register / heartbeat / subscribe / publish" --> T
```

### Request/response round-trip

One caller operation = one blocking POST. One responder operation = one
long-poll GET + one response POST.

```mermaid
sequenceDiagram
    participant C as Caller (SDK SendRequest)
    participant H as MeshHub
    participant R as Responder (SDK Poll + DeliverResponse)

    C->>H: POST /v1/messages/request (blocks)
    H->>H: validate, route to healthy instance (round-robin), hand off to poll slot
    R->>H: GET /v1/messages/poll (long-poll)
    H-->>R: request envelope
    R->>H: POST /v1/messages/response (ParentID/TraceID match)
    H->>H: resolve pending request, validate correlation
    H-->>C: response envelope returned in the original POST body
```

### Pub/Sub fan-out

```mermaid
sequenceDiagram
    participant P as Publisher (SDK Publish)
    participant H as MeshHub
    participant S1 as Subscriber 1
    participant S2 as Subscriber 2

    P->>H: POST /v1/messages/publish (topic)
    H->>H: resolve subscribers, enqueue a copy per instance
    H-->>P: counts (delivered / failed / partial)
    S1->>H: GET /v1/messages/poll
    H-->>S1: event copy 1
    S2->>H: GET /v1/messages/poll
    H-->>S2: event copy 2 (independent)
```

---

## Key design decisions

These decisions are final for the current design and should not change
without explicit justification:

| # | Decision | Rationale |
|---|----------|-----------|
| 1 | **SilentJSON as the sole JSON engine** | Zero-allocation, registry-based serialization; `encoding/json` is prohibited repository-wide (enforced by `tools/check_json_imports`) |
| 2 | **In-memory state** | Simplicity and speed for the MVP; no persistence across restarts; single process |
| 3 | **HTTP as primary transport** | Universally supported, debuggable, works with existing infrastructure |
| 4 | **Core as central facade** | Single entry point for validation, logging, error handling |
| 5 | **Interface-based components** | Testability, mock implementations, dependency injection |
| 6 | **Mailbox(1) direct handoff; bounded event queues** | Backpressure by rejection on the request path (no buffering, no hidden latency), bounded memory, FIFO ordering for events |
| 7 | **Round-robin load balancing** | Simple, fair distribution across healthy instances |
| 8 | **Heartbeat-based health detection** | Explicit liveness reporting; unhealthy instances excluded from routing |
| 9 | **ParentID/TraceID correlation** | Request/response matching and trace propagation without extra infrastructure |
| 10 | **At-most-once delivery** | No ACKs, retries, or redelivery; messages are lost if the hub crashes before delivery |
| 11 | **Topic fan-out pub/sub (auxiliary)** | Independent copy per subscribed instance; no consumer groups; not an event backbone — a secondary notification mechanism around the request/response core |
| 12 | **Long-poll retrieval** | Works with plain HTTP infrastructure; no WebSocket/SSE needed |

---

## What MeshHub is not

- **Not a message broker replacement for durable workloads.** No persistence,
  no replay, no offsets, no exactly-once semantics.
- **Not a multi-node cluster.** Single process; horizontal scaling would
  require distributed coordination (a possible future phase, not present).
- **Not a workflow engine.** No retries, circuit breakers, DLQ, or scheduled
  delivery.
- **Not a service registry replacement for cross-datacenter discovery.** The
  registry is in-process and lives only as long as MeshHub does.

---

## Documentation map

| Document | Contents |
|----------|----------|
| [02-getting-started.md](02-getting-started.md) | Build, run, first message exchange |
| [03-sdk-usage.md](03-sdk-usage.md) | Go SDK: registration, request/response, pub/sub, examples |
| [04-http-api.md](04-http-api.md) | Full HTTP API reference and error contract |
| [05-configuration.md](05-configuration.md) | Config file, environment variables, defaults |
| [06-monitoring.md](06-monitoring.md) | Metrics, health probes, logging, operational monitoring |
| [07-performance.md](07-performance.md) | Benchmark results, scaling behavior, applied optimizations |
| [08-reliability.md](08-reliability.md) | Delivery semantics, backpressure, failure behavior, shutdown |
| [09-security.md](09-security.md) | Trust model, authentication phases, resource boundaries |