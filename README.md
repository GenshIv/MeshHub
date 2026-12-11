# MeshHub

A standalone, in-memory **communication hub for microservices**: service
registry and discovery, synchronous request/response, asynchronous pub/sub,
and long-poll message delivery — all over plain HTTP, in a single Go binary
with no external dependencies.

Services never need to know each other's physical addresses: MeshHub routes
every message by logical `service_id` + `method`, balances load across
healthy instances, and correlates responses back to their callers.

## Features

- **Request/Response** — one blocking call; the response envelope returns in
  the original request's POST body; correlation via `ParentID`/`TraceID`.
- **Pub/Sub (auxiliary)** — lightweight topic fan-out: an independent copy
  per subscribed instance (no consumer groups, no per-service balancing);
  partial publication reported, never hidden. A secondary notification
  mechanism, not an event backbone.
- **Registry & discovery** — register / heartbeat / deregister with generation
  binding; round-robin routing across healthy instances.
- **Bounded delivery mechanics** — direct request handoff into a per-instance
  mailbox(1) (overload rejected `503 destination_busy`, never buffered),
  bounded per-instance event queues (backpressure), long-poll retrieval (408
  idle timeout is normal), memory budget, pending request caps.
- **Operations built in** — Prometheus `/metrics`, `/health/live` +
  `/health/ready` probes, NDJSON structured logging, in-process observability
  window with a built-in UI, graceful shutdown.
- **Honest semantics** — at-most-once delivery, in-memory state, explicit
  failure reporting. No persistence, no retries, no DLQ — by design.

## Quick start

```bash
# build and run (defaults: observe auth mode, listen on :8080)
go build -o meshhub ./cmd/meshhub
./meshhub

# verify
curl -s http://localhost:8080/health/ready
# => {"status":"ready"}
```

Run the reference applications (two terminals each):

```bash
# responder
go run ./examples/request-response/responder/ -service-id echo-responder
# requester
go run ./examples/request-response/requester/ -destination echo-responder -count 3
```

Full instructions, curl-level wire examples, and the SDK quickstart:
**[docs/02-getting-started.md](docs/02-getting-started.md)**.

## Documentation

| Document | What it covers |
|----------|----------------|
| [01 — Overview](docs/01-overview.md) | Purpose, goals, capabilities, architecture, design decisions |
| [02 — Getting Started](docs/02-getting-started.md) | Build, run, first exchange |
| [03 — Go SDK](docs/03-sdk-usage.md) | Typed client: lifecycle, request/response, pub/sub, errors |
| [04 — HTTP API](docs/04-http-api.md) | Every endpoint, wire formats, error contract |
| [05 — Configuration](docs/05-configuration.md) | Config file, environment variables, defaults |
| [06 — Monitoring](docs/06-monitoring.md) | Metrics, health probes, logging, observability UI |
| [07 — Performance](docs/07-performance.md) | Benchmarks, scaling behavior, applied optimizations |
| [08 — Reliability](docs/08-reliability.md) | Delivery semantics, backpressure, failure behavior |
| [09 — Security](docs/09-security.md) | Trust model, auth phases, resource boundaries, deployment |

## Repository layout

```
cmd/meshhub/            server entrypoint (no CLI flags — env + config file)
internal/
  core/                 Core facade: validation, routing, correlation
  registry/             services, instances, heartbeats, generations
  router/               round-robin over healthy instances
  messaging/            poll slots (request mailboxes), event queues, pending registry, subscriptions
  transport/http/       HTTP server, all /v1 endpoints, middleware
  auth/                 credentials store, Bearer middleware, principals
  config/               immutable startup configuration
  metrics/ logging/     Prometheus series; NDJSON structured logging
  observability/        bounded behavior window, deviations, views
  monitoring/           optional push-signal monitor (inert without a sink)
  budget/               aggregate payload memory budget
sdk/go/                 official Go client SDK (part of this module)
examples/               runnable reference apps (request-response, pubsub, combined)
benchmarks/             load-test scenarios (MESHBENCH=1)
tools/check_json_imports  enforces the SilentJSON-only rule
```

## Development

```bash
go test ./...                      # unit + integration tests
go test -race ./...               # race detector
MESHBENCH=1 go test ./benchmarks -v -timeout 60m   # full benchmark suite
go run ./tools/check_json_imports                  # JSON-import enforcement
```

### Project rules

- **SilentJSON only.** `github.com/GenshIv/silentjson/v2` is the sole JSON
  engine repository-wide; `encoding/json` is prohibited in all Go code
  (enforced by `tools/check_json_imports`).
- **Documentation in English**; code comments in English.
- All changes go through `gofmt`.

## Performance in one table

Medians of 3 repetitions under the mailbox(1) direct-handoff request path
(no request queue — overload is rejected `503 destination_busy` at once;
pub/sub keeps its event queues), measured after the 2026-12-10 routing
hot-path fix and the 2026-12-11 batch worker pool. Canonical quiet-window
×3 re-run (resident inference server off) on 2026-12-11†. Measured on a
32-thread Ryzen 9 7950X3D, 256-byte payloads, loopback:

| Metric | Result |
|--------|--------|
| **Sustained** (C8 callers → 32 instances, 4×) | 39.2k RPS at 15.6 CPU cores, p50 158 µs; 30 s stability run: 1.18M requests, 0 mismatches, 0 orphans (≤9 busy) |
| **Concurrency sweep** (1 instance per caller) | 57.0k ok RPS at 16 callers, peaking at 65.0k with 64 — ~7–8× the queue-era plateau; excess concurrency rejected busy at once (0.3–9.4% of attempts at 16–64 callers) |
| **Saturation** (32 services × 1 instance × 2 callers) | 54.1k ok RPS at 22.8 CPU cores, fairness 1.03; 43% of attempts busy-rejected (M=2 mailbox(1) topology); CPU per ok request +8% vs queue era (was +43% in the 2026-12-10 window) |
| **Batch vs sequential** (capacity ladder, W=16..256 workers)† | individual peaks at **~63k msg/s** (W=16–32, easing to ~59k at W=256); batch-of-4 **~76k flat (+20–28%)**; batch-of-16 **~82–84k (+29–43%)** — best arm at every W, no collapse anywhere (busy ≤1.2%, individual only, at W=256). Batch legs run through a fixed worker pool (2026-12-11): handoffs paced to ≤ pool-size concurrent, the past-capacity collapse (busy 96–99% → 0.8k msg/s) is gone (busy ≤0.4%). 1 caller (latency-bound): 10.5k → 25.1k (**2.40×**, canonical ×3) |
| **Burst** | 96/96 simultaneous requests delivered, p50 3.11 ms, p99 3.79 ms, 0 errors — 5 ms window, the most state-sensitive scenario (previous window: p50 1.15 ms at the same p99) |
| **Long-poll delivery** (blocked poll) | 287 µs receipt lag p50 (queue-era 123.7 µs — measured regression, under investigation) |

† Canonical quiet-window ×3 medians (2026-12-11, model off): the dedicated
ladder run plus two suite ×3 runs — 9 reps agree within ±3%. The routing
hot-path fix (per-message copy+sort of every instance, 40% of all allocated
bytes per pprof) lifted every ladder arm +24–49%. A stub-echo baseline puts
the bare-HTTP generator ceiling at ~120–143k msg/s: MeshHub + responder add
≈25 KB/msg and ≈2.9–3.1× the per-message CPU of a bare HTTP round trip.

Methodology, full tables, the regression/disclosure ledger, and the
queue-era historical numbers: [docs/07-performance.md](docs/07-performance.md).