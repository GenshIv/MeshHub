# MeshHub

A standalone, in-memory **communication hub for microservices**: service
registry and discovery, synchronous request/response delivered by direct
push, asynchronous pub/sub with long-poll event retrieval — all over plain
HTTP, in a single Go binary with no external dependencies.

Callers never need to know destinations' physical addresses: MeshHub routes
every message by logical `service_id` + `method`, balances load across
healthy instances, and **pushes** the request to the destination instance's
registered address — the destination's handler answers inside that same
push, and the response comes back inline in the caller's POST body.

## Features

- **Request/Response** — one blocking call: the hub pushes the request to
  the destination's registered address (SDK push handler at
  `/meshhub/request`), the destination's handler runs inside that push, and
  the response envelope returns in the original request's POST body. The
  call boundary is the correlation; `ParentID`/`TraceID` echo end-to-end.
- **Pub/Sub (auxiliary)** — lightweight topic fan-out: an independent copy
  per subscribed instance (no consumer groups, no per-service balancing);
  partial publication reported, never hidden. A secondary notification
  mechanism, not an event backbone.
- **Registry & discovery** — register / heartbeat / deregister with generation
  binding; round-robin routing across healthy instances.
- **Bounded delivery mechanics** — synchronous push with a fixed in-flight
  capacity array (overload rejected `503 capacity_exhausted`, never
  buffered), bounded per-instance event queues, long-poll event retrieval
  (408 idle timeout is normal), pub/sub memory budget.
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
| [03 — Go SDK](docs/03-sdk-usage.md) | Typed client + push handler: lifecycle, request/response, pub/sub, errors |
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
  core/                 Core facade: validation, routing
  registry/             services, instances, heartbeats, generations
  router/               round-robin over healthy instances
  messaging/            synchronous push client, in-flight capacity array, event queues, subscriptions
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

Canonical medians of 3 full-suite repetitions (21/21 PASS per run) under the
**synchronous-push** request architecture, 2026-12-11. Same machine:
32-thread Ryzen 9 7950X3D, 256-byte payloads, loopback:

| Metric | Result |
|--------|--------|
| **Sustained** (C8 callers → 32 instances) | 67.8k RPS at 12.3 CPU cores, p50 109 µs; 30 s stability: 2.02M requests, 0 errors, 0 mismatches, 0 rejections |
| **Concurrency sweep** (W callers ↔ W instances) | 172.0k RPS at 32 callers (p50 143 µs), CPU-wall plateau at 64; zero errors at every point |
| **Saturation** (32 services × 2 callers) | 175.9k RPS at 27.1 CPU cores, fairness 1.02, zero rejections |
| **Burst** | 96/96 simultaneous requests delivered, p50 1.04 ms, p99 1.65 ms, 0 errors |
| **Batch vs sequential** (latency-bound) | single caller: batch-4 = 2.13× fewer µs/msg; fan-out to 16 services: 4.44× msg/s — legs run parallel through the pool |
| **Capacity ladder** (16 services × 100 instances) | all arms converge at ~44–50k msg/s — bound by the hub's global push-connection pool (1 600 rotating destinations vs a 1 024-slot idle pool), not by the delivery machinery; see docs/07 |
| **MeshHub price** | ≈2.1× the per-message CPU of a bare HTTP echo round trip (~329 vs ~157 µs·core/msg), ~27.5 KB/msg allocated |

Versus the mailbox(1) era on the same machine: sustained **+73% RPS at −21%
cores**, sweep peak **2.6×**, saturation **3.3×** with zero rejections
(instead of 43% busy-rejected), burst p50 **3×** faster. The mailbox-era
table is kept as the historical baseline in docs/07.

Methodology, full tables, the ladder connection-pool finding, the
regression/disclosure ledger, and the mailbox/queue-era historical numbers:
[docs/07-performance.md](docs/07-performance.md).