# MeshHub Documentation

MeshHub is a standalone, in-memory communication hub for microservices:
service registry and discovery, synchronous request/response, asynchronous
pub/sub, and long-poll delivery — all over plain HTTP, in a single Go binary
with no external dependencies.

| Document | What it covers |
|----------|----------------|
| [01 — Overview](01-overview.md) | Purpose, goals, capabilities, architecture, design decisions |
| [02 — Getting Started](02-getting-started.md) | Build, run, first request/response and pub/sub exchange |
| [03 — Go SDK](03-sdk-usage.md) | Typed client: registration, heartbeats, request/response, pub/sub, polling |
| [04 — HTTP API](04-http-api.md) | Endpoint reference, request/response formats, error contract |
| [05 — Configuration](05-configuration.md) | Config file, environment variables, all tunables and defaults |
| [06 — Monitoring](06-monitoring.md) | Prometheus metrics, health probes, structured logging |
| [07 — Performance](07-performance.md) | Benchmarks, scaling behavior, applied optimizations |
| [08 — Reliability](08-reliability.md) | Delivery semantics, backpressure, failure behavior, graceful shutdown |
| [09 — Security](09-security.md) | Trust model, authentication phases, resource boundaries, deployment guidance |

Runnable examples live in [`examples/`](../examples/README.md) (request/response,
pub/sub, and a combined client/worker). Benchmark harnesses live in
[`benchmarks/`](../benchmarks/README.md).