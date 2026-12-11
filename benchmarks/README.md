# MeshHub Benchmarks

Reproducible load-test and benchmark scenarios for MeshHub. Results and
analysis: [`docs/07-performance.md`](../docs/07-performance.md).

## What these scenarios do

Every scenario drives the **real server stack** end to end:
`core.NewCore()` + the real HTTP transport (`internal/transport/http`) +
the real SDK client (`sdk/go`) over loopback TCP. Nothing is mocked; all
serialization goes through SilentJSON (SDK and server registries).

Scenarios are **gated behind `MESHBENCH=1`** so the standard
`go test ./...` check stays fast and green:

```bash
# everything (takes several minutes; use a generous timeout)
MESHBENCH=1 go test ./benchmarks -v -timeout 60m

# individual scenario groups
MESHBENCH=1 go test ./benchmarks -run TestTransport  -v -timeout 30m
MESHBENCH=1 go test ./benchmarks -run TestPerf      -v -timeout 30m
MESHBENCH=1 go test ./benchmarks -run TestRes       -v -timeout 30m
MESHBENCH=1 go test ./benchmarks -run TestObsCost   -v -timeout 15m
```

Results are printed as `BENCH|<label>|...` lines, one fact per line, for
mechanical extraction into the reports.

## Files

| File | Scenarios |
|---|---|
| `harness_test.go` | Server/core startup (plain or TLS serving), core-option passthrough, SDK client factory (optional TLS trust), registration+heartbeat (with push address), push responder (plain or TLS), closed-loop caller workers, latency/CPU/memory measurement helpers |
| `transport_test.go` | Full request/response cycle; concurrency sweep (RPS, p50/p95/p99/max); multi-instance routing distribution; core saturation (N=1–32 independent services × 2 closed-loop callers, aggregate CPU/RPS scaling); publish fan-out (1/10/50 subscribers); routing error-contract probe |
| `performance_test.go` | Sustained allocations/GC/CPU; event poll-window vs WriteTimeout boundary |
| `resilience_test.go` | 30 s sustained stability (bucketed drift; strictly zero-error under push); 96-request burst; uneven load between services; instance disconnect/recovery (in-flight pushes fail at the transport layer, new requests fail at routing until re-registration); subscriber churn |
| `observability_cost_test.go` | Logging/observability price A/B: io.Discard vs /dev/null vs /dev/null+processor sink (production wiring) |
| `batch_test.go` | Batch scenarios: (1) amortization — same total volume via individual `SendRequest` calls vs `SendRequestBatch` at sizes 2–32 into one destination service; (2) fan-out — batches of 16 into 16 distinct services (independent push legs) vs individual, throughput + latency; (3) latency scaling sweep B=1..16 into B distinct services proving the legs run in parallel (sublinear) rather than serializing; (4) single-caller sequential — ONE caller sends the same volume as strictly sequential individual calls vs batches of 4, no concurrency anywhere (the direct "N sequential round trips vs one parallel fan-out call" comparison); (5) capacity ladder — offered load driven at W=16..256 workers until each arm's delivered rate plateaus (16 services × 100 instances; individual vs batch-of-4 vs batch-of-16). All verify batch response order and payload echo |
| `baseline_test.go` | Stub no-op baseline — the load harness's own cost (generator + SDK client + loopback HTTP + minimal echo) with MeshHub logic removed; mirrors the capacity ladder's individual arm so real-hub arms difference against it |
| `remote_test.go` | Remote-hub clean CPU — the `meshhub` binary in a separate process on loopback; per-process CPU accounting attributes the hub's share directly |
| `direct_vs_hub_test.go` | MeshHub's own request-path price — the same echo handler, payload, envelope pools and per-call work over plain HTTP direct to the responder vs through the hub (W=1 latency point, W=32 throughput point); delta attributes the second HTTP pair plus validation/routing/CAS/middleware |
| `tls_test.go` | TLS overhead — both legs encrypted (caller→hub, hub→destination push client via `core.WithPushHTTPClient`), self-signed ECDSA P-256 with unconditional client trust (crypto cost, not certificate plumbing); plaintext arm vs TLS arm at W=1/W=32 with discarded heap-warmup windows |
| `multihub_test.go` | Real horizontal scaling — K separate `meshhub` binary processes (K=1/2/4), 16 services × 8 instances sharded across hubs, 32 workers per hub; aggregate/per-hub RPS and per-hub CPU from `/proc/<pid>/stat`; plus the federation-gap probe (cross-hub destination → clean instant `404 not_found`, owning-hub request succeeds) |
| `capacity_saturation_test.go` | Capacity-array saturation — fill all slots against a black-hole destination, then both release paths: instant `503 capacity_exhausted` for the overflow wave (exact counts pin the configured capacity), exact release on sender cancel, exact release on the delivery-timeout backstop; echo probe after each phase proves zero leaks. Runs at 16 384 slots by default (`MESHBENCH_CAPSAT_N`) — a 65 536 concurrent hold exceeds this machine's per-tuple port range and available RAM (see the scenario's doc comment) |

## Measurement configuration (methodology summary)

- **Server**: `DefaultServerConfig()` — WriteTimeout 30 s, event-poll
  default 30 s, event-queue capacity 1000/instance, in-flight request
  capacity 65536 (CAS slot array), push delivery backstop 30 s, pub/sub
  memory budget 512 MB, registry caps 1000 services / 100 instances per
  service / 10000 total (`core.NewCore()` defaults). AuthPhase defaults to
  `PhaseObserve` (middleware pass-through; identity carried in
  envelopes/query params).
- **Logger**: baseline scenarios use `io.Discard` and no processor, to
  isolate transport/core cost. `observability_cost_test.go` measures the
  logging/observability price separately (A/B), mirroring
  `cmd/meshhub/main.go` wiring in its cfg3.
- **Clients**: SDK clients with a tuned `http.Transport`
  (`MaxIdleConns=4096`, `MaxIdleConnsPerHost=1024`,
  `IdleConnTimeout=2m`). The SDK default transport keeps only 2 idle
  connections per host; without tuning, connection churn — not the server —
  would dominate at high concurrency.
- **Correctness validation**: every scenario verifies payload echo
  byte-for-byte (`mismatch` counter) and cross-checks client-side
  completions against server-side responder counters; error outcomes are
  classified by HTTP status + error code. Queue depth is independently read
  from the `/metrics` endpoint.
- **Payload**: fixed 256-byte JSON payload; message/trace IDs are **globally
  unique** via a package-level atomic sequence (`mhbench-<seq>-<worker>-<n>`).
  IDs are informational under the push model (correlation happens through the
  synchronous call and duplicates are harmless) — uniqueness is kept so logs,
  traces, and mismatch accounting stay readable across concurrent caller loops.
- **Environment**: record `go version`, CPU model, core count, and RAM
  before each run (the reports document the machine used).

## Profiles

CPU/memory profiles for confirming limits (run one scenario at a time):

```bash
MESHBENCH=1 go test ./benchmarks -run TestTransport_Throughput_ConcurrencySweep \
  -cpuprofile=/tmp/meshhub-cpu.prof -memprofile=/tmp/meshhub-mem.prof -timeout 30m
go tool pprof -top -nodecount=30 /tmp/meshhub-cpu.prof
go tool pprof -top -nodecount=30 /tmp/meshhub-mem.prof
```

Note: the profile covers the whole `go test` process (server + client
goroutines); read hot frames accordingly.

Committed evidence copies from the audit run are in `profiles/` — **pre-push
artifacts** (2026-12-06/11 mailbox-era window; regenerate with the commands
above for current push-architecture profiles):

- `sweep-cpu.prof` / `sweep-mem.prof` — captured from
  `TestTransport_Throughput_ConcurrencySweep` (single instance) on the
  documented machine;
- `saturation-cpu.prof` / `saturation-mem.prof` — captured from
  `TestTransport_CoreSaturation` (post-T-1-fix, 2026-12-06) to identify the
  aggregate-plateau wall (docs/07-performance.md).

```bash
go tool pprof -top -nodecount=30 benchmarks/profiles/sweep-cpu.prof
go tool pprof -top -sample_index=alloc_space -nodecount=30 benchmarks/profiles/sweep-mem.prof
go tool pprof -top -nodecount=30 benchmarks/profiles/saturation-cpu.prof
```

They confirm the hot-path limits cited in the reports: network syscalls
dominate CPU (`Syscall6` ~21% single-instance; ~17% at saturation), envelope
serialization dominates allocations (`sdk marshalJSON` + server
`MarshalEnvelope` ~29–30%), and at saturation the GC/allocator family takes
~⅓ of CPU (docs/07-performance.md). They are point-in-time artifacts;
regenerate with the commands above for a current run.

## Known measurement caveats

- Loopback TCP only: no network latency, no TLS. Numbers are an upper bound
  for real-network deployments.
- Scenarios run sequentially within a package (no `t.Parallel`), and the
  whole suite should run on an otherwise idle machine.
- `TestPerf_PollWriteTimeoutBoundary` takes ~25 s (a 35 s poll window against
  the 30 s WriteTimeout, with a 60 s client deadline and server-side metric
  sampling). Since the T-2 fix (2026-12-06) it asserts the *fixed* behavior:
  the window is clamped to 25 s, the client receives a clean 408, and the
  long-poll timeout counter delta is exactly 1 (no idempotent-retry
  amplification). Pre-fix it took ~60 s and documented the defect.
- `TestTransport_CoreSaturation` runs up to 32 independent services × 8
  callers concurrently (~6 s per level, ~1 min total); it is the only scenario
  that deliberately engages many cores at once.
- `TestObsCost_LoggingAB` RPS deltas between configs are within run-to-run
  variance (each config runs on a freshly started server with independent GC
  state); the reliable observability signals are the processor drop counter and
  the profiled marshal allocation share, not the RPS comparison.
- The GOMAXPROCS sensitivity check (docs/07-performance.md) reuses
  `TestPerf_Sustained_AllocationsGC` with `GOMAXPROCS=1..32`. Always pass
  `-count=1`: the `go test` cache is **not** invalidated by environment
  changes the test does not read via `os.Getenv`, so without it every value
  silently returns the cached result of the first run.