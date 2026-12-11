# Performance

All measurements were taken on the same machine under the same conditions
unless stated otherwise:

| Parameter | Value |
|-----------|-------|
| CPU | AMD Ryzen 9 7950X3D, 16 cores / 32 threads |
| RAM | 30.9 GiB (~21.5 GiB available at run time) |
| Go | 1.27.4 (GOMAXPROCS default = 32) |
| OS | Manjaro Linux, kernel 6.12, linux/amd64 |
| Network | loopback TCP only, no TLS — numbers are an upper bound for real-network deployments |
| Payload | fixed 256-byte JSON payload |
| Harness | real stack in-process: `core.NewCore()` + real HTTP transport + real SDK client; nothing mocked; SilentJSON serialization end to end |

Scenarios are reproducible with `MESHBENCH=1 go test ./benchmarks` (full
suite: 22/22 PASS, ~418 s at `-count=1`; see `benchmarks/README.md`).

Server defaults used throughout: WriteTimeout 30 s, poll window 30 s, event
queue capacity 1000/instance (pub/sub only — the request path has no queue:
mailbox(1) direct handoff, see below), memory budget 512 MB, pending bound
10 000, registry caps 1000 services / 100 instances per service / 10 000
total, heartbeat timeout 30 s, auth `PhaseObserve`.

---

## Measurements under the mailbox(1) direct-handoff architecture (2026-12-10)

The request queue is gone: each destination instance's poll slot is a mailbox
holding exactly one outstanding request, handed off directly into the parked
poller's select; concurrency beyond the instance count is rejected
`503 destination_busy` at once instead of buffering. Pub/sub keeps its
per-instance event queues.

All numbers below are **medians of 3 full-suite repetitions** (`-count=3`,
~21 min) on the machine above, except where a verification re-run is cited.
The queue-era sections at the bottom were measured on the same machine and
harness and serve as the comparison baseline.

**2026-12-11 update:** the pending canonical quiet-window re-run (resident
inference server off) landed. The sustained, sweep, saturation, capacity
ladder, amortization, single-caller, fan-out, fan-out-latency-scaling, burst
and long-poll scenarios carry their new medians below; the multi-instance
routing and publish fan-out tables were not re-run and keep their
2026-12-10 numbers.

### Sustained load and stability

C8 closed loop against 32 destination instances (4× over-provisioning),
25 ms responder windows:

| Metric | 15 s run † | 30 s × 5 buckets |
|--------|----------|------------------|
| Throughput (ok) | 31.9k RPS | 39.2k RPS (1.18M requests) |
| p50 latency | 225 µs | 158 µs |
| CPU cores | 16.3 | 15.6 |
| Allocations | 1.41 GB/s | 1.11 GB/s |
| GC cycles | 649 | 4,159 (~384 ms pauses) |
| Heap drift | +0.1 MB | ≤2.3 MB (abs) |
| Goroutine delta | — | 0 |
| Payload mismatches | 0 | 0 |
| Orphans | — | 0 |
| Errors | 0 | ≤9 busy (≤0.001%) |

† The 15 s column is the 2026-12-10 window (that test was not re-run in the
2026-12-11 quiet window); the 30 s column is the quiet-window ×3 median.

The first of the three 15 s iterations measured 15.3k RPS (cold-process
artifact); the median excludes it. The 30 s run's sporadic `destination_busy`
is round-robin drift at 4× provisioning (quiet-window ×3: 1/9/0 busy errors
across the three reps — ≤0.001%); zero-error assertions are no longer robust
over multi-hundred-thousand-request runs — see the ledger.

### Concurrency sweep (W callers ↔ W dedicated instances, 5 s, 25 ms window)

Quiet-window ×3 medians (2026-12-11):

| Callers | ok RPS | busy % | p50 | CPU cores | alloc/s |
|---------|--------|--------|-----|-----------|---------|
| 1 | 11,862 | ~0 | 78 µs | 2.0 | 427 MB |
| 2 | 20,730 | ~0 | 85 µs | 3.9 | 762 MB |
| 4 | 32,730 | 0.02 | 101 µs | 8.1 | 1.25 GB |
| 8 | 36,831 | 0.11 | 162 µs | 15.5 | 1.30 GB |
| 16 | 56,957 | 0.28 | 177 µs | 20.8 | 2.01 GB |
| 32 | 61,699 | 4.32 | 316 µs | 21.6 | 2.24 GB |
| 64 | 64,972 | 9.39 | 609 µs | 22.9 | 2.37 GB |

The queue-era plateau (7–8k RPS, finding S-3) is gone: one instance per
caller scales to **57k ok RPS at 16 callers and 65k at 64 — ~7–8× the old
ceiling** — with CPU scaling along. What a queue would have buffered is now
rejected `destination_busy` at once; at 1× provisioning round-robin drift
(completion order diverges from handoff order) rejects 0.3% / 4.3% / 9.4% of
attempts at 16 / 32 / 64 callers. p50 stays sub-millisecond up to 32 callers.
Every point sits above the 2026-12-10 window's table; the routing fix and
harness diet land hardest on the latency-bound low-caller points (C1 p50
109 → 78 µs, C1 8.6k → 11.9k ok RPS).

### Multi-instance routing (16 callers, 25 ms window, 5 s)

Same topology as the queue-era table (16 callers, one service):

| Instances | ok RPS | busy % | delivery fairness | CPU cores |
|-----------|--------|--------|-------------------|-----------|
| 16 (queue-era: 13,983) | 54,544 | 0.20 | max/min 1.00 | 25.6 |
| 32 | 54,541 | 0.008 | max/min 1.00 | 25.5 |
| 64 | 52,777 | ~0 | max/min 1.00 | 25.4 |

**3.9× the queue-era I16 throughput**, and CPU per ok request drops 33%
(703 → 470 µs·core). Throughput is caller-bound (it plateaus once instances ≥
callers); provisioning beyond the caller count only buys drift headroom
(0.2% → 0.008% → ~0 busy). Distribution stays perfectly even at every level.

### Core saturation (N services × 1 instance × 2 callers, 6 s)

Quiet-window ×3 medians (2026-12-11):

| Services | ok RPS | busy % of attempts | CPU cores | fairness |
|----------|--------|--------------------|-----------|----------|
| 1 | 12,046 | 29.6 | 2.2 | 1.00 |
| 2 | 22,312 | 23.6 | 4.7 | 1.00 |
| 4 | 31,797 | 21.0 | 9.8 | 1.00 |
| 8 | 38,608 | 23.5 | 18.9 | 1.00 |
| 16 | 55,706 | 32.8 | 21.9 | 1.01 |
| 32 | 54,121 | 43.0 | 22.8 | 1.03 |

The queue-era N32 run delivered 47.5k RPS on 18.7 cores with 0 errors under
M=8 callers/service (the queue absorbed the excess). This scenario uses M=2
(mailbox(1) + processing is the pipeline depth; M=8 has no direct-handoff
equivalent), so the topologies differ — but at 54.1k ok RPS the process
engages **22.8 cores: +14% the throughput of the queue-era point on +8% CPU
per ok request (was +43% in the 2026-12-10 window)**, and 43% of attempts
are busy-rejected. The routing fix and the batch worker pool closed most of
the CPU-per-message gap. Rejection churn plus per-instance idle polling is
the price of rejecting instead of buffering at this density.

### Batch vs sequential — direct comparison (quiet poll window, median of 3)

All batch scenarios run with responders parked on a quiet long-poll window
(server clamps to 25 s). A parked poller wakes instantly on mailbox handoff
regardless of window size — the window is not part of the measured latency —
but a short window (the earlier runs used 10 ms / 250 ms) makes thousands of
idle re-polls per second: emulated background load that pollutes exactly the
per-call deltas these scenarios isolate. Latencies below are real wall time
around real HTTP calls; throughputs are wall clock over the arm's full message
volume. The four comparison tables below carry the canonical quiet-window ×3
medians (2026-12-11, model off); the capacity ladder in this section is the
pre-fix historical record (superseded — the canonical post-fix ladder medians
are in the worker-pool section).

**Rough comparison — single caller, strictly sequential, 256 messages
(4 services × 1 instance):**

| Mode | p50 per message | p95 per message | p99 per message | p50 per call | Total wall | Throughput |
|------|-----------------|-----------------|-----------------|--------------|------------|------------|
| Sequential (1 message/call) | 81.4 µs | 123.5 µs | 235.4 µs | 81.4 µs | 24 ms | 10.5k msg/s |
| Batch of 4 (4 legs in parallel) | 36.0 µs | 53.7 µs | 66.1 µs | 144.0 µs | 10 ms | **25.1k msg/s (2.40×)** |

Per-message latency is the call's measured wall time attributed across the B
messages it carried (B is constant within an arm, so percentiles scale
linearly: pX(T/B) = pX(T)/B — measured wall time, not an emulated sum).

A 4-message batch call costs 1.8× a single-message call, not 4×: from the
parse point the legs are already in flight in parallel, and the call returns
when the last leg does. The caller issues 64 HTTP calls instead of 256 — the
2.4× throughput is measured wall clock, not a derived per-message figure.

**Batch-size scaling — single caller, 256 calls per size, b services × 1 instance:**

| Batch size | p50 per call | p50 per message | p95 | p99 |
|------------|--------------|-----------------|-----|-----|
| 1 (sequential) | 82.5 µs | 82.5 µs | 95.0 µs | 110.0 µs |
| 2 | 99.2 µs | 49.6 µs | 119.4 µs | 127.4 µs |
| 4 | 135.5 µs | 33.9 µs | 199.9 µs | 397.0 µs |
| 8 | 198.2 µs | 24.8 µs | 637.1 µs | 1.02 ms |
| 16 | 370.7 µs | 23.2 µs | 1.25 ms | 1.60 ms |

Per-call latency grows sublinearly at every size (16 serialized legs would be
16×; b16 measures 4.5× b1). The 2026-12-10 window flagged a b8 → b16 jump
(10.4× b1 at p50, regime-dependent, unexplained); it does not reproduce —
the canonical ×3 measures 1.87× for the 2× legs, and per-message latency
falls monotonically to 23.2 µs at b16.

**Production fan-out shape — 8 workers, 1,024 messages, 16 services × 64 instances (8× provisioning):**

| Arm | Throughput | p50 per call | Notes |
|-----|------------|--------------|-------|
| Individual (1 msg/call) | 35.8k msg/s | 168.5 µs | 29 ms wall |
| Batch of 16 | **119.8k msg/s (speedup 3.41×**, range 1.69–3.78) | 993 µs | 9 ms wall; 0 busy legs; 0 failed batches; 0 mismatches |

Per-call latency is 5.9× higher for the batch arm — the all-legs barrier
makes the call's latency its slowest leg, under 8-worker contention — while
wall-clock throughput is 3.41× higher (the first rep's batch arm ran cold at
1.69×; reps 2–3 measured 3.4–3.8×). The batch arm is hypersensitive to
provisioning (all-or-nothing: one busy leg fails a whole batch), hence the
8× topology.

**Amortization curve — 4 workers, 1,024 messages/arm, 1 service × 80 instances:**

| Batch size | Throughput | p50 per call | HTTP calls per arm |
|------------|------------|--------------|--------------------|
| 1 | 23.0k msg/s | 120.8 µs | 1,024 |
| 2 | 25.4k msg/s | 185.0 µs | 512 |
| 4 | 23.4k msg/s | 727.7 µs | 256 |
| 8 | 27.6k msg/s | 1.11 ms | 128 |
| 16 | 28.4k msg/s | 2.12 ms | 64 |
| 32 | 28.5k msg/s | 4.00 ms | 32 |

Dedicated quiet-window ×3 medians (2026-12-11). Batching trades per-call
latency for throughput: the barrier inflates each call's latency toward its
slowest leg, while every message costs a 32nd of the HTTP calls at b32.
Throughput rises 1.24× from b1 to b32 on one service, plateauing from b8
(the b2 → b4 dip is within the short-window noise band). The dedicated ×3
measured zero `destination_busy` in every arm; the batch-suite ×3 hit one
batch32 arm at 11.1% busy (4 of 36 batches; all-or-nothing dropped their
messages) — the 5% guard fired once in 6 runs, mailbox(1) × all-or-nothing
contention at 32 legs, disclosed.

**Variance disclosure:** the same arms inside the batch-suite ×3 run (reps
executed after minutes of heavy load) measured up to 2.1× higher (individual
27.4–29.8k, b8–b32 52.3–58.5k msg/s) — these 20–45 ms windows are sensitive
to CPU clock/warm-up state, while the ladder's 3 s windows are immune (9 reps
across 3 runs agree within ±3%). Treat amortization absolute levels as a band
(23–58k msg/s); the ladder is the stable reference.

**Capacity ladder — where the delivery path actually tops out (16 services
× 100 instances, the registry's hard per-service cap; quiet poll window;
3 s time-bounded points; W = 16..256 workers; median of 3, 3/3 PASS). Offered
load is the worker count itself, driven up until each arm's delivered rate
plateaus and mailbox(1) busy rejections take the excess (busy is data, per
the sweep's convention). *Superseded 2026-12-10*: these medians are
pre-routing-fix; the same ladder post-fix measures +24–49% per arm — see
«Routing hot-path fix and pure-cost isolation» below:**

| Workers W | Individual msg/s (p50/msg) | Batch-4 msg/s (p50/msg) | Batch-16 msg/s (p50/msg) | busy % (ind / b4 / b16) |
|-----------|----------------------------|-------------------------|--------------------------|--------------------------|
| 16 | 40.2k (244.7 µs) | 50.0k (178.9 µs) | 49.0k (197.0 µs) | 0.0 / 0.0 / 0.9 |
| 32 | **42.8k** (437.9 µs) | **48.9k** (369.9 µs) | 45.3k (450.1 µs) | 0.0 / 0.1 / 8.9 |
| 64 | 40.3k (893.7 µs) | 47.0k (705.0 µs) | 29.4k (1728.1 µs) | 0.0 / 1.0 / 48.9 |
| 128 | 39.3k (1505.9 µs) | 44.2k (1810.1 µs) | 2.45k (6155.9 µs) | 0.2 / 5.6 / 97.2 |
| 256 | 37.6k (2945.3 µs) | 37.0k (6718.4 µs) | 0.46k (9419.0 µs) | 1.1 / 22.6 / 99.6 |

What the ladder shows that a fixed worker count cannot:

- **Individual capacity ≈ 42.8k msg/s, reached at W=32** — W=16 already
  delivers 94% of it. Past the peak the per-message p50 inflates near-
  linearly with W (245 µs → 438 → 894 → 1506 → 2945) while the rate stays
  flat: extra workers only queue work (Little's-law saturation). The
  delivery path's rate — not the caller count — is the limit; a fixed-W
  number below the plateau would have measured caller generation, a fixed-W
  number above it measures nothing but latency inflation. Only the ladder
  separates the two.
- **Batch-4 capacity ≈ 50.0k msg/s (+17% over individual)**, peaking at
  W=16–32, degrading gently beyond (busy 5.6% at W=128, 22.6% at W=256).
- **Batch-16 collapses past capacity instead of degrading gently**: 49.0k
  at W=16, then busy 8.9% → 48.9% → 97.2% → 99.6% and delivered rate
  45.3k → 29.4k → 2.45k → 0.46k msg/s. All-or-nothing × mailbox(1): one
  busy leg fails a whole 16-message batch and the closed-loop worker retries
  instantly, so once offered concurrency exceeds mailbox headroom the
  rejection churn dominates. Big batches are safe only while the offered
  load fits inside capacity; past it, failure is catastrophic, not gradual.
- CPU stays ~17–20 cores in-process (hub + callers + 1,600 responders, one
  process) at every point — the plateau is not the machine's core ceiling;
  the dedicated-instance sweep (dedicated instances, 25 ms window, 5 s)
  reached 55.3k ok RPS at 25.7 cores in the 2026-12-10 window. The canonical
  ×3 inverts the comparison — the ladder's quiet-window individual arm peaks
  at 63.2k vs the sweep's 57.0k — the 25 ms idle re-poll regime vs the
  ladder's quiet window is the leading explanation (the batch section
  describes exactly this pollution); not pinned.
- Load-instability disclosure: the first iteration of both ×3 windows ran
  25–35% slow at the W=16/32 points under external contention (22–24 cores
  burned vs 17–20 clean — contention waste, not starvation); the median
  absorbed it. The busy percentages and the batch-16 collapse were identical
  in every iteration.

Both ends of the concurrency spectrum, measured (canonical quiet-window ×3,
2026-12-11):

| Regime | Individual | Batch | Win |
|--------|------------|-------|-----|
| 1 caller — latency-bound (idle hub; 4 svc × 1 inst) | 10.5k msg/s, p50 81.4 µs | 25.1k msg/s (b4, p50 144.0 µs/call) | **2.40×** |
| Capacity — ladder peak (shared 16 svc × 100 inst) | 63.2k msg/s (W=16) | 83.8k msg/s (b16, W=256; 81.7k at W=16) | **1.33×** (peak vs peak) |
| Past capacity — offered concurrency ≫ mailbox headroom | holds 58.6k at W=256 (busy 1.2%) | b4 75.1k, b16 83.8k at W=256 (busy ≤0.4%) | **batch no longer fragile — the pool paces handoffs** |

The 10.5k single-caller figure is not comparable to the ladder's absolute
levels: one in-flight call caps it at ~12.3k msg/s by definition (1/81.4 µs)
— it measures the latency-bound end, the ladder measures capacity.

### Routing hot-path fix and pure-cost isolation (2026-12-10)

**Finding.** CPU/allocation profiles of the capacity ladder
(`-cpuprofile`/`-memprofile` + `go tool pprof`) attributed **40.3% of all
allocated bytes (26.6 GB of 66.0 GB in a 51 s run) to one function**:
`registry.GetServicesByName`, called per message from
`router.routeByMethod`. It deep-copied every instance of the destination
service under an RLock (100 `ServiceInfo` structs ≈ 16 KB in the ladder
topology); the router then re-sorted the copies by InstanceID and discarded
99 of them to round-robin one. GC accounted for ~28% of CPU samples. The
per-message O(instances) copy+sort — not the machine, not the caller — was
the delivery path's dominant cost.

**Fix.** The registry now maintains a copy-on-write routing snapshot per
service (`RoutingView`: healthy instances only, sorted by InstanceID,
replaced wholesale on mutations — register/deregister/state change;
timestamp-only heartbeats never rebuild). The router reads the snapshot
under an RLock: per-message cost is one slice-header copy and one modulo —
zero copies, zero sorting. The method check became deterministic ("any
healthy instance advertises the method"; before it probed a random-order
first instance of map iteration). Full unit suite 14/14 packages green;
registry+router race green.

**Result** — post-fix single run at load comparable to the pre-fix ×3
median window; a second post-fix run under heavier load agrees within ~10%
(the canonical quiet-window ×3 re-run landed 2026-12-11 — see the
worker-pool section):

| W | individual pre → post | batch-4 pre → post | batch-16 pre → post |
|---|----------------------|--------------------|---------------------|
| 16 | 40.2k → **52.2k** (+30%) | 50.0k → **64.5k** (+29%) | 49.0k → **63.6k** (+30%) |
| 32 | 42.8k → **53.3k** (+24%) | 48.9k → **63.8k** (+31%) | 45.3k → **63.4k** (+40%) |
| 64 | 40.3k → **53.0k** (+32%) | 47.0k → **63.9k** (+36%) | 29.4k → **54.6k** (+86%) |
| 128 | 39.3k → **51.7k** (+32%) | 44.2k → **61.4k** (+39%) | 2.45k → 8.0k (busy 95.6%) |
| 256 | 37.6k → **50.7k** (+35%) | 37.0k → **55.3k** (+49%) | 0.46k → 0.78k (busy 99.7%) |

Per-arm process CPU fell from ~23.6–25.2 to ~19.2–21.1 cores while rates
rose: CPU per message ≈ −30% (W=32 individual: 552 → 396 µs·core/msg;
W=16 batch-4: 461 → 317). The batch-16 collapse point moved from W=64 to
W=128 — the all-or-nothing × mailbox(1) fragility past capacity is
structural and remains.

**Post-fix CPU attribution** (pprof, ~22 cores average over the profiled
window): GC ≈ 40–44% of samples (markroot / gcBgMarkWorker / gcAssistAlloc,
overlapping); runtime lock-free-list churn (`lfstack.pop`) 27.8% flat;
network syscalls 12.8%; `mallocgc` 19.3% cum. Application logic is now
negligible flat CPU: hub-internal 0.7%, SDK 0.1%; SilentJSON ≈ 4% CPU and
≈ 1.4% of allocated bytes. The residual is the plain-HTTP stack and the Go
runtime: net/http request/response plumbing (header maps, body ReadAll, URL
parse) ≈ 35 GB of the 87 GB total allocations, per-message NDJSON logging
record building ≈ 3.8 GB (the harness discards the output at INFO level —
record construction is still paid), SDK marshal/parse ≈ 6 GB.

**Pure-cost isolation — stub baseline.** `TestTransport_Baseline_StubNoOp`
runs the same generator, SDK client and loopback stack against a minimal
wire-compatible echo stub (parse + payload echo; no registry, routing,
mailbox, pending correlation, logging or responders). Same heavy-load
window, ~2 min apart:

| Endpoint | W=128 | W=256 |
|----------|-------|-------|
| Stub — bare HTTP echo | 120.8k msg/s @ 16.9 cores, 11.4 KB/msg, ~140 µs·core/msg | 142.7k msg/s @ 18.9 cores, 11.0 KB/msg, ~132 µs·core/msg |
| MeshHub — individual arm | 50.2k msg/s @ 20.3 cores, 36.3 KB/msg, ~405 µs·core/msg | 48.9k msg/s @ 20.2 cores, 36.3 KB/msg, ~412 µs·core/msg |
| **MeshHub + responder price** | **+24.9 KB/msg, +265 µs·core/msg (≈2.9×)** | **+25.3 KB/msg, +280 µs·core/msg (≈3.1×)** |

The stub's W16–64 points (36.7–42.0k msg/s, p50 0.36–1.4 ms) are
load-polluted — skewed latency distributions and ~900–1000 GC cycles/s
against a 6–8 MB heap — so the W128/256 points carry the price. The
generator's bare-HTTP ceiling (~120–143k msg/s) is ~2.5–3× the MeshHub
path: the residual is net/http + runtime + logging, not routing — batching
and further hub micro-optimizations cannot close that gap.

**Client-harness diet** (applied after the fix runs above; the fix numbers
are pre-diet): per-worker pre-built envelope templates and ID buffers
(MessageID digits via `strconv.AppendInt` into a reusable buffer — one small
string copy per ID instead of two `fmt.Sprintf`s per message), worker-scoped
contexts (one `WithTimeout` per worker with a run-duration + CallTimeout
grace budget instead of per call; hung calls still surface as
`client:deadline`), echo verification via `bytes.Equal` (zero []byte→string
copies per message), responder reuses one response-envelope struct across
deliveries. Latency windows and the mismatch contract are unchanged;
post-diet smoke runs are mismatch=0, and a single-caller point measured
88.2 µs/msg vs the 96.9 µs pre-diet median (under load — not canonical).

**Load-instability disclosure.** During this session the resident inference
server ramped from ~450% to ~1150% CPU (loadavg 19 → 24). A clean ×3 ladder
window at 18:11–18:16 was caught mid-ramp: medians 27.3–41.0k individual at
21–26 cores burned per arm — the contention-waste signature (more CPU, half
the rate) of earlier polluted iterations. The adjacent single runs (18:08
moderate, 18:25 heavy) agree within ~10% and are the post-fix references
above. The canonical quiet-window ×3 re-run landed 2026-12-11 (model off)
and supersedes them as the headline figures — see the worker-pool section.

### Generator rebuild and remote-hub attribution (2026-12-11)

**Harness rebuild — generation removed from the measured path.** The diet
above still generated MessageIDs inside the loop. The generators now build
every request **before any worker starts**: a per-worker pool of ready
envelopes with atomically reserved unique MessageID bases, pre-computed
destinations and one fixed timestamp each; the hot loop only picks the next
envelope and sends it — no `fmt`, no integer formatting, no per-message clock
reads beyond the run-window check. Pool cycling is safe because workers are
strictly sequential and the hub removes pending entries on completion/failure
(`PendingRegistry.Complete` deletes the entry). The responder dropped the
`MessageID + "-resp"` concatenation (the hub correlates responses by
`ParentID` alone; the SDK only requires non-empty `message_id`) and the
per-delivery `time.Now()` (response timestamps are not validated); its
per-delivery work is now five field copies. **No load scenario carries a
client deadline anymore** — calls run on plain `context.Background()`. The
only remaining deadlines are the three fault-injection triggers that measure
caller abandonment itself (mailbox-seal flood, cancellation orphans,
long-poll case A): the hub has no server-side pending reaper
(`waitForResponse` unblocks only on a response or `ctx.Done`), so without a
client deadline those scenarios would block forever. The batch loop's
per-response `ParentID` order check is gone (the SDK/hub guarantee array
order); payload echo verification stays (`bytes.Equal`, mismatch is a
reported stat). The stub echo carries no correlation fields at all.

**Remote-hub attribution** (`TestTransport_RemoteHub_CleanCPU`). The meshhub
binary runs as a separate process on loopback (4 services × 16 instances,
W=16/32 individual arms, production defaults). Per-arm CPU: hub from
`/proc/<pid>/stat` ticks, converted with an **in-arm** tick-rate calibration
against exact `getrusage` seconds — `runtime/metrics`
`/cpu/classes/*:cpu-seconds` only refreshes at GC pauses and reads zero
between them, which is why the earlier spin calibration never converged.
Single-run references under the current heavy-load window: hub 4.9–5.2 cores
vs test process (callers + responders + generator) 9.3–10.8 cores → **the
hub is ≈⅓ of total CPU**; hub share ≈ 203–205 µs·core/msg at both W points.
Busy rejections (65 at W16, 2851 at W32) are mailbox(1) contention data under
the load ramp, not failures. Canonical numbers require the quiet-window ×3
re-run.

### Batch fan-out through a fixed worker pool (2026-12-11)

**Change.** All three goroutine-spawn sites of the batch path now submit
jobs to a fixed worker pool (`internal/pool`): the per-leg fan-out
(`messaging.SendRequestBatch`), the routing pre-check (`core.resolveRoutes`,
≥256 envelopes) and the parallel envelope parse (`messaging.ParseEnvelopeArray`,
≥256 elements). Workers are spawned once at process start (GOMAXPROCS;
`MESHUB_BATCH_POOL_WORKERS` overrides for experiments) and wait on a shared
job channel; `Submit` blocks when every worker is busy — the same
backpressure the handler already applied while waiting for all legs. No
goroutine is spawned per batch (goroutine count flat at 531 across batch
sizes 2–32 in the amortization arms). The single-request path is untouched
(goroutine-per-connection, no pool).

**Effect — the batch-16 past-capacity collapse is gone.** The pool bounds
concurrent in-flight legs to the pool size, pacing mailbox handoffs: ≤32
simultaneous handoffs against 1600 mailboxes instead of 4096 (W256×b16), so
all-or-nothing batches stop dying on one busy mailbox. `destination_busy`
rejections in that arm fell from 99.7% to ~0.02% (49 of ~245k attempts).
Ladder, single runs, individual arm as the unchanged control (±3% of the
morning window):

| W | individual | batch4 (goroutines) | batch4 (pool) | batch16 (goroutines) | batch16 (pool) |
|---|-----------|---------------------|---------------|----------------------|----------------|
| 16 | 60.7–60.9k | 73.0–73.8k | 73.9k | 72.8–73.0k | 79.9k |
| 32 | 61.4–61.6k | 71.2–72.0k | 73.7k | 69.4–69.7k | 80.0k |
| 64 | 59.6–59.8k | 70.3k | 74.7k | 60.6–60.9k | 79.3k |
| 128 | 57.9–58.4k | 67.7–68.4k | 73.8k | **9.2–10.2k** | 81.1k |
| 256 | 56.6–58.1k | 61.6–62.6k | 73.5k | **0.7–0.8k** | 81.5k |

batch-16 is now the best arm at every W (+34–40% over individual): the
morning's "saturates at 4" reading was mostly the all-or-nothing busy tax
on B=16, not amortization saturation. Batch p50 at W256: b4 9.4 ms, b16
46 ms — with 256 concurrent closed-loop batches the pacing surfaces as
queueing latency, not throughput loss.

**Canonical quiet-window ×3 (2026-12-11, model off).** The pending re-run
landed: the dedicated ladder ×3 plus two suite ×3 runs — 9 reps total agree
within ±3%. Medians (p50 per message):

| W | individual msg/s (p50/msg) | batch4 msg/s (p50/msg) | batch16 msg/s (p50/msg) | busy % (ind / b4 / b16) |
|---|----------------------------|-------------------------|--------------------------|--------------------------|
| 16 | 63.2k (162 µs) | 75.9k (128 µs) | 81.7k (119 µs) | 0.0 / 0.0 / 0.2 |
| 32 | 63.0k (321 µs) | 76.1k (258 µs) | 81.7k (242 µs) | 0.0 / 0.0 / 0.2 |
| 64 | 60.8k (669 µs) | 75.9k (512 µs) | 81.6k (519 µs) | 0.0 / 0.0 / 0.3 |
| 128 | 59.1k (1219 µs) | 75.4k (1048 µs) | 82.4k (1706 µs) | 0.2 / 0.0 / 0.3 |
| 256 | 58.6k (2254 µs) | 75.1k (2240 µs) | 83.8k (2788 µs) | 1.2 / 0.0 / 0.3 |

batch-16 is the best arm at every W (+29–43% over individual at the same W;
+20–28% for batch-4): individual peaks at W=16–32 and eases to ~59k at
W=256 (busy 1.2%), batch-4 is flat at ~75–76k, batch-16 climbs to 83.8k at
W=256. No arm collapses anywhere — the pool's pacing removed the
past-capacity failure mode entirely (the 96–99% busy churn is gone; batch
arms stay ≤0.4%). Per-arm process CPU ~19.5–20.7 cores at every point.

**Pool-size sensitivity** (single runs, same window): 16 workers ≈ 32
workers (b4 74.4–75.7k, b16 79.9–82.1k — leg RTT ≈0.2 ms means ~16 workers
already cover the ~80k legs/s), 64 workers ≈7% worse (b4 70.8–72.2k, b16
73.3–78.1k) — beyond ~32 the extra concurrency only adds contention on the
hub-internal locks. Default stays GOMAXPROCS.

**Trade-off to know.** A leg occupies its worker for the whole response
RTT, and workers are only released by a response, a cancel or shutdown. The
goroutine model leaked goroutines instead: unbounded, but never stalled. The
pool trades unbounded leak for bounded concurrency. The stall scenario that
mattered — responders dying mid-request — is now bounded by the registry
health checker (2026-12-11): a silently-dead responder (stopped heartbeating,
never deregistered) is marked unhealthy after the heartbeat timeout (~30 s),
and the registry's unhealthy hook cancels the in-flight legs pinned to it
(`HandleInstanceUnhealthy` → `CancelByInstance`), freeing those workers. So a
silent death can no longer stall the pool forever — the stall window is the
heartbeat timeout. What the hub cannot distinguish is a responder that stays
alive (keeps heartbeating) but never answers a particular request: those legs
wait on the caller's context, so callers should keep realistic client
deadlines.

### Long-poll and burst latency

Quiet-window ×3 medians (2026-12-11):

| Case | mailbox(1) median | queue-era | delta |
|------|-------------------|-----------|-------|
| Pre-queued request, first-poll duration | 269.3 µs | 143 µs | **+88% (regression)** |
| Blocked poll, receipt lag p50 | 287.2 µs | 123.7 µs | **+132% (regression)** |
| Blocked poll, caller latency p50 | 353.6 µs | — | — |
| Burst: 96 simultaneous requests, 96 instances | 96/96 ok, p50 3.11 ms, p99 3.79 ms, 0 errors | — | — |

The receipt-lag regression reproduces in an independent cold re-run
(iterations 2–3: 292 µs) and in the canonical ×3 (287 µs median) — it is
stable across machine states, not suite context. The wake mechanism changed
(the park select now multiplexes mailbox, event queue, window timer, and done
in one select instead of the queue's wake channel); the delta is measured and
unexplained — flagged for investigation. It is still ~5,900× better than the
pre-T-1 window floor (1.7 s). The burst p50 moved from 1.15 ms (2026-12-10
window) to a consistent 2.82–3.14 ms across the canonical ×3 at the same p99
(3.79 vs 3.80 ms) — the 5 ms measurement window is the most
machine-state-sensitive scenario in the suite; flagged, cause not pinned.

### Backpressure flood (1,200 callers, 1 unpolled instance)

1,199 callers rejected `destination_busy`; the single mailbox winner held its
request for the full 500 ms deadline (the scenario's design). Rejection
latency under the simultaneous storm: p50 18.7 ms, p95 22.0 ms — connection-
level contention at 1,200-way simultaneity, not per-request queuing.
`queue_full` = 0 and `meshhub_queue_depth` stayed 0 throughout: requests
never queue.

### Publish fan-out (100 events, real delivery verified)

Suite medians (3 repetitions):

| Subscribers | Publish RPS (queue-era) | Avg publish latency (queue-era) | Drain time (queue-era) |
|-------------|--------------------------|----------------------------------|------------------------|
| 1 | 18,731 (16,786) | 53.4 µs (59.6 µs) | 21 ms (41 ms) |
| 10 | 7,633 (13,134) | 131 µs (76.1 µs) | 20 ms (41 ms) |
| 50 | 2,385 (8,926) | 419 µs (112 µs) | 21 ms (100 ms) |

0 failed publishes at every level; drain time improved ~2× at S10/S50.
**However, these numbers are load-unstable and the S10/S50 delta against the
queue-era baseline is NOT confirmed as a regression**: the same code measured
S10 at 7.6k / 0.97k / 2.8k and S50 at 2.4k / 0.41k / 0.92k pub_rps across
three verification sessions within ~45 minutes (a 6–7× spread), while S1 held
12.5k–20.7k in two of the three sessions (4.7k in the coldest). The machine
hosts a resident LLM inference server (~4 cores sustained plus bursts) and
desktop workloads; publish fan-out with many parked pollers is the most
load-sensitive scenario in the suite. The queue-era 13.1k/8.9k figures were
themselves single runs. Verdict: unresolved — needs controlled re-measurement
before any regression claim; the publish and event-queue code is unchanged by
the queue removal.

### Observability cost A/B (5 s, 8 callers → 32 instances, GC-regime floor)

| Config | ok RPS | Δ vs previous |
|--------|--------|---------------|
| cfg1 — logger → io.Discard, no processor | 29,588 | — |
| cfg2 — logger → /dev/null, no processor | 28,776 | −2.7% (logging price) |
| cfg3 — /dev/null + processor sink (production wiring) | 29,640 | +3.0% (within noise) |

The three configs initially measured up to 2× apart on identical hot-path
work — a GC heap-phase artifact (cfg1's ~0.7 MB live heap thrashes the
collector at GOGC=100: 712 cycles per 5 s vs cfg3's 1,427, because cfg3's
processor ring buffers raise the live-heap floor). Fixed with a shared 16 MB
retained floor plus 2 s warmup; a converged standalone run reads
35.6k / 35.8k / 33.9k (observability price −5.3%). Honest bound: logging to a
real sink costs ~3%, the processor sink is within the ±5% noise band. Under
saturation the processor drops records (606k dropped per 5 s window at 30k
RPS, capacity 4,096 — finding O-1); the hot path never blocks on it.

### Regression and disclosure ledger

Measured regressions (queue era → mailbox(1)):

1. **Long-poll delivery latency** — blocked-poll receipt lag 123.7 → 287 µs
   (+132%, canonical ×3 2026-12-11; reproduces cold), pre-queued first poll
   143 → 269 µs (+88%). Cause unexplained; flagged for investigation.
2. **CPU per ok request at saturation** — +8% in the canonical ×3 (18.7 →
   22.8 cores at 54.1k ok RPS); the 2026-12-10 window measured +43% (26.7
   cores at 48.1k) — the routing fix and batch pool closed most of the gap.
   43% busy-rejection churn remains; topologies differ (M=2 vs M=8), so not
   strictly apples-to-apples.
3. **Publish fan-out S10/S50** — unconfirmed: measurements are load-unstable
   (6–7× spread across sessions, see above); no regression claim is made
   either way.

Assertion relaxations made during this work (disclosed):

- Sustained 15 s / 30 s stability and the logging A/B tolerate
  `destination_busy` up to 0.1% of completed requests (measured drift at 4×
  provisioning: 0.0001–0.023%; a 1× provisioning regression measures 0.2–9%,
  so the guard still catches real faults). Exact busy rates are logged every
  run.
- The sweep treats the busy share as data at 1× provisioning (only non-busy
  errors fail); multi-instance guards at 2%; batch fan-out at 3% of legs
  (all-or-nothing semantics) — the same guard covers the core-count test's
  batch arms, where batch16 measures 0.3–0.7% of messages lost to busy
  rejections and batch4 ≤0.012%.
- Amortization tolerates `destination_busy` up to 1% of individual calls and
  5% of batch calls (all-or-nothing: one busy leg fails a whole batch; exact
  rates logged). Measured under the quiet window: the dedicated ×3 had zero
  busy in every arm; the batch-suite ×3 hit one batch32 arm at 11.1% busy
  (4 of 36 batches) — the guard fired once in 6 runs and failed that rep,
  mailbox(1) × all-or-nothing contention at 32 legs. The guards are a safety
  net, not a crutch.
- Removed: `CoreSaturation_Batch` (infeasible under the 100-instances/service
  registry cap), `internal/core/batch_bench_test.go` (internal synthetic —
  not accepted as proof per the full-wire methodology), and
  `TestTransport_Batch_CoreCountWorkers` (fixed-W comparison — a fixed worker
  count cannot separate caller generation rate from hub capacity; superseded
  by `TestTransport_Batch_CapacityLadder`, which drives W=16..256 to
  saturation).
- Repurposed: `QueueFull` → `DestinationBusy_Backpressure`, `MessageLoss` →
  `MailboxSeal`; cancellation orphan assertion 20 → 1 (mailbox(1) bounds
  orphans to ≤1 per destination); burst 256 → 96 callers (registry cap).
- Sustained/stability/logging topologies moved 8 → 32 instances (4×
  provisioning) to keep measured runs strictly interpretable.

Regime notes (impressions corrected by medians; poll-window regime matters):

- Single-caller round-trip: sequential p50 81.4 µs (canonical quiet-window
  ×3, 2026-12-11; 96.9 µs in the 2026-12-10 window) vs queue-era 125.2 µs —
  an improvement. Batch-of-4 speedup measures 2.40× (2.26–2.57) under the
  canonical quiet window vs 1.98× in the 2026-12-10 window, 2.55× under the
  earlier 10 ms window and the queue-era 2.51×; the speedup is
  regime-dependent, all regimes are logged.
- b16 single-worker fan-out latency: 370.7 µs under the canonical quiet
  window (1.07 ms in the 2026-12-10 window, 492 µs under the earlier 10 ms
  window, queue-era ~637 µs). The 2026-12-10 window's flagged b8 → b16 jump
  (10.4× b1) does not reproduce — the canonical ×3 measures 4.5× b1,
  sublinear throughout.

Routing-fix session (2026-12-10, disclosed):

- The capacity-ladder ×3 medians above are **pre-routing-fix**. The fix
  (COW `RoutingView` snapshot; per-message instance copy+sort eliminated)
  lifts every arm +24–49% — post-fix references were single runs that agreed
  within ~10%; the canonical quiet-window ×3 re-run landed 2026-12-11 and
  carries the headline ladder medians (worker-pool section).
- The client harness was dieted in the same session (pre-built envelope
  templates, `strconv.AppendInt` IDs, worker-scoped contexts, `bytes.Equal`
  echo verification, responder envelope reuse). The mismatch contract and
  latency windows are unchanged; all post-diet runs are mismatch=0.
  Medians published before this session are pre-diet.
- A clean ×3 ladder window (18:11–18:16) was caught while the resident
  inference server ramped ~450%→~1150% CPU: medians 27–41k at 21–26 cores
  burned per arm (contention-waste signature). Those medians are discarded,
  not adopted; the disclosure lives in the routing-fix section.

---

## Request/response throughput (queue era — historical)

> All numbers in this section were measured under the pre-mailbox(1) request
> path (bounded per-instance queue, capacity 1000). Retained for methodology
> continuity and the T-1/T-2/M-1 optimization record; the current
> architecture's numbers are in the section above.

### Single caller/responder pair

One full cycle (request POST → route → long-poll delivery → response POST →
pending match) at a 10 ms poll window: **101 round-trips/s**, p50 10.65 ms —
latency pinned at the poll-window floor (pre-T-1 behavior: a blocked poll did
not wake on enqueue; see [Optimizations](#optimizations-applied-during-the-audit)).

### Concurrency sweep, single service (audit record, 25 ms window)

| Callers | RPS | p50 | p95 | p99 | CPU cores | alloc/s |
|---------|-----|-----|-----|-----|-----------|---------|
| 1 | 42.9 | 25.64 ms | 25.92 ms | 25.99 ms | 0.05 | 2.9 MB |
| 2 | 6,154 | 260 µs | 380 µs | 1.16 ms | 1.79 | 331 MB |
| 4 | 7,197 | 517 µs | 817 µs | 1.65 ms | 2.05 | 387 MB |
| 8 | **8,048** | 918 µs | 1.67 ms | 2.38 ms | 2.09 | 435 MB |
| 16 | 6,784 | 2.22 ms | 3.66 ms | 4.42 ms | 2.08 | 365 MB |
| 32 | 7,700 | 4.06 ms | 5.84 ms | 6.68 ms | 2.08 | 414 MB |
| 64 | 7,663 | 8.27 ms | 10.95 ms | 12.34 ms | 2.12 | 411 MB |

Totals: 218 061 delivered, 0 errors, 0 payload mismatches, 0 orphans.
Throughput plateaus at ~7–8k RPS from 4 callers; CPU stays flat at ~2.1 cores
at every level — the plateau is **not** CPU saturation but the single
responder's serial poll→respond loop (finding S-3; instance multiplication is
the operational remedy and is safe post-T-1). C1's 25.6 ms is the pre-fix
window-floor artifact; from C2 the p50 collapses to 260 µs.

Post-fix sustained single-instance measurement (C8, 15 s, after M-1):
**10,670 RPS** at 2.15 cores, p50 ~1.0 ms, 456 MB/s allocations, ~201 µs
CPU per request/response cycle (~54 KB allocated per cycle).

### Multi-instance routing (one service, N instances, 16 callers)

![MeshHub scaling](images/meshhub-scaling.png)

| Instances | RPS before T-1 | RPS after T-1 | p50 (after) | p99 (after) | CPU cores (after) |
|-----------|----------------|---------------|-------------|-------------|-------------------|
| 1 | 6,935 | **9,782** | 1.64 ms | 2.25 ms | 2.24 |
| 4 | 3,098 | **15,112** | 0.95 ms | 2.93 ms | 7.69 |
| 16 | 1,097 | **13,983** | 1.03 ms | 3.20 ms | 9.83 |

Before the T-1 fix, adding responder instances *collapsed* throughput
(6,935 → 1,097) because blocked polls missed enqueued messages until the
window lapsed. After the fix the collapse inverts into scaling: 16 instances
are **12.7× faster** than before, round-robin distribution stays perfectly
even (max/min ratio 1.00), and window-pinned p95/p99 are gone.

### Core saturation (N independent services × 8 closed-loop callers)

| Services | Total callers | Aggregate RPS | CPU cores | Per-service RPS | p50 | Errors | Fairness |
|----------|---------------|---------------|-----------|-----------------|-----|--------|----------|
| 1 | 8 | 9,023 | 2.26 | 9,023 | 0.80 ms | 0.000 | 1.00 |
| 2 | 16 | 15,668 | 4.52 | 7,834 | 1.03 ms | 0.000 | 1.00 |
| 4 | 32 | 17,828 | 8.10 | 4,457 | 1.75 ms | 0.000 | 1.01 |
| 8 | 64 | 18,541 | 11.47 | 2,318 | 3.37 ms | 0.000 | 1.01 |
| 16 | 128 | 38,912 | 17.24 | 2,432 | 3.03 ms | 0.000 | 1.01 |
| 32 | 256 | **47,539** | 18.66 | 1,486 | 5.09 ms | 0.000 | 1.03 |

Post-fix re-runs landed in the same shape at **48.7k–59.7k aggregate RPS**
(19–21 of 32 cores; per-service p50 ~5.0 ms; error rate 0.000 at every
level). Aggregate throughput rises 5.3× from 1 to 32 services while CPU scales
to ~58–65% of the machine — the plateau is set by allocation/GC and network
syscalls, not by locking (shared mutexes < 4% of samples):

- **Allocation + GC ≈ ⅓ of CPU** at saturation (1.6 GB/s allocation rate;
  ~30% of allocations were envelope serialization before M-1).
- **Network syscalls ~17%** (~2 round-trips per message).
- Profiles: `benchmarks/profiles/sweep-*.prof`, `saturation-*.prof`.

### Publish fan-out (100 events, real delivery verified)

| Subscribers | Publish RPS | Avg publish latency | Drain time |
|-------------|-------------|---------------------|------------|
| 1 | 16,786 | 59.6 µs | 41 ms |
| 10 | 13,134 | 76.1 µs | 41 ms |
| 50 | 8,926 | 112.0 µs | 100 ms |

All 100 events published, 0 failed, fully drained at every level.

### Long-poll delivery latency

| Case | Before T-1 | After T-1 |
|------|-----------|-----------|
| Message pre-queued before poll starts | 262 µs | 143 µs |
| Poll already blocked when message arrives (p50 receipt lag) | **1.700 s** (≈ remaining window) | **123.7 µs** |

The T-1 enqueue-wakeup fix improved blocked-poll delivery latency ~13,700×.

### Sensitivity studies

**GOMAXPROCS** (sustained C8, server + client in one process): throughput is
insensitive to core count — 1 P ≈ 32 P (10,524 vs 9,806 RPS, spread < 1%).
CPU per message: ~226 µs at 32 P vs ~87 µs at 1 P (2.6× more CPU for the same
work — parallelism overhead, not a scaling win, at this workload size).

**GOGC** (saturation N32, 2 runs per setting):

| GOGC | Aggregate RPS | CPU cores | GC cycles / 6 s | GC pause / 6 s | Heap |
|------|---------------|-----------|-----------------|----------------|------|
| 100 (default) | 27.5k / 33.4k | 21.0–22.0 | 606–780 | 561–856 ms | 20–25 MB |
| 200 | 43.9k / 38.1k | ~25.0 | 338–422 | 387–517 ms | 27–47 MB |
| 400 | 44.6k / 50.3k | ~27.1–27.5 | 180–211 | 279–280 ms | 31–82 MB |

Raising GOGC trades heap (still far below the 512 MB budget) for throughput:
**+40% at GOGC=200, +55% at GOGC=400**, with GC pauses cut ~3×. Error rate
0.000 everywhere; fairness ≤ 1.08.

---

## Optimizations applied during the audit

Five measured fixes are part of the current code base:

| Fix | What it does | Measured effect |
|-----|--------------|-----------------|
| **T-1 — enqueue wakeup** (2026-12-05) | `InstanceQueue` wakes blocked pollers on every successful enqueue (close-and-replace wakeup channel under the queue mutex). Request-path mechanism since superseded by the mailbox(1) handoff wake; the event-queue wakeup remains for pub/sub | Blocked-poll receipt lag 1.70 s → 123.7 µs; multi-instance I16 1,097 → 13,983 RPS (12.7×); saturation unchanged (polls rarely idle-block there) |
| **T-2 — poll window clamp** (2026-12-06) | Effective poll window clamped to `WriteTimeout − WriteTimeout/6` (25 s at defaults), including the no-parameter default | Clean `408 timeout` at 25 s instead of a client deadline at 60 s; server-side timeout counter delta 2 → 1 (net/http idempotent-retry amplification eliminated) |
| **M-1 — pooled serialization buffers** (2026-12-06) | Server `MarshalEnvelope` and SDK `marshalJSON` draw scratch buffers from a `sync.Pool` and copy results out | Allocations 2.60 → 2.10 GB/s (−20%); saturation RPS +6% (N1) / +10% (N16) / **+12% (N32: 49.5k → 55.8k)**; GC cycles −9%; error rate and fairness unchanged. Guarded by alias-guard and 32×500 concurrent `-race` tests in both packages |
| **R-1 — routing snapshot** (2026-12-10) | Registry keeps a copy-on-write per-service routing view (healthy, sorted by InstanceID) rebuilt only on mutations; the router stopped deep-copying and re-sorting every instance of the destination per message (`GetServicesByName` + `sort.Slice` were 40% of all allocated bytes, pprof-attributed) | Capacity ladder +24–49% per arm (individual 42.8k → 53.3k peak; batch-4 48.9k → 63.8k); CPU per message ≈ −30%; per-arm process CPU ~24 → ~20 cores at higher rates; unit suite 14/14 + race green |
| **P-1 — batch worker pool** (2026-12-11) | All three batch-path goroutine spawns (per-leg fan-out, routing pre-check, parallel envelope parse) submit to a fixed `internal/pool` — workers spawned once at startup, `Submit` blocks when busy; no goroutine per batch | batch-16 past-capacity collapse gone (W256: 0.8k → 83.8k msg/s; busy 99.7% → 0.3%, canonical ×3); batch-16 now best arm at every W (+29–43% over individual, canonical ×3); batch-4 flat ~75–76k at all W; individual control unchanged (peaks 63.2k at W=16); unit + race green |

A `GOGC` increase (200–400) is an available operational knob worth a further
+40–55% at saturation; it was measured but not adopted as a code default.

---

## Conclusions

1. **One round-trip is two message operations plus one poll.** The caller's
   blocking `POST /v1/messages/request` (response returns in the same POST
   body) and the responder's `GET /v1/messages/poll` +
   `POST /v1/messages/response`. At saturation that is ~150k–180k HTTP
   requests/s handled by the single MeshHub process — while also performing
   registry routing, queue management, correlation validation, and metrics on
   every message.
2. **More transparent communication.** MeshHub natively covers all layers —
   registry, routing, delivery, correlation, observability — in one plain-HTTP
   component, instead of stitching together registry + broker + glue code.
3. **HTTP security is currently preferred over speed.** HTTP integrates with
   existing security infrastructure (TLS termination, proxies, network policy)
   and its security model is well understood.
4. **A native protocol is a possible future step** for closed contours where
   connection security is organized at another level (network isolation). It
   would increase interaction speed by orders of magnitude but moves security
   responsibilities to the network layer.

---

## Caveats

- Loopback TCP only, no TLS: MeshHub numbers are an upper bound for
  real-network deployments.
- MeshHub saturation (256 callers) plateaus — the machine's 32 cores and GC
  were the limit there.
- Machine-state variance between sessions is real (±10–15% on absolute RPS);
  within-session A/B comparisons (pre/post fix, GOGC levels) are the reliable
  signal. Publish fan-out with many parked pollers is the exception and the
  worst case: the same code measured a 6–7× spread across sessions under a
  resident background inference server (see the mailbox(1) section) — those
  numbers carry no regression claim until re-measured under controlled load.
  Short-window scenarios (≤45 ms arms: amortization, fan-out, single-caller,
  burst) additionally vary up to ~2× between cold and warm process states —
  the 3 s ladder windows are immune (9 reps across 3 runs agree within ±3%);
  see the amortization variance disclosure.