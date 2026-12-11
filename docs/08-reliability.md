# Reliability

This document describes what MeshHub guarantees, how it behaves under
stress and failure, and — just as important — what it deliberately does
*not* guarantee. All behaviors below are checked by the benchmark suite
(`MESHBENCH=1 go test ./benchmarks`; every scenario checks payload echo
byte-for-byte and cross-checks client-side completions against server-side
counters).

---

## Delivery semantics: at-most-once

MeshHub delivers messages **at most once**. This is a final design decision,
not an oversight:

- **No persistence.** All state (registry, poll slots, event queues, pending
  requests, subscriptions) lives in memory. If MeshHub crashes, everything in
  flight is lost.
- **No retries or redelivery.** A message that cannot be delivered is not
  re-queued or re-sent. There are no ACKs and no dead-letter queue.
- **No offset tracking.** There is no replay, no journaling, no consumer
  positions.
- **Late or duplicate responses are silently dropped.** Correlation that no
  longer matches a pending request is discarded without error.
- **Receiving a message does not mean durable processing.** If a service
  crashes after polling a message but before processing it, the message is
  lost. Services that need durability must implement their own persistence
  and acknowledgment logic on top.

If your workload requires at-least-once or exactly-once semantics, durability,
or replay, MeshHub is not the right tool — use a persistent broker.

---

## Backpressure: rejection, not buffering

The request path has **no queue**. Every instance's poll slot is a mailbox
holding exactly **one outstanding request** (buffered(1), keyed by
service+instance+generation). A second concurrent request to the same
instance is **rejected immediately** with `HTTP 503 destination_busy` —
backpressure by rejection, never by buffering; nothing waits in a hidden
buffer, so no caller ever pays queueing latency it did not ask for. Pub/sub
events keep the per-instance bounded FIFO queue (default capacity 1000);
event enqueue is non-blocking and fails when full (reported as per-subscriber
failures in a publish `206`).

Verified behavior (flood test: 1,200 simultaneous callers against one
instance that no responder polls):

| Phase | Result |
|-------|--------|
| Handoff | Exactly one caller wins the mailbox(1) and blocks on its own deadline; every other caller is rejected at once |
| Rejection shape | `HTTP 503 destination_busy` with `{"error":"destination_busy"}` — a typed, retryable backpressure signal |
| Buffering | `meshhub_queue_depth` stays 0 throughout the flood — requests never enter a queue |

**Operational implication:** one instance sustains ~one outstanding request
at a time (one in the mailbox plus one in the responder's processing).
Throughput beyond that comes from running **more instances of the same
service** — round-robin spreads handoffs across their mailboxes (see
[Performance](07-performance.md)).

---

## Failure behavior

### Instance disconnect and recovery

- When an instance deregisters (or is marked unhealthy by heartbeat timeout),
  traffic routed to it **fast-fails**: new requests are rejected at routing
  (no healthy instance), not left to hit deadlines.
- The deregistration **seals the instance's poll slot**: the mailbox is
  drained (the budget reference of a handed-off request is released), parked
  pollers are woken, and senders blocked on that instance are released with
  an explicit `404 not_found` — not silently dropped.
- Re-registering the instance restores service immediately: first request
  after re-registration succeeds (recovery time ≈ 0 s).

### Caller cancellation → orphan responses

If a caller abandons a request (client deadline, cancellation) while the
responder is still working:

- The pending-correlation entry is cancelled — **no leak** in the pending
  registry.
- If the request was already handed off, it stays in the destination mailbox
  as a **bounded orphan (at most one per destination)**; the responder may
  still do the work, and its late response arrives at a cancelled pending
  entry and is dropped as an orphan (`404 unknown_pending`). This burns
  responder capacity for abandoned work (open finding T-3, P3) — bounded,
  unlike the old per-instance queue where every queued message could be
  abandoned. Callers that arrive while the mailbox is occupied are rejected
  `destination_busy` at once and never hold server state.

### Subscriber churn

With a churning subscriber (register → subscribe → poll → unsubscribe →
deregister, repeatedly) alongside stable ones over 30 publish rounds:
**zero inconsistent rounds**, stable-subscriber delivery exactly as expected,
fan-out accounting consistent every round. Churn does not corrupt delivery.

### Burst handling

A simultaneous one-shot burst needs **one destination instance per concurrent
caller** (mailbox(1)): the benchmark fires 96 simultaneous requests against
an idle hub with 96 registered instances and asserts **zero errors, zero
mismatches** — round-robin gives every worker a distinct mailbox. There is no
queue to "absorb" a burst anymore: concurrency beyond the instance count is
rejected `destination_busy` at once, which is the honest overload signal.

### Sustained stability

30 s sustained load (C8 across 32 destination instances — 4× over-provisioning;
5 × 6 s buckets):
the benchmark asserts **0 payload mismatches and 0 non-backpressure errors**,
tolerating the measured `destination_busy` drift share (0.0001–0.023% at 4×;
guard: 0.1% per run), and measures heap drift, GC cycles, and goroutine delta
across the run. No leak, no drift, no degradation between first and last
bucket is the pass criterion.

---

## Long-poll semantics

- `Poll` is a **long-poll**: the receiver blocks server-side until a message
  arrives or the window expires.
- **A 408 `timeout` is a normal idle-window outcome, not an error.** Clients
  must re-poll after a timeout.
- The effective poll window is **clamped to `WriteTimeout − WriteTimeout/6`**
  (25 s at the default 30 s WriteTimeout), including when no window parameter
  is passed. This guarantees the 408 can actually be written to the client
  before the server's write deadline, and eliminates the net/http idempotent-
  retry amplification that previously doubled server-side long-poll
  invocations (fix T-2, 2026-12-06; verified: timeout counter delta exactly 1,
  client receives a clean 408).
- A blocked poll is woken **immediately** — on event enqueue (T-1 wakeup fix,
  2026-12-05) or on request mailbox handoff; the park multiplexes both wake
  sources in one select.

---

## Health detection

Service instance lifecycle: `registered → healthy → unhealthy → (deregistered)`.

- Registration alone does **not** make an instance routable — only a
  heartbeat flips it to `healthy`.
- Heartbeat timeout: 30 s (configurable); the background checker runs every
  1/4 of the timeout interval.
- Unhealthy instances are **excluded from routing and polling** but are not
  automatically deregistered — they can recover by heartbeating again.
- When the checker marks an instance unhealthy — a **silent death**, it stopped
  heartbeating without deregistering — the **in-flight request legs pinned to
  it are released**: the registry's unhealthy hook calls
  `messaging.HandleInstanceUnhealthy`, which cancels those pending requests, so
  each caller's `waitForResponse` unblocks with `instance_deregistered` and the
  pool worker (or handler goroutine) is freed instead of waiting on a responder
  that may never answer. Without this, a silently-dead responder would pin a
  worker per waiting leg until the caller itself gave up — and a caller with no
  client timeout would pin it forever. The mailbox slot and event queue are
  deliberately **kept** (unlike deregistration, which seals and drains them) so
  recovery by heartbeating still works.
- Deregistration triggers cleanup: poll-slot seal (mailbox drained, parked
  pollers woken, blocked senders released), pending-request cancellation,
  event-queue removal, subscription removal.

---

## Graceful shutdown

- SIGINT and SIGTERM trigger graceful shutdown with a bounded timeout
  (default 15 s).
- Components are cleaned up in order; in-flight long-polls are released.
- SDK clients in the example applications follow the same discipline:
  stop heartbeats → wait for goroutines → unsubscribe/deregister using a
  fresh bounded context that the shutdown signal cannot cancel.

---

## Known limitations (open findings)

These are documented, measured, and deliberately **not fixed** pending
separate approval. Operators should design around them:

| ID | Limitation | Operational guidance |
|----|-----------|----------------------|
| E-4 | The server trusts callers to emit globally unique MessageIDs; duplicate IDs silently overwrite pending-correlation entries | Generate unique IDs per message (e.g., atomic sequence + service prefix), never reuse an ID space across processes |
| T-3 | Work for an abandoned/cancelled request that was already handed off is still performed by the responder (one bounded orphan per destination mailbox) | Keep client deadlines realistic; orphaned work consumes responder capacity, bounded to ≤1 per destination |
| O-1 | The observability processor drops log records under load (drop-oldest, capacity 4,096; measured 133,750 dropped in 5 s at peak) | Do not rely on logs for complete audit trails under saturation; metrics counters remain exact |
| S-3 | A single instance sustains ~one outstanding request at a time (mailbox(1) + serial poll→respond loop) | Scale horizontally: more instances of the same service; round-robin spreads handoffs across their mailboxes |
| — | The whole synchronous request/response exchange fits in one POST, so it is bounded by the server's `write_timeout` (default 30 s); no native async result pattern (202 + polling) exists | Keep synchronous RPCs short; use publish + long-poll for long-running work; raise `write_timeout` for legitimately long calls (no per-route override) |

---

## Verification

- **Benchmark suite** (`MESHBENCH=1 go test ./benchmarks -timeout 60m`):
  sustained stability, bursts, uneven load, disconnect/recovery, mailbox-seal
  probe, cancellation/orphans, subscriber churn, `destination_busy`
  backpressure flood, batch amortization/fan-out, and the poll-window
  boundary.
- **Correctness checks in every scenario**: payload echo verified
  byte-for-byte (mismatch counter must be 0); client completions
  cross-checked against server-side delivered counters; queue depth read
  independently from `/metrics` (stays 0 for request-path floods — requests
  never queue).
- **Resolved finding**: E-3 (messages queued for a deregistered instance were
  dropped with the queue) is resolved by the removal of the request queue —
  requests are handed off directly into the mailbox(1), and the deregistration
  seal releases them with an explicit error instead of dropping them silently.
- **Concurrency safety**: all packages pass under `-race`, including the
  serialization pool-safety tests (alias guards with distinct payloads and
  32×500 concurrent marshals) added with fix M-1.