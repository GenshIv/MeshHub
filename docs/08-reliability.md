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

- **No persistence.** All state (registry, event queues, subscriptions) lives
  in memory. If MeshHub crashes, everything in flight is lost. The request
  path keeps **no state at all**: a request exists only inside the two
  in-flight HTTP calls that carry it (sender→hub, hub→destination).
- **No retries or redelivery.** A message that cannot be delivered is not
  re-queued or re-sent. There are no ACKs and no dead-letter queue.
- **No offset tracking.** There is no replay, no journaling, no consumer
  positions.
- **Late answers from abandoned exchanges go nowhere.** When a sender gives
  up, its push call is cancelled; there is no pending entry to match a late
  response against, and none is kept. Duplicate `message_id` values are
  harmless — IDs are informational, correlation happens through the call.
- **Processing is not durable.** If a destination crashes while handling a
  pushed request, the exchange fails (the sender gets `502 delivery_failed`
  or `504 delivery_timeout`). Services that need durability must implement
  their own persistence and acknowledgment logic on top.

If your workload requires at-least-once or exactly-once semantics, durability,
or replay, MeshHub is not the right tool — use a persistent broker.

---

## Backpressure: a fixed capacity array, rejection not buffering

The request path has **no queue, no mailbox, and no per-instance
arbitration**. Its only structural bound is a **fixed pre-allocated
in-flight capacity array** (default 65,536 CAS slots; `max_inflight_requests`):
every in-flight push holds one slot. A request arriving when the array is
full is **rejected immediately** with `HTTP 503 capacity_exhausted` —
backpressure by rejection, never by buffering; nothing waits in a hidden
buffer, so no caller ever pays queueing latency it did not ask for. The hub
does not regulate how many concurrent requests destinations may handle —
that is the destinations' business; the array only bounds the hub's own
in-flight memory. Pub/sub events keep the per-instance bounded FIFO queue
(default capacity 1000); event enqueue is non-blocking and fails when full
(reported as per-subscriber failures in a publish `206`).

Capacity shedding is covered by unit tests (a held slot rejects the next
request with `capacity_exhausted`; release returns the slot) and by a load
scenario (`benchmarks/capacity_saturation_test.go`): with every slot held
against a black-hole destination, the overflow wave is rejected instantly
with `capacity_exhausted` (never waiting for a free slot), and both release
paths are exact — sender cancel and delivery-timeout backstop each free
every held slot with zero leaks (echo probe afterwards). The scenario runs
at 16,384 slots by default (a 65,536 concurrent hold exceeds a single
machine's per-tuple ephemeral port range and available RAM); the
65,536 production default is asserted in-scenario and in unit tests.

**Operational implication:** concurrency on the request path is bounded by
destination processing capacity and the slot array, not by a per-instance
lock. A hot destination is scaled by registering more instances (round-robin
spreads pushes) and by its own HTTP server's concurrency — there is no
per-instance request slot to collide on anymore.

---

## Failure behavior

### Instance disconnect and recovery

- When an instance deregisters (or is marked unhealthy by heartbeat timeout),
  new traffic **fast-fails**: the router stops selecting it, so requests are
  rejected at routing (no healthy instance), not left to hit deadlines.
- In-flight pushes to a deregistered instance are **not cancelled by the
  hub** — the synchronous call carries its own outcome: a dead process fails
  the push with a connection error (`502 delivery_failed`), a live one
  answers normally. Senders are never left waiting on hub state, because
  there is no hub state for a request.
- Re-registering the instance restores service immediately: first request
  after re-registration succeeds (recovery time ≈ 0 s).

### Caller cancellation

If a caller abandons a request (client deadline, cancellation) while the
destination is still working:

- The sender's context cancels the in-flight push: the exchange aborts with
  `499 cancelled` / `408 timeout` on the sender side. **No hub state is
  left behind** — there was never any.
- The destination may have already done the work, or may finish it anyway if
  its handler ignores context cancellation (the push connection closing is
  the only signal it gets). That abandoned work burns destination capacity
  (open finding T-3) — bounded by what the destination itself accepts, and
  invisible to the hub, which holds no orphan records.

### Subscriber churn

With a churning subscriber (register → subscribe → poll → unsubscribe →
deregister, repeatedly) alongside stable ones over 30 publish rounds:
**zero inconsistent rounds**, stable-subscriber delivery exactly as expected,
fan-out accounting consistent every round. Churn does not corrupt delivery.

### Burst handling

Under the push model every burst request is an independent synchronous
exchange with no per-destination contention: the benchmark fires 96
simultaneous requests against an idle hub and asserts **zero errors, zero
mismatches** (the 96-instance provisioning is kept from the mailbox(1) era
for comparability). A burst beyond the in-flight capacity array is rejected
`capacity_exhausted` at once — the honest overload signal; at default
capacity that takes 65,536 concurrent in-flight pushes.

### Sustained stability

30 s sustained load (8 workers across 32 destination instances; 5 × 6 s
buckets): the benchmark asserts **strictly zero errors and zero payload
mismatches** — under the push model every exchange is pushed and answered,
and there is no per-destination backpressure to drift — and measures heap
drift, GC cycles, and goroutine delta across the run. No leak, no drift, no
degradation between first and last bucket is the pass criterion.

---

## Long-poll semantics (events only)

`Poll` carries **pub/sub events only** — under the push model a request is
never waiting in a queue, so it never lands in a poll.

- `Poll` is a **long-poll**: the receiver blocks server-side until an event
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
- A blocked poll is woken **immediately** on event enqueue (T-1 wakeup fix,
  2026-12-05) or on queue removal (deregistration/shutdown).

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
  heartbeating without deregistering — **no hub state pins callers to it**:
  in-flight pushes to a silently-dead instance fail on their own (connection
  error → `502 delivery_failed`, or no answer → `504 delivery_timeout` once
  the delivery backstop expires), and new traffic is excluded from routing
  immediately. The event queue is deliberately **kept** (unlike
  deregistration, which removes it) so recovery by heartbeating still works.
- Deregistration triggers cleanup: event-queue removal (memory ownership
  released exactly once), subscription removal, poller channels closed.
  In-flight pushes complete or fail on their own — senders are never left
  waiting on hub state.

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
| T-3 | Work for an abandoned/cancelled request may still be performed by the destination (the push connection closing is the only cancellation signal its handler gets) | Keep client deadlines realistic; have destination handlers watch `ctx` so abandoned work aborts promptly; abandoned work consumes destination capacity |
| O-1 | The observability processor drops log records under load (drop-oldest, capacity 4,096; measured 133,750 dropped in 5 s at peak) | Do not rely on logs for complete audit trails under saturation; metrics counters remain exact |
| — | The whole synchronous request/response exchange fits in one POST, so it is bounded by the server's `write_timeout` (default 30 s) and the hub's `push_delivery_timeout` backstop (default 30 s); no native async result pattern (202 + polling) exists | Keep synchronous RPCs short; use publish + event poll for long-running work; raise the timeouts for legitimately long calls (no per-route override) |

---

## Verification

- **Benchmark suite** (`MESHBENCH=1 go test ./benchmarks -timeout 60m`):
  sustained stability (strictly zero-error under push), bursts, uneven load,
  disconnect/recovery, subscriber churn, batch amortization/fan-out, the
  capacity ladder (individual vs batched legs), and the poll-window boundary.
  Scenarios that measured the pull model's per-destination backpressure
  (`destination_busy` flood), orphan responses, or blocked-poll delivery
  latency were removed with the mechanisms; capacity shedding is covered by
  messaging unit tests instead.
- **Correctness checks in every scenario**: payload echo verified
  byte-for-byte (mismatch counter must be 0); client completions
  cross-checked against server-side delivered counters; queue depth read
  independently from `/metrics` (stays 0 for request-path load — requests
  never queue).
- **Resolved findings**:
  - E-3 (messages queued for a deregistered instance were dropped with the
    queue) — resolved first by the removal of the request queue, then moot:
    under the push model undelivered requests do not exist; a push either
    happens or fails into the sender's face.
  - E-4 (the server trusted callers to emit globally unique MessageIDs;
    duplicate IDs silently overwrote pending-correlation entries) — resolved
    by the push delivery model: `message_id` is informational, correlation
    happens through the synchronous call, and duplicates are harmless.
  - S-3 (a single instance sustained ~one outstanding request at a time) —
    resolved by the push model: there is no per-instance mailbox or serial
    poll→respond loop; a destination handles pushes concurrently through its
    own HTTP server, and the hub's only bound is the global capacity array.
- **Concurrency safety**: all packages pass under `-race`, including the
  serialization pool-safety tests (alias guards with distinct payloads and
  32×500 concurrent marshals) added with fix M-1.