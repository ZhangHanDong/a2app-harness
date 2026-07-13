# CFP-lite S4e Persistent Review Design

## Context and selected approach

S1 through S4d already provide a transport-agnostic core, typed Host ingress,
Harness-only WAL authority, an enforced capability gate, and a durable execution
ledger. The remaining P4/S4e gap is that an enforced
`RequiresConfirmation` decision only parks a validated `GateBindingV1`; there is
no durable review proposal, no review-response ingress, and no Host projection
that can survive process restart.

Three implementation shapes were considered:

1. Put `review.approve` and related actions in the existing Host `IngressDoc`.
   This reuses transport code, but mixes Agent requests and reviewer decisions
   into one capability stream and weakens the principal boundary.
2. Add review decisions to the Pi JSON WebSocket. This is small, but violates
   the approved architecture: Pi is not the reviewer and must not be able to
   bypass the Host-facing confirmation boundary.
3. Use a separate ReviewResponseInbox CRDT document, while reusing the core
   ingress sequencing rules and core ReviewChain reducer. This keeps transport
   state disposable, gives review responses a distinct principal and stream,
   and leaves AuthorityStore as the only fact writer.

S4e selects option 3, as already required by
`docs/cfp-lite-core-split-plan.md` and `docs/cfp-crdt-evolution-plan.md`.

## Authority model

The three samod documents have non-overlapping roles:

- `RuntimeDoc` is a rebuildable Harness projection. It contains a bounded
  `ReviewView` list but no review credentials, pending binding, or append
  capability.
- `IngressDoc` remains the Host-to-Agent action inbox.
- `ReviewDoc` is the Host-to-Harness review-response inbox plus Harness-written
  acknowledgement cursors. Its items are untrusted wire candidates.

`AuthorityStore` owns the persisted ReviewChain, validated GateBinding snapshot,
expiry, review response dedupe state, RuntimeEvents, execution ledger, and WAL
commit boundary. Makepad Host cannot write any of these fields. The logical
reviewer principal is bound by the Harness adapter from the local Host transport;
`claimed_reviewer`, producer ID, timestamps, manifest hash, and intent hash in a
CRDT item are claims to validate, never authority.

S4e remains a CFP-inspired local profile. It does not add cryptographic identity,
remote attestation, AppBundle, Claim, Commitment, or distributed event writers.

## Core review model

The existing `cfp_lite_core::ReviewChain` remains the only transition state
machine. S4e adds a persistent wrapper rather than copying transition logic into
Harness:

- `BoundReviewProposalV1` contains the complete validated
  `GateBindingSnapshotV1`, the expected Harness-bound reviewer principal,
  authoritative `proposed_at_ms`, and `expires_at_ms`.
- `PersistentReviewChain` holds the existing ReviewChain plus a validated
  binding for each review record. Its versioned snapshot is public persistence
  bytes; restoration revalidates every intent, binding, review ID, status,
  sequence, and active slot before constructing the opaque chain.
- `PersistentReviewEvent` supports `Propose`, `Approve`, `Reject`, `Defer`,
  `Withdraw`, and `Expire`. Approve/Reject/Defer include review ID, intent hash,
  manifest hash, reviewer principal, and authoritative observed time.
- `PersistentReviewOutcome::Approved` returns the original validated
  `GateBindingV1`; no wire payload can substitute a different intent.

An enforced `Park` binding also retains the executor/retry route selected from
the activated capability manifest, although it remains non-executable. After a
valid Approved outcome, `GateBindingV1::authorize_review` derives a
`ReviewedDispatch` binding carrying that review ID. It preserves the original
source, intent, command principal, scope, manifest, profile, permission, and
stable execution ID. `ExecutionBook` accepts `ReviewedDispatch` as executable;
it still rejects the original Park binding. This avoids falsely rewriting a
RequiresConfirmation policy as AutoExecutable and makes the review
authorization explicit in the durable outbox snapshot.

The core remains free of I/O, clock reads, randomness, tokio, samod, WebSocket,
and Makepad. Harness supplies millisecond time at the adapter boundary. The
compiled review lifetime is exactly 24 hours (`86_400_000` ms); an expiry must
be later than proposal time and approval is invalid at or after expiry.

Review IDs are domain-separated hashes of source event ID, canonical intent
hash, command principal, expected reviewer principal, app scope, manifest hash,
proposal sequence, proposal time, and expiry. A manifest, reviewer, or other
bound-parameter change therefore cannot reuse the old review ID.

The inherited ReviewChain single-active-slot rule remains explicit. A new Park
proposal atomically withdraws the previous Pending/Deferred review and removes
its parked binding before installing the new one. This prevents inaccessible
orphan parks while retaining the already-shared S2 behavior.

## Runtime events and projection

The event/reducer schema advances once for the incompatible S4e model. Review
RuntimeEvents contain only stable identifiers and redacted metadata:

- `review.proposed`
- `review.approved`
- `review.rejected`
- `review.deferred`
- `review.withdrawn`
- `review.expired`
- `review.decision_ignored`

No review event stores full intent payload, Splash source, prompt, debug params,
model output, or reviewer-supplied error text. `review.decision_ignored` records
a stable code for duplicate, terminal-conflict, binding-mismatch, expiry, or
unauthorized-scope outcomes without echoing the rejected value.

`RuntimeProjection` rebuilds ordered review records from the event log and
cross-checks review-to-capability and review-to-execution causality. An approved
review fact carries its bound execution ID and is valid only when the next log
fact is the one matching `ExecutionRequested` for its original source and
intent. The pure reducer proves that ordered event link; AuthorityStore
candidate/replay validation separately proves that both facts were committed
in one WAL generation. Rejected, withdrawn, and expired reviews carry no
execution link. Deferred reviews remain active and retain their original
expiry.

`AgentDoc.review_views` is capped at the latest 64 redacted review records. Host
selects the single Pending/Deferred entry for its confirmation card. Deleting,
forging, or replaying this projection cannot approve or execute anything; the
Harness rewrites it from AuthorityStore.

## Atomic transitions

An enforced Park commit atomically appends the capability fact and
`review.proposed`, updates PersistentReviewChain, replaces the single parked
binding, and advances any ingress acknowledgement. It creates no execution
ledger entry.

An accepted review response is processed in one fenced WAL candidate:

- Approve validates reviewer scope, review ID, intent hash, manifest hash,
  active status, and expiry; then appends `review.approved` and the unique
  `ExecutionRequested`, derives the review-authorized binding, removes the
  parked binding, and enqueues the durable execution.
- Reject appends `review.rejected` and removes the parked binding.
- Defer appends `review.deferred`, keeps the binding parked, and creates no
  execution.
- Duplicate delivery does not append a second event. A distinct late or
  conflicting decision is acknowledged and appends one redacted
  `review.decision_ignored`; it never creates an execution.

System Withdraw is used when a newer proposal replaces the active review or a
manifest re-gate invalidates it. System Expire is committed before listeners
open on startup and by a bounded runtime scan. Both remove the parked binding
and create no execution.

Manifest activation remains pre-listener and atomic. A changed manifest first
withdraws the old review. Re-gating to Park creates a new review with a new ID;
re-gating to Dispatch creates the stable execution directly under the new gate;
re-gating to Refuse creates no review or execution. An old review response is
thereafter ignored.

## Review transport and Host UI

`shared::ReviewDoc` has a schema version, append-only response items, and
Harness-owned ack cursors. A response item contains protocol, producer/session,
sequence, response ID, app ID, optional claimed reviewer, decision action,
canonical JSON payload, and created-at claim. It converts to the existing core
`RawIngressItem`, so ordering, dedupe, limits, and contiguous acknowledgement
semantics are reused without treating the resulting intent as executable.

Only exact actions `review.approve`, `review.reject`, and `review.defer` are
accepted from Host. Their payload has exact keys `review_id`, `intent_hash`, and
`manifest_hash`. Host cannot submit propose, withdraw, expire, execution, gate,
or approval-shaped RuntimeEvents.

Harness creates RuntimeDoc, IngressDoc, and ReviewDoc before opening listeners,
passes all three IDs plus a spawn-scoped review producer ID to Host, and runs a
separate review change loop. The loop registers its change stream before the
initial snapshot read, so pre-existing responses and racing writes are both
processed once.

Makepad Host renders a small confirmation card above the splash holder. The
card shows action, app scope, status, expiry, and shortened stable IDs; it never
shows untrusted full payload. Approve, Reject, and Defer append a typed response
to ReviewDoc through a sequencer. Buttons disappear after Harness projects a
terminal status. Restarting Host reconstructs the same card from RuntimeDoc;
no local UI flag is authoritative.

## Recovery and failure behavior

The AuthorityStore schema/reducer version advances and old S4d stores fail
closed instead of being interpreted as review-capable. Snapshot and WAL replay
validate the review chain, parked-binding bijection, review response cursors,
event parent chain, and approved-review execution link.

On Harness restart, AuthorityStore is opened and due reviews are expired before
samod repository creation, listener bind, or Host spawn. The recovered
ReviewProjection is then written to a fresh RuntimeDoc. A Host restart may
produce a new response producer/session; a repeated approval is still a
terminal conflict and cannot create a second execution.

Projection failure never rolls back an AuthorityStore commit. It schedules the
existing rebuildable projection retry. A malformed review response is
durably/contiguously acknowledged with a redacted ignored/rejected outcome so
one bad item cannot poison the stream.

## Verification strategy

Implementation follows RED-GREEN-REFACTOR per subsystem:

1. Core tests prove bound ReviewChain snapshots, exact transitions, expiry,
   deterministic replay, event redaction, and invalid history rejection.
2. AuthorityStore tests prove Park/propose and approve/request atomicity,
   duplicate/conflict behavior, manifest re-gate, WAL/snapshot corruption, and
   restart expiry.
3. Shared and Host tests prove ReviewDoc round-trip, source boundaries, UI
   mapping, and absence of authority writes.
4. Harness tests prove the third-document startup contract, untrusted principal
   handling, projection rebuild, Pi/legacy bypass resistance, and response
   stream progress.
5. The sole fixed-port smoke is extended sequentially to prove pending-review
   Harness restart, simulated Host replica restart, approval, exactly one
   execution request, and unchanged legacy/streaming latency behavior.

No second fixed-port Tokio test or second Harness child-spawn helper is added.
