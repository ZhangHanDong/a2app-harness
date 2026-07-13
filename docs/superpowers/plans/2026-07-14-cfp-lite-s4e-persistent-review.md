# CFP-lite S4e Persistent Review Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Complete split-plan S4e/P4 with a Harness-authoritative persistent ReviewChain, independent ReviewDoc response ingress, rebuildable Host confirmation projection, and exactly one approval-bound execution request.

**Architecture:** Extend the existing pure core ReviewChain with a versioned binding wrapper and review RuntimeEvents. AuthorityStore atomically owns review, parked binding, review ingress cursor, event log, and execution request. RuntimeDoc and ReviewDoc remain untrusted CRDT projection/ingress documents; Makepad Host renders and submits decisions but never owns authority.

**Tech Stack:** Rust 2024, serde/serde_json/blake3, autosurgeon/automerge, samod, Tokio, Makepad 2.0, agent-spec 1.0.0.

## Global Constraints

- Follow `specs/cfp-lite-s4e-persistent-review.spec`; do not weaken it to pass implementation.
- Use RED-GREEN-REFACTOR for every production behavior and record the expected RED cause.
- `cfp-lite-core` dependencies remain exactly serde, serde_json, and blake3.
- Review lifetime is exactly `86_400_000` ms and clock reads occur only in Harness.
- ReviewDoc, IngressDoc, and RuntimeDoc are distinct; AuthorityStore is never stored in CRDT.
- Only a valid AuthorityStore approve transaction creates `ExecutionRequested`.
- Preserve the sole fixed-port smoke and sole Harness child helper.
- Do not modify Cargo manifests/lock, Pi extension, AgentSplash, CFP v0.3 objects, or claim network exactly-once.

---

### Task 1: Persistent core ReviewChain binding and snapshot

**Files:**
- Modify: `cfp-lite-core/src/review.rs`
- Modify: `cfp-lite-core/src/lib.rs`
- Modify: `cfp-lite-core/tests/review_contract.rs`
- Modify: `cfp-lite-core/tests/source_discipline.rs`

**Interfaces:**
- Consumes: existing `ReviewChain`, `ReviewEvent`, `GateBindingV1`, and `GateBindingSnapshotV1`.
- Produces: `BoundReviewProposalV1`, `PersistentReviewEvent`, `PersistentReviewOutcome`, `PersistentReviewChain`, `PersistentReviewChainSnapshotV1`, and `PERSISTENT_REVIEW_SCHEMA_VERSION`.

- [ ] **Step 1: Write failing binding/snapshot test**

Add `test_persistent_review_chain_binding_snapshot_and_replay` that constructs an enforce Park `GateBindingV1`, proposes with `proposed_at_ms=1_000` and `expires_at_ms=86_401_000`, defers, approves at `86_400_999`, snapshot-restores, and asserts the Approved outcome returns the byte-equivalent original binding. Mutate each public snapshot field and require stable `ProtocolErrorCode`/field without constructing a chain.

- [ ] **Step 2: Verify the binding test is RED**

Run:

```bash
cargo test -p cfp-lite-core test_persistent_review_chain_binding_snapshot_and_replay -- --nocapture
```

Expected: compile failure because `PersistentReviewChain` and its snapshot API do not exist.

- [ ] **Step 3: Add the persistent wrapper using the existing reducer**

Implement the wrapper so all transitions delegate to `ReviewChain::apply`:

```rust
pub const PERSISTENT_REVIEW_SCHEMA_VERSION: u32 = 1;
pub const REVIEW_LIFETIME_MS: u64 = 86_400_000;

pub struct BoundReviewProposalV1 {
    binding: GateBindingV1,
    expected_reviewer: Principal,
    proposed_at_ms: u64,
    expires_at_ms: u64,
}

pub enum PersistentReviewEvent {
    Propose { proposal: BoundReviewProposalV1 },
    Approve { decision: BoundReviewDecisionV1 },
    Reject { decision: BoundReviewDecisionV1 },
    Defer { decision: BoundReviewDecisionV1 },
    Withdraw { review_id: String, intent_hash: String, manifest_hash: String, observed_at_ms: u64 },
    Expire { review_id: String, intent_hash: String, manifest_hash: String, observed_at_ms: u64 },
}
```

`BoundReviewDecisionV1::try_new` receives the Harness-bound reviewer `Principal`, app scope, exact hashes, and observed time. The proposal stores the expected reviewer, so a merely non-empty but different reviewer is rejected in core. Validate review lifetime with checked arithmetic and reject approval at `observed_at_ms >= expires_at_ms`. Build the persistent review ID from the existing review ID domain plus source, command principal, expected reviewer, manifest, proposal time, and expiry; do not use clock or entropy inside core.

Keep `PersistentReviewChain` opaque. Add public snapshot structs with `Serialize + Deserialize`, and a single `try_from_snapshot` that reconstructs/validates the embedded ReviewChain and every binding. Do not derive `Deserialize` on the opaque chain or binding.

- [ ] **Step 4: Write and verify transition-matrix RED/GREEN**

Add `test_persistent_review_transition_matrix_and_expiry` before implementing the remaining checks. It must cover Pending/Deferred legal transitions, all terminal repeats, wrong review/app/reviewer/hash/manifest, expiry boundary, sequence exhaustion, and replacement withdrawal. First run must fail at an unimplemented assertion; then implement only the validation required and rerun both selectors.

Run:

```bash
cargo test -p cfp-lite-core persistent_review -- --nocapture
```

Expected GREEN: two persistent review tests pass; existing ten review tests remain green.

- [ ] **Step 5: Enforce pure-core/source boundary**

Extend `test_gate_review_sources_exclude_side_effect_apis` to scan the new wrapper for `std::fs`, `std::net`, `std::time`, tokio, samod, WebSocket, Makepad, random/UUID, and direct system clock calls. Run the selector and `cargo test -p cfp-lite-core --test review_contract`.

- [ ] **Step 6: Commit Task 1**

```bash
git add cfp-lite-core/src/review.rs cfp-lite-core/src/lib.rs cfp-lite-core/tests/review_contract.rs cfp-lite-core/tests/source_discipline.rs
git commit -m "feat(core): bind persistent review subjects"
```

### Task 1b: Explicit review-authorized execution binding

**Files:**
- Modify: `cfp-lite-core/src/execution.rs`
- Modify: `cfp-lite-core/tests/execution_contract.rs`
- Modify: `cfp-lite-core/tests/review_contract.rs`
- Modify: `harness/src/capability.rs`

**Interfaces:**
- Consumes: enforce Park binding, its retained capability executor/retry route, and a validated Approved review ID.
- Produces: `EffectiveDecision::ReviewedDispatch`, `GateBindingV1::authorize_review`, a durable review authorization ID, and an executable binding with the unchanged stable execution ID.

- [ ] **Step 1: Write the failing Park authorization test**

Add `test_review_approved_binding_is_the_only_executable_park_derivation`. Require the original Park binding to retain executor/retry but remain rejected by `ExecutionBook::Request`; derive `ReviewedDispatch` with a valid review ID; require every original identity/policy field and stable execution ID to remain unchanged; require request/snapshot restore to pass; reject invalid review IDs, authorization of non-Park bindings, and forged snapshot authorization combinations.

- [ ] **Step 2: Verify RED then implement the explicit authorization state**

Advance the execution snapshot schema once. Add `EffectiveDecision::ReviewedDispatch` and `review_authorization_id: Option<String>` to the binding snapshot. Direct gate construction always has no authorization. `authorize_review` is valid only on enforced Park with a well-formed review ID and retained non-query executor/retry. Treat ReviewedDispatch as executable in ExecutionBook while preserving `PolicyDecision::Park`, `PermissionLevel::RequiresConfirmation`, `GateProfile::Enforce`, and `compatibility_override=false`.

- [ ] **Step 3: Retain the post-review route at the capability gate**

For enforce Park, use the registered action spec's executor/retry; for an unknown compatibility action use the existing PiAgent/AmbiguousExternalEffect fallback. Refuse remains route-free. Update capability matrix tests and require no pre-approval execution request.

- [ ] **Step 4: Verify and commit Task 1b**

Run focused execution/review/capability selectors plus the complete core suite, then commit:

```bash
git add cfp-lite-core/src/execution.rs cfp-lite-core/tests/execution_contract.rs cfp-lite-core/tests/review_contract.rs harness/src/capability.rs
git commit -m "feat(core): authorize reviewed execution bindings"
```

### Task 2: Review RuntimeEvents and deterministic projection

**Files:**
- Modify: `cfp-lite-core/src/event.rs`
- Modify: `cfp-lite-core/src/lib.rs`
- Modify: `cfp-lite-core/tests/runtime_event_contract.rs`
- Modify: `cfp-lite-core/tests/source_discipline.rs`

**Interfaces:**
- Consumes: Task 1 persistent review events/outcomes and existing `RuntimeProjection`.
- Produces: review event fact structs, `ReviewProjectionRecordV1`, review indexes in `RuntimeProjectionSnapshotV3`, and schema/reducer constants incremented to 3.

- [ ] **Step 1: Write the failing review event/projection test**

Add `test_review_runtime_events_rebuild_projection_and_redact_payloads`. Construct valid chains for proposed→deferred→approved→requested, rejected, withdrawn, expired, and terminal-conflict ignored. Assert replay/hash equality, exact review statuses, and absence of a sentinel payload/prompt/debug/secret in all serialized events.

- [ ] **Step 2: Verify RED**

Run:

```bash
cargo test -p cfp-lite-core test_review_runtime_events_rebuild_projection_and_redact_payloads -- --nocapture
```

Expected: compile failure because review RuntimeEvent constructors/body variants do not exist.

- [ ] **Step 3: Add schema-v3 review facts and constructors**

Add exact event types and bodies:

```rust
const REVIEW_PROPOSED: &str = "review.proposed";
const REVIEW_APPROVED: &str = "review.approved";
const REVIEW_REJECTED: &str = "review.rejected";
const REVIEW_DEFERRED: &str = "review.deferred";
const REVIEW_WITHDRAWN: &str = "review.withdrawn";
const REVIEW_EXPIRED: &str = "review.expired";
const REVIEW_DECISION_IGNORED: &str = "review.decision_ignored";
```

Review facts include only review/source/response IDs, action, intent hash, principal/scope, manifest hash, proposed/expiry/observed time, status, and stable ignored code. An approved fact additionally carries the stable execution ID derived from its original binding; every other review fact has no execution link. Constructors validate IDs, hashes, status/event-type agreement, and parent sequence before returning `RuntimeEvent`.

- [ ] **Step 4: Extend the projection reducer with causal checks**

Advance `RUNTIME_EVENT_SCHEMA_VERSION`, `RUNTIME_PROJECTION_SCHEMA_VERSION`, and `RUNTIME_REDUCER_VERSION` to 3. Add ordered review records and indexes. Reject duplicate proposal, decision before proposal, hash/manifest/source mismatch, illegal state edge, any non-approved review carrying an execution link, and an approved review whose immediately following event is not the unique `ExecutionRequested` with the same execution/source/intent IDs. This reducer validates ordered event causality only; Task 4 AuthorityStore candidate/replay validation proves that the adjacent approved/requested pair belongs to one WAL generation.

Keep execution and gate behavior byte-stable except for the intentional snapshot schema/version change.

- [ ] **Step 5: Verify malformed history and redaction GREEN**

Run:

```bash
cargo test -p cfp-lite-core --test runtime_event_contract -- --nocapture
cargo test -p cfp-lite-core --test source_discipline -- --nocapture
```

Expected: all legacy and review event tests pass; source scanner finds no new side-effect dependency.

- [ ] **Step 6: Commit Task 2**

```bash
git add cfp-lite-core/src/event.rs cfp-lite-core/src/lib.rs cfp-lite-core/tests/runtime_event_contract.rs cfp-lite-core/tests/source_discipline.rs
git commit -m "feat(core): reduce persistent review events"
```

### Task 3: ReviewDoc wire schema and bounded RuntimeDoc projection

**Files:**
- Modify: `shared/src/lib.rs`
- Create: `shared/tests/review_doc_contract.rs`
- Modify: `shared/tests/execution_projection_contract.rs`

**Interfaces:**
- Consumes: core `RawIngressItem` and review projection record fields.
- Produces: `ReviewDoc`, `ReviewResponseInboxItem`, `ReviewAck`, `ReviewView`, and `AgentDoc.review_views`.

- [ ] **Step 1: Write failing Automerge round-trip/boundary test**

Create `test_review_doc_round_trip_and_projection_boundary` with a ReviewDoc response/ack and 65 ReviewViews. Require stable hydrate/reconcile, distinct schemas, latest-64 truncation through the Harness-facing helper contract, and no authority/binding/outbox fields in public structs.

- [ ] **Step 2: Verify RED**

Run:

```bash
cargo test -p shared test_review_doc_round_trip_and_projection_boundary -- --nocapture
```

Expected: compile failure because ReviewDoc and ReviewView do not exist.

- [ ] **Step 3: Add exact CRDT wire types**

Implement:

```rust
pub struct ReviewDoc {
    pub schema_version: u64,
    pub response_items: Vec<ReviewResponseInboxItem>,
    pub acks: Vec<ReviewAck>,
}

pub struct ReviewResponseInboxItem {
    pub protocol: String,
    pub producer_id: String,
    pub producer_sequence: u64,
    pub response_id: String,
    pub app_id: String,
    pub claimed_reviewer: Option<WireClaimedActor>,
    pub action: String,
    pub payload_json: String,
    pub created_at: String,
}
```

Map it to `RawIngressItem` with both `ingress_id=response_id` and the sequencing-only `request_id=response_id`; parse the authoritative candidate `review_id` only later in the Harness exact-payload adapter. Define `ReviewAck` with transport principal, producer, and contiguous cursor.

Add a redacted `ReviewView` with review/source ID, app/action, intent/manifest hash, status, expiry, reviewer principal optional only after a decision, and stable code. Add missing-default autosurgeon handling to `AgentDoc.review_views`.

- [ ] **Step 4: Verify shared GREEN**

Run:

```bash
cargo test -p shared -- --nocapture
```

Expected: new and all existing shared tests pass.

- [ ] **Step 5: Commit Task 3**

```bash
git add shared/src/lib.rs shared/tests/review_doc_contract.rs shared/tests/execution_projection_contract.rs
git commit -m "feat(shared): add review ingress and projection"
```

### Task 4: AuthorityStore review state and atomic transactions

**Files:**
- Modify: `harness/src/authority_store.rs`
- Modify: `harness/src/main.rs` only for test helpers required to construct bindings

**Interfaces:**
- Consumes: Tasks 1–3 persistent chain, RuntimeEvents, ReviewDoc raw items, and existing execution book.
- Produces: Authority schema v3, review ingress snapshot/cursors, atomic Park/propose, decision/request, expiry, and regate APIs.

- [ ] **Step 1: Write failing Park/proposal atomicity test**

Add `test_park_atomically_proposes_review_and_replaces_active_slot` in the AuthorityStore test module. Capture WAL bytes around encode/prepare-sync/marker-sync faults, retry, and assert each successful generation contains capability plus proposal (and withdrawal on replacement), one active chain record/binding, zero execution requests, and correct ingress ack.

- [ ] **Step 2: Verify RED**

Run:

```bash
cargo test -p harness test_park_atomically_proposes_review_and_replaces_active_slot -- --nocapture
```

Expected: compile failure because AuthorityState/commit candidates have no persistent review state.

- [ ] **Step 3: Advance persistence schema and integrate Park**

Advance Authority schema/reducer constants once. Add to state and every commit/snapshot/recovery validator:

```rust
review_ingress_state: IngressStateSnapshotV1,
review_ack_cursors: BTreeMap<String, BTreeMap<String, u64>>,
review_chain: PersistentReviewChainSnapshotV1,
```

Change gate commit APIs to receive an authoritative proposal-time context for Park. In `append_initial_gate`, call `PersistentReviewChain::apply(Propose)` and append review events before building the candidate. If the outcome replaces an active review, remove the old parked binding and append `review.withdrawn` in the same candidate.

Validate a bijection between the one active Pending/Deferred persistent subject and `parked_bindings`; terminal review records have no parked binding.

- [ ] **Step 4: Write failing approve/idempotency test**

Add `test_review_approve_atomically_requests_original_execution_once`. Verify the first matching response appends approved+requested, the same response is a no-op, a different late response appends one ignored fact, and WAL fault/retry never creates a second ledger/outbox row.

Run once and confirm RED because `commit_review_response` does not exist.

- [ ] **Step 5: Implement review response transaction**

Add a `commit_review_response` API that first applies the existing core ingress planner against the separate review state. Parse exact payload keys and bind the supplied reviewer Principal/app scope. Then apply the persistent review event:

```rust
match outcome {
    PersistentReviewOutcome::Approved { binding, .. } => {
        // append approved, request original binding, remove park atomically
    }
    PersistentReviewOutcome::Rejected { .. } => { /* remove park */ }
    PersistentReviewOutcome::Deferred { .. } => { /* keep park */ }
    PersistentReviewOutcome::Ignored { .. } => { /* append redacted ignored */ }
    _ => return Err(invalid_candidate(...)),
}
```

Malformed wire candidates advance only the separate contiguous review ack with a redacted rejection/ignored event; they never poison the stream.

- [ ] **Step 6: Add non-approve/expiry and manifest-regate RED/GREEN**

Write these tests before their production branches:

- `test_review_non_approve_transitions_and_startup_expiry_never_execute`
- `test_manifest_regate_withdraws_review_and_rebinds_or_dispatches`
- `test_review_authority_recovery_rejects_corrupt_or_legacy_state`

Implement `commit_due_review_expiries(fence, observed_at_ms)` and extend policy activation so old review withdrawal and re-gate result share the activation frame. Extend exact-genesis, candidate validation, WAL semantic replay, snapshot validation, and legacy-version failure checks.

Run:

```bash
cargo test -p harness authority_store::tests::test_review -- --nocapture
cargo test -p harness test_manifest_regate_withdraws_review_and_rebinds_or_dispatches -- --nocapture
```

Expected GREEN: every new AuthorityStore review selector passes and all previous store tests remain green.

- [ ] **Step 7: Commit Task 4**

```bash
git add harness/src/authority_store.rs harness/src/main.rs
git commit -m "feat(harness): persist review authority transactions"
```

### Task 5: Harness ReviewDoc runtime, startup expiry, and projection

**Files:**
- Create: `harness/src/review.rs`
- Modify: `harness/src/main.rs`

**Interfaces:**
- Consumes: AuthorityStore Task 4 APIs and shared ReviewDoc/ReviewView.
- Produces: review adapter/runtime, three-document startup, Host spawn env, change loop, expiry loop, and projection retry.

- [ ] **Step 1: Write failing review ingress/ack test**

Add `test_review_ingress_dedupes_rejects_forgery_and_advances_ack` with initial snapshot items 2, malformed 1, duplicate 1, forged reviewer, unknown action, and legal 3. Register changes before processing snapshot, inject a racing item, and assert exact principal/ack/event/execution counts.

- [ ] **Step 2: Verify RED**

Run:

```bash
cargo test -p harness test_review_ingress_dedupes_rejects_forgery_and_advances_ack -- --nocapture
```

Expected: compile failure because `harness::review` and the review loop do not exist.

- [ ] **Step 3: Implement the review adapter and loop**

In `harness/src/review.rs`, define exact action/payload parsing, principal binding, a distinct review producer stream, and ack projection. Do not implement transition rules; call AuthorityStore.

In `main.rs`, create `fresh_review_document`, add ReviewDoc and review producer identity to `HostSpawnConfig`, BridgeState, and startup config. Start `run_review_change_loop` only after all three documents and both listeners are ready. The loop must call `review_document.changes()` before hydrating the initial snapshot.

- [ ] **Step 4: Write failing startup/projection test**

Add `test_review_startup_three_doc_contract_and_projection_rebuild`. Assert three distinct IDs, exact env names `MAKEPAD_HOST_REVIEW_DOC_ID` and `MAKEPAD_HOST_REVIEW_PRODUCER_ID`, recovered latest-64 views, and retry after injected reconcile failure without WAL change.

- [ ] **Step 5: Implement startup expiry and projection**

Before samod repo creation, compute `unix_epoch_millis()` in Harness and call the AuthorityStore due-expiry API. Add a Tokio interval that scans at one-second cadence but commits only when a review is due. Projection helpers must derive only from `store.state().projection` and use the existing single retry flag.

Extend source-order tests so AuthorityStore open → due expiry → policy activation all occur before repo/listener/Host spawn.

- [ ] **Step 6: Write and pass Pi/legacy bypass test**

Add `test_pi_legacy_and_gate_shaped_inputs_cannot_approve_review` before any adapter changes. Feed approved strings, unknown JSON keys, forged review/execution IDs, Host normal ingress, and debug payloads. Assert AuthorityStore generation/review/ledger/RuntimeDoc business fields stay byte-identical. No Pi protocol variant is added.

Run:

```bash
cargo test -p harness test_review -- --nocapture
cargo test -p harness test_pi_legacy_and_gate_shaped_inputs_cannot_approve_review -- --nocapture
```

- [ ] **Step 7: Commit Task 5**

```bash
git add harness/src/review.rs harness/src/main.rs
git commit -m "feat(harness): bridge review ingress and projection"
```

### Task 6: Makepad Host review card and typed response writer

**Required sub-skill:** Read and follow `makepad:makepad-2.0-design-judgment`, then the relevant Makepad 2.0 app-structure/events/layout/widgets skills before editing production UI.

**Files:**
- Create: `makepad-host/src/review.rs`
- Modify: `makepad-host/src/main.rs`
- Modify: `makepad-host/src/app.rs`
- Modify: `makepad-host/tests/fork_notify_smoke.rs`

**Interfaces:**
- Consumes: shared ReviewDoc/ReviewView and Harness env IDs.
- Produces: `HostReviewSequencer`, `ReviewCardState`, ReviewDoc connection, three button actions, and a source authority boundary test.

- [ ] **Step 1: Write failing Host review module/card test**

Add `test_s4e_host_review_card_and_response_boundary`. Test pure mapping for Pending, Deferred, and terminal views; stable sequence/response ID; exact action and canonical payload; terminal button visibility; and source scans forbidding AuthorityStore, ReviewChain apply, manifest parsing, RuntimeEvent append, or execution dispatch.

- [ ] **Step 2: Verify RED**

Run:

```bash
cargo test -p makepad-host test_s4e_host_review_card_and_response_boundary -- --nocapture
```

Expected: compile failure because `makepad-host/src/review.rs` and UI IDs do not exist.

- [ ] **Step 3: Implement the pure Host adapter**

Create `ReviewCardState::from_views(&[ReviewView])` and `HostReviewSequencer::append(decision, view, document)`. Use BTreeMap/`serde_json::to_string` for exact payload keys, checked sequence increment, and a spawn-scoped response ID. No reducer or authority code enters this module.

- [ ] **Step 4: Connect the third samod document**

In `main.rs`, load `MAKEPAD_HOST_REVIEW_DOC_ID`, find the document on the existing samod connection, publish `REVIEW_DOC` before the ready marker, and include RuntimeDoc review-view changes in the Signal-to-UI comparison. Do not add a network connection or repo.

- [ ] **Step 5: Render the confirmation card and actions**

Add one compact card above `splash_holder` with named action/app/expiry/status labels and Approve/Reject/Defer buttons. `sync_from_doc` derives card state only from `AgentDoc.review_views`. Button handlers call the review sequencer and do not mutate RuntimeDoc status locally. Terminal/no-review state hides or collapses the card.

- [ ] **Step 6: Verify Host GREEN and unchanged ingress**

Run:

```bash
cargo test -p makepad-host test_s4e_host_review_card_and_response_boundary -- --nocapture
cargo test -p makepad-host --test fork_notify_smoke -- --test-threads=1
cargo check -p makepad-host
```

Expected: review test and all previous Host boundary/notify tests pass; no new warning from review code.

- [ ] **Step 7: Commit Task 6**

```bash
git add makepad-host/src/review.rs makepad-host/src/main.rs makepad-host/src/app.rs makepad-host/tests/fork_notify_smoke.rs
git commit -m "feat(host): render persistent review decisions"
```

### Task 7: Real recovery path and fixed-port smoke extension

**Files:**
- Modify: `harness/tests/integration_smoke.rs`
- Modify: `harness/src/main.rs` only for a test seam proven necessary by RED

**Interfaces:**
- Consumes: complete S4e production path.
- Produces: sequential real-process evidence for pending review, Host replica restart, Harness restart, approval, replay, and one execution.

- [ ] **Step 1: Extend the existing smoke test first**

Within `smoke_json_ws_launch_clear_debug_streaming`, add an enforce AuthorityStore phase using the existing child helper. Submit a RequiresConfirmation action, connect a samod test replica to RuntimeDoc and ReviewDoc, capture the pending ReviewView, drop/recreate the replica, then abort/restart Harness against the same store.

- [ ] **Step 2: Verify RED at the first missing recovery behavior**

Run:

```bash
cargo test -p harness smoke_json_ws_launch_clear_debug_streaming -- --nocapture --test-threads=1
```

Expected: fail at pending review/review document observation before the production path is complete; it must not fail from port leakage or an unrelated fixture error.

- [ ] **Step 3: Complete only the production seams exposed by RED**

After restart, assert identical review ID, intent hash, manifest hash, and expiry. Append an exact ReviewDoc approve response, await one execution lifecycle, replay the response and append a conflicting reject, then inspect WAL for one Approved, one Requested, and one ignored terminal conflict. Reuse existing framed-WAL inspectors and child guards.

- [ ] **Step 4: Verify fixed-port GREEN repeatedly**

Run three times sequentially:

```bash
for run_index in 1 2 3; do
  cargo test -p harness smoke_json_ws_launch_clear_debug_streaming -- --nocapture --test-threads=1 || exit 1
done
```

Expected: 3/3 pass; ports 2341/2342 are released after every run; no child or replica survives.

- [ ] **Step 5: Commit Task 7**

```bash
git add harness/tests/integration_smoke.rs harness/src/main.rs
git commit -m "test(harness): prove persistent review recovery"
```

### Task 8: CI, historical contract alignment, lifecycle, and final acceptance

**Files:**
- Modify: `.github/workflows/ci.yml`
- Modify: `makepad-host/tests/fork_notify_smoke.rs`
- Modify: `specs/cfp-lite-s4d-capability-execution.spec` only to state that S4e extends the prior no-review boundary; do not weaken S4d gate/execution behavior
- Modify: `specs/cfp-lite-s4e-persistent-review.spec` only for discovered missing behavior, never to hide a failure

**Interfaces:**
- Consumes: all S4e selectors and prior S1–S4d gates.
- Produces: `test_s4e_review_authority_boundary_and_ci_gates`, CI commands, lifecycle logs, explain, and stamp.

- [ ] **Step 1: Write failing S4e boundary/CI test**

Add `test_s4e_review_authority_boundary_and_ci_gates` before CI edits. Require exact core dependency allowlist, three-doc Host env, Harness-only persistent review/event/request writers, Host-only ReviewDoc append, absent Pi decision variants, unchanged forbidden files, all 15 S4e selectors, parse/lint commands, workspace test, and sole fixed-port recovery command.

- [ ] **Step 2: Verify RED then add exact CI gates**

Run the selector and confirm it fails only for missing S4e CI lines. Add explicit `agent-spec parse/lint`, focused core/shared/Harness/Host review selectors, workspace serial test, and the sole smoke command. Rerun until GREEN.

- [ ] **Step 3: Run focused and full verification**

Run:

```bash
cargo test -p cfp-lite-core --test review_contract -- --nocapture
cargo test -p cfp-lite-core --test runtime_event_contract -- --nocapture
cargo test -p shared -- --nocapture
cargo test -p harness review -- --nocapture
cargo test -p makepad-host --test fork_notify_smoke -- --test-threads=1
cargo test --workspace -- --test-threads=1
cargo check --workspace
cargo fmt --all -- --check
git diff --check
```

Expected: zero failures; only pre-existing duplicate Makepad packages and unused ingress constructor warnings may remain.

- [ ] **Step 4: Parse/lint and run strict lifecycle with explicit changes**

First verify CLI and contract:

```bash
command -v agent-spec
agent-spec parse specs/cfp-lite-s4e-persistent-review.spec
agent-spec lint specs/cfp-lite-s4e-persistent-review.spec --min-score 0.7
agent-spec contract specs/cfp-lite-s4e-persistent-review.spec
```

Build one `--change` argument per exact path changed from the S4e base; do not use an empty worktree scope after commits. Run strict lifecycle with a dedicated run-log directory. Require 15 authored scenarios plus the synthetic boundary, with zero failed/skipped/uncertain/pending.

- [ ] **Step 5: Guard, explain, stamp, and requirement audit**

Use an isolated spec-dir symlink containing only S4e for the S4e guard, then run:

```bash
agent-spec explain specs/cfp-lite-s4e-persistent-review.spec --code . --format markdown
agent-spec stamp specs/cfp-lite-s4e-persistent-review.spec --code . --dry-run
```

Audit every split-plan S4e/P4 bullet and spec constraint against source/tests/WAL/runtime evidence. Confirm S5 remains explicitly conditional on makepad-dev R2 and no P5/P6 code entered the diff.

- [ ] **Step 6: Independent read-only review and final commit**

Provide the exact base..HEAD range, lifecycle checkpoint, requirement matrix, and forbidden-path audit to an independent reviewer. Critical/Important blocks commit/push; fix with a new RED test and rerun all affected evidence.

After review returns `Spec: PASS`, `Quality: PASS`, `Push: YES`, commit any final CI/spec-only closure:

```bash
git add .github/workflows/ci.yml makepad-host/tests/fork_notify_smoke.rs specs/cfp-lite-s4d-capability-execution.spec specs/cfp-lite-s4e-persistent-review.spec
git commit -m "ci: gate persistent review authority"
```

- [ ] **Step 7: Publish exact reviewed HEAD**

Fetch upstream/fork, verify upstream main remains an ancestor, push without force to `fork/docs/cfp-crdt-evolution-plan`, and require `git ls-remote` to equal local HEAD byte-for-byte.
