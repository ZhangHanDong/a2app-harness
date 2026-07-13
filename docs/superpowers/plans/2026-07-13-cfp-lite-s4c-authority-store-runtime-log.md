# CFP-lite S4c AuthorityStore and RuntimeEventLog Plan

> **For agent execution:** Use `superpowers:subagent-driven-development` task by task. Every implementation task requires RED → GREEN → REFACTOR evidence, an ignored report under `.superpowers/sdd/`, and a fresh independent read-only review before commit. The controller must not repair reviewer findings directly; return them to a fresh implementer turn.

**Goal:** Make typed Host ingress, its authoritative RuntimeEvent facts, ack cursors, and pending Pi delivery survive a real Harness crash/restart without putting authority into CRDT or expanding the executable action surface.

**Architecture:** `cfp-lite-core` gains validated, versioned persistence DTOs for deterministic ingress state plus a pure RuntimeEvent reducer/projection. The Harness owns a local single-writer framed WAL and optional validated snapshot outside samod. One synced WAL frame atomically binds the post-transition ingress state, newly appended events, ack cursors, and Pi delivery outbox operations. Only after that boundary may Harness update the rebuildable CRDT head/ack projections or attempt WebSocket delivery. A per-item completion channel removes a delivery only after the WebSocket writer reports `socket.send` success; because Pi has no application ack, S4c makes no end-to-end receipt claim.

**Toolchain:** Rust stable, serde/serde_json/BLAKE3, `fs2` advisory file locks, samod 0.6.1, Automerge 0.7.4, autosurgeon 0.10, Tokio/Axum, Node 24, TypeScript 5.9, agent-spec 1.0.0.

**Contract:** `specs/cfp-lite-s4c-authority-store-runtime-log.spec` — 12 authored scenarios.

**Baseline:** S4b product/remote head `7e6a43c98f779f363939ef24c5c0eae422f3ead9`; finalized S4c contract head `9f90d7b` (`53837bb` plus the two-phase WAL/privacy clarification). The S4b single fixed-port smoke already proves current-snapshot-first ingress processing, exact typed JSON, duplicate suppression, and all legacy launch/debug/streaming/clear flows.

**Durability boundary:** A frame uses prepare-and-commit ordering: append header/payload/checksum, `sync_all`, append the commit marker, then `sync_all` again. Success of the marker sync is the only business commit point. Snapshot rename, IngressDoc ack, RuntimeDoc head, mpsc enqueue, WebSocket write, and Pi processing are outside that atomic boundary. Snapshot is a checked replay accelerator, CRDT fields are disposable projections, and delivery is retried only until local WebSocket write success.

**Security boundary:** AuthorityStore is reachable only from Harness product code, but an advisory lock is neither distributed fencing nor an OS sandbox against another process under the same user. RuntimeEvent objects store hashes and redacted facts, not full prompts/payloads. The append-only WAL can still retain bounded pending-ingress values and exact typed outbox bodies from older frames after their logical terminal/removal; S4c does not claim encryption, secure erasure, or compaction. It remains CFP-inspired and does not invoke gate/review/dispatcher code.

---

### Task 1: Make ingress state versioned, restorable, and terminal-payload-redacting

**Files:**
- Modify: `cfp-lite-core/src/ingress.rs`
- Modify: `cfp-lite-core/src/lib.rs`
- Modify: `cfp-lite-core/tests/ingress_contract.rs`
- Modify: `cfp-lite-core/tests/source_discipline.rs`
- Modify: `cfp-lite-core/tests/dependency_discipline.rs`

- [ ] **Step 1: Write the exact snapshot/redaction RED**

Add `test_ingress_state_snapshot_round_trip_and_redaction`. Build one state containing:

- terminal accepted sequence 1;
- accepted sequence 3 waiting behind a gap;
- a sequence-2 rejected candidate whose raw payload, oversized invalid field, and claimed actor contain unique secret markers.

Serialize the absent versioned snapshot, restore it, close the gap, and require byte-identical outcomes, terminal ordering, accepted batch, and cursor. Assert terminal accepted/rejected entries contain only binding/fingerprint/redacted facts; only a still-buffered accepted item may retain its bounded typed value. Mutate schema version, snapshot checksum, stream/producer/position, global binding, cursor, fingerprint, principal, and pending intent fields one by one and require stable `{code, field}` errors with no `IngressState` construction.

Record the RED:

```bash
cargo test -p cfp-lite-core test_ingress_state_snapshot_round_trip_and_redaction -- --nocapture
```

- [ ] **Step 2: Add a validated persistence DTO, not unchecked state deserialization**

Refactor the private stored-entry vocabulary so a drained accepted entry becomes a terminal binding containing only ingress ID and fingerprint, while an accepted item still waiting behind a gap retains the validated `AcceptedIngress` required for a future drain. Store rejected pending/terminal facts as a dedicated redacted value with:

```text
stream key, producer sequence, ingress ID, fingerprint,
safe optional request/app/action/created-at metadata, code, field
```

Never retain invalid raw payload, oversized source values, or claimed actor in that fact. Extend `IngressTransition` with an ordered terminal-fact batch (accepted or rejected) while preserving `accepted_batch` and the S4a in-memory API for compatibility. The terminal batch order must match the sequence-drain order exactly.

Create a public versioned snapshot DTO with `Serialize + Deserialize`; keep `IngressState` itself free of `Deserialize`. Implement equivalent APIs:

```rust
IngressState::to_snapshot() -> IngressStateSnapshotV1
IngressState::try_from_snapshot(snapshot) -> Result<IngressState, IngressSnapshotError>
```

The snapshot carries a canonical state checksum. Restore must recompute it, then validate every stream/entry/global-ID one-to-one binding, sequence position, cursor continuity, pending accepted principal/producer/intent integrity, and 64-hex fingerprints before returning state. Use stable ordered containers and existing canonical JSON/BLAKE3 helpers; add no core dependencies or effects.

- [ ] **Step 3: Preserve all S4a semantics and review**

```bash
cargo test -p cfp-lite-core test_ingress_state_snapshot_round_trip_and_redaction
cargo test -p cfp-lite-core ingress
cargo test -p cfp-lite-core
cargo test -p shared test_ingress_doc_automerge_round_trip_and_core_conversion
rustfmt --edition 2024 --check cfp-lite-core/src/ingress.rs cfp-lite-core/src/lib.rs cfp-lite-core/tests/ingress_contract.rs cfp-lite-core/tests/source_discipline.rs cfp-lite-core/tests/dependency_discipline.rs
git diff --check
```

The independent reviewer must inspect the serialized bytes, not only getters, and prove exact duplicate/conflict/ack behavior is unchanged after terminal compaction.

Commit: `feat(core): persist and restore typed ingress state`

---

### Task 2: Define pure RuntimeEvent, projection, and inert execution types

**Files:**
- Create: `cfp-lite-core/src/event.rs`
- Modify: `cfp-lite-core/src/lib.rs`
- Create: `cfp-lite-core/tests/runtime_event_contract.rs`
- Modify: `cfp-lite-core/tests/source_discipline.rs`
- Modify: `cfp-lite-core/tests/dependency_discipline.rs`

- [ ] **Step 1: Write reducer and inert-ledger REDs**

Add exact selectors:

- `test_runtime_event_reducer_rebuilds_projection_and_fails_closed`
- `test_execution_ledger_types_are_inert_until_s4d`

The reducer test needs proposed/rejected events across multiple apps/requests and a valid earlier-parent chain. Replaying twice from empty must yield byte-identical request/app projection, head cursor, and canonical projection hash. Separate mutations must reject duplicate event ID, sequence gap/rollback, self/orphan/forward parent, cursor beyond head, malformed hash, and kind/body mismatch without changing the input projection.

The ledger test constructs every typed execution state and round-trips ledger/outbox DTOs, but proves the default collections remain empty and the event module has no gate, dispatcher, I/O, time, random, thread, or runtime call graph.

- [ ] **Step 2: Implement the versioned event model and deterministic reducer**

Add private/invariant-checked RuntimeEvent fields or an explicitly validated persistence representation. Use a versioned event-body enum with at least:

```text
InteractionProposed:
  request/app/principal/producer/sequence/action/created_at,
  claimed_actor_hash?, payload_hash, intent_hash

InteractionRejected:
  safe optional request/app/action/created_at,
  principal/producer/sequence/fingerprint/code/field
```

Top-level fields are `log_seq`, globally unique `event_id`, and optional `parent_event_id`. Proposed constructors consume an already validated `AcceptedIngress`; rejected constructors consume the redacted terminal fact from Task 1. Hash the canonical claimed actor and payload, never embed their full values in RuntimeEvent.

Implement a pure reducer that requires log sequences starting at 1 with no holes, parents already present or earlier in the same batch, unique IDs, and well-formed kind-specific bodies. Build an ordered request/app projection plus a canonical BLAKE3 projection hash. Do not use local time, random values, `HashMap`, or iteration-order-dependent serialization.

Define stable `ExecutionState`, `ExecutionLedgerEntry`, and `ExecutionOutboxItem` DTOs. They are vocabulary only: no S4c API may create an execution request or call an executor.

- [ ] **Step 3: Verify purity and review**

```bash
cargo test -p cfp-lite-core test_runtime_event_reducer_rebuilds_projection_and_fails_closed
cargo test -p cfp-lite-core test_execution_ledger_types_are_inert_until_s4d
cargo test -p cfp-lite-core
rustfmt --edition 2024 --check cfp-lite-core/src/event.rs cfp-lite-core/src/lib.rs cfp-lite-core/tests/runtime_event_contract.rs cfp-lite-core/tests/source_discipline.rs cfp-lite-core/tests/dependency_discipline.rs
git diff --check
```

Commit: `feat(core): add deterministic runtime event projection`

---

### Task 3: Add the rebuildable RuntimeDoc authority-head projection

**Files:**
- Modify: `shared/src/lib.rs`
- Create: `shared/tests/authority_head_contract.rs`
- Modify: `shared/tests/ingress_doc_contract.rs` (only add `authority_head: None` to the existing complete `AgentDoc` compatibility literal)

- [ ] **Step 1: Write the AuthorityHead boundary RED**

Add `test_authority_head_runtime_doc_round_trip_and_boundary`. Require an Automerge round trip for exact generation, head log sequence, reducer version, head commit hash, and projection hash. The test must also statically reject any AgentDoc/AuthorityHead fields containing events, ingress state, ack index, outbox, ledger, snapshot bytes/path, lock/fence, store directory, or write credentials.

- [ ] **Step 2: Add only the disposable projection**

Define `AuthorityHead` with the five exact public wire fields and add `authority_head: Option<AuthorityHead>` to `AgentDoc`. Keep `AgentDoc::default().authority_head == None`, preserve all legacy defaults, and derive only the autosurgeon/clone/equality traits needed for CRDT projection. Update the one pre-existing full `AgentDoc` test literal with explicit `authority_head: None`; make no other edit in that compatibility test. Do not add any conversion from AuthorityHead into an authorization input.

- [ ] **Step 3: Verify and review**

```bash
cargo test -p shared test_authority_head_runtime_doc_round_trip_and_boundary
cargo test -p shared
cargo test -p harness test_makepad_host_spawn_contract
rustfmt --edition 2024 --check shared/src/lib.rs shared/tests/authority_head_contract.rs shared/tests/ingress_doc_contract.rs
git diff --check
```

Commit: `feat(shared): project authority head in runtime doc`

---

### Task 4: Build the Harness-only framed WAL, lock, fencing, and checked snapshot

**Files:**
- Create: `harness/src/authority_store.rs`
- Modify: `harness/src/main.rs` (module declaration only in this task)
- Modify: `harness/Cargo.toml`
- Modify: `Cargo.lock`

- [ ] **Step 1: Write focused framing/locking REDs before the contract-level tests**

Inside `authority_store.rs` unit tests, first add focused selectors such as:

- `test_authority_wal_frame_round_trip_and_partial_tail`
- `test_authority_lock_is_exclusive`

The frame RED fixes exact magic, little-endian payload length, canonical JSON payload, raw 32-byte BLAKE3 checksum, and terminal commit marker. It must prove the two-sync protocol: prefix prepare sync precedes marker append, marker sync precedes memory installation. It must distinguish an incomplete final frame (truncate and sync while holding the lock) from a complete bad frame (fail closed). The lock RED opens the same temp directory twice and requires the second nonblocking open to fail immediately.

- [ ] **Step 2: Implement genesis, frame parsing, and process-lifetime lock**

Add only `fs2 = "0.4"` and direct `blake3 = "1"` Harness dependencies. Resolve the path from explicit `A2APP_AUTHORITY_DIR`, otherwise nonempty `HOME/.a2app-harness/authority`; never fall back to cwd. Create and hold `authority.lock` using `try_lock_exclusive` for the Store lifetime.

On a new directory, generate a store UUID and writer UUID inside Harness, write one generation/log-seq-0 genesis frame with empty validated AuthorityState, `sync_all` the WAL, then sync the parent directory before returning. A later open must parse/validate the full frame chain before any port or Host can start.

Use a `WriterFence { store_id, writer_epoch, expected_generation }`. Every mutating call validates all three fields. Writer epoch changes on each successful open; store ID never changes. Keep `generation` for WAL commits separate from RuntimeEvent `log_seq`.

Define the in-memory `AuthorityState`, versioned persistence snapshot, `PiOutboxEntry`/outbox operations, and a private `AuthorityCommitCandidate` in this task. Implement one internal `commit_candidate` engine that validates state/event/index/ack/outbox/projection relationships, writes and syncs the frame, and installs only after success. It must reject semantic no-op candidates. Do not expose the production ingress-to-candidate adapter yet; framing/snapshot tests may construct valid candidates directly from core test ingress/events.

- [ ] **Step 3: Implement snapshot and complete corruption/fence tests**

Finish the contract selectors:

- `test_authority_store_journal_snapshot_recovery_contract`
- `test_authority_store_single_writer_lock_and_fencing`

Snapshot fields must include schema/reducer versions, store ID, generation, head log sequence, head commit hash, exact WAL byte offset, full validated AuthorityState, and checksum excluding the checksum field. Write a same-directory temp file, sync it, rename atomically, then sync the directory. An existing malformed/mismatched snapshot fails open; only the temp file is ignorable. A valid older snapshot replays later frames.

During open, validate framing/checksum/previous-hash/generation/reducer/store-ID for every complete frame. Snapshot offset must be an exact frame boundary and its head hash must equal that frame. Inject mutations for every contract field. Lock/fence tests must cover wrong store ID, prior writer epoch, stale generation, lock release after drop, and continuation under a fresh epoch without byte changes on refusal.

Pre-marker encode/write/prepare-sync failures keep the old in-memory view and leave no valid marker; truncate and sync to the prior offset when possible. If rollback I/O cannot be proven, poison the handle. A marker-write or marker-sync error is an indeterminate outcome: poison immediately, install nothing in memory, and allow only reopen to decide by the valid-marker rule. Never retry on the same poisoned handle.

Use test-only fault injection at named I/O stages; do not expose a production env failpoint here.

- [ ] **Step 4: Verify and review**

```bash
cargo test -p harness test_authority_wal_frame_round_trip_and_partial_tail
cargo test -p harness test_authority_lock_is_exclusive
cargo test -p harness test_authority_store_journal_snapshot_recovery_contract -- --nocapture
cargo test -p harness test_authority_store_single_writer_lock_and_fencing -- --nocapture
cargo test -p harness
rustfmt --edition 2024 --check harness/src/authority_store.rs harness/src/main.rs
git diff --check
```

The reviewer must inspect the real byte framing, directory/file sync sequence, lock-handle lifetime, and the distinction between an incomplete tail and a corrupted complete frame.

Commit: `feat(harness): add single-writer authority wal`

---

### Task 5: Commit ingress state, events, ack, and Pi outbox in one WAL frame

**Files:**
- Modify: `harness/src/authority_store.rs`
- Modify: `harness/src/ingress.rs`

- [ ] **Step 1: Write the atomic-ingress RED**

Add `test_authority_store_ingress_commit_is_atomic_and_idempotent`. Use sequence 3 buffered first, accepted sequence 1, and rejected sequence 2. Require:

- buffered state is durable with no event/outbox/ack advance;
- sequence 1 produces one proposed event/outbox and cursor 1;
- sequence 2 closes the gap and atomically appends rejected-2 then proposed-3, advances cursor to 3, and enqueues only proposed-3 after the earlier item;
- exact duplicate, conflict, and unbindable input do not create a frame or increment generation/log sequence;
- event IDs and outbox delivery IDs are globally stable and unique after reopen.

Inject encode failure, pre-append failure, partial-prefix failure, prepare-sync failure, and marker-stage indeterminate failure. Pre-marker failures leave the live AuthorityState at the last durable generation; marker-stage failure poisons the handle and reopen must choose exactly the old generation when no marker survived or the complete new generation when a valid marker survived. Never claim the file bytes are unchanged after an injected partial write, and never continue using an indeterminate handle.

- [ ] **Step 2: Implement the candidate → validate → frame → sync → install transaction**

Refactor Harness ingress away from `IngressProcessor<QueuedPiSink>`. For each deterministically sorted wire item:

1. call `plan_ingress(store.ingress_state(), principal, raw)`;
2. return Duplicate/Conflict/Err without a Store commit;
3. build all RuntimeEvents from the ordered terminal batch;
4. encode the complete S4b `interaction.proposed` JSON for every accepted terminal into Pi outbox entries;
5. derive durable ack cursors exactly from the transition's post-state;
6. rebuild/validate projection and state hash;
7. append/sync one complete WAL frame;
8. only then install the candidate AuthorityState in memory.

Persist the complete post-transition ingress snapshot and ack-cursors-after, but only newly appended events and outbox operations—never the full prior event history in each frame. Proposed RuntimeEvents carry payload/actor hashes; their Pi outbox entries retain the exact typed body. Rejected terminals append only redacted events and no Pi delivery.

Add durable outbox removal as another fenced generation commit with no RuntimeEvent/log-seq increment. Its state transition must validate the delivery references an existing proposed event.

- [ ] **Step 3: Reopen and regression verification**

```bash
cargo test -p harness test_authority_store_ingress_commit_is_atomic_and_idempotent -- --nocapture
cargo test -p harness test_authority_store_journal_snapshot_recovery_contract
cargo test -p harness test_authority_store_single_writer_lock_and_fencing
cargo test -p harness test_ingress_ack_projection_and_gc
cargo test -p harness test_ingress_doc_concurrent_append_and_ack_merge
cargo test -p harness
rustfmt --edition 2024 --check harness/src/authority_store.rs harness/src/ingress.rs
git diff --check
```

Commit: `feat(harness): atomically persist typed ingress facts`

---

### Task 6: Integrate recovery projections and WebSocket-write-completed delivery

**Files:**
- Modify: `harness/src/main.rs`
- Modify: `harness/src/ingress.rs`
- Modify: `harness/src/authority_store.rs`
- Modify: `harness/tests/integration_smoke.rs` (Task 6 compatibility assertion only: preserve exact legacy defaults while accepting the required projected genesis `AuthorityHead`; the kill/restart expansion remains Task 7)

- [ ] **Step 1: Write projection and durable-delivery REDs**

Add exact selectors:

- `test_authority_pi_outbox_recovery_and_delivery_semantics`
- `test_authority_head_projection_is_rebuildable_and_untrusted`

The outbox test must distinguish no sender, closed sender, mpsc enqueue with completion still pending, WebSocket write failure, write success before removal commit, and durable removal. While one head is in flight, repeated flush calls may enqueue it only once. Restart clears the ephemeral in-flight marker: before a durable removal it retries the same delivery ID; after removal it does not.

The projection test starts with an empty, stale, and forged RuntimeDoc head. The production helper must overwrite only `authority_head` with exact Store generation/log-seq/reducer/head/projection hashes, leave all legacy fields untouched, and leave Store bytes/state unchanged when Automerge projection fails.

- [ ] **Step 2: Open Store before CRDT/network startup and project recovered state**

At the first line of `background_main`, resolve/open/fully recover AuthorityStore before creating the samod repo, binding either port, or spawning Host. A lock/version/corruption error must terminate the whole Harness with a nonzero status rather than merely ending the background thread while the main thread sleeps.

After fresh RuntimeDoc/IngressDoc creation and before network exposure:

- field-reconcile the exact `AuthorityHead` from Store;
- reconcile all durable ack cursors into the Harness-owned `acks` field;
- do not copy RuntimeEvents, outbox, paths, or fences into either CRDT;
- retain the new process-scoped Host principal for new items without deleting old durable streams.

Update the Host command builder to explicitly remove `A2APP_AUTHORITY_DIR` and `A2APP_AUTHORITY_FAILPOINT` from the inherited child environment before setting the existing allowlisted Host variables. The same-OS-user/default-HOME inference remains outside the S4c sandbox claim, but no dedicated authority path/failpoint env may be handed to Host.

On every successful ingress or delivery-removal commit, retry head/ack projection. A CRDT projection failure is logged/retried and never rolls Store back. Keep current-snapshot-first samod processing so an item present before listener wake is still reduced.

- [ ] **Step 3: Replace string handoff with per-item write completion**

Keep legacy broadcast semantics, but change the forwarding channel item to distinguish legacy frames from typed deliveries. A typed delivery carries body, stable delivery/event ID, and a oneshot completion sender. The forwarding task sends the actual Axum WebSocket frame and reports success only after `ws_tx.send(...).await` returns `Ok`; enqueue success alone is not delivery.

Maintain at most one typed FIFO head as an ephemeral in-flight ID. Do not hold the Bridge mutex while awaiting completion. On missing/closed sender, completion close, or write error, clear in-flight but retain the Store item. On write success, reacquire the Store, fenced-commit removal, project the new head, clear in-flight, and schedule the next durable head. If the removal commit fails, keep/retry the item and allow a stable-ID duplicate after reconnect/restart.

Do not add a Pi ack message or modify Pi production source. Comments and errors must state that local WebSocket write success is not Pi receipt or execution.

- [ ] **Step 4: Add the guarded crash seam**

Implement exact `A2APP_AUTHORITY_FAILPOINT=after_ingress_commit`: only when `HARNESS_HEADLESS=1`, trigger once on the first Store commit that appends a RuntimeEvent, immediately after the commit-marker sync and memory install, but before ack/head projection or Pi handoff. Use whole-process termination (`abort` or an equally unequivocal nonzero exit), not a panic caught by a worker. Ignore the env value in non-headless mode.

- [ ] **Step 5: Verify and review**

```bash
cargo test -p harness test_authority_pi_outbox_recovery_and_delivery_semantics -- --nocapture
cargo test -p harness test_authority_head_projection_is_rebuildable_and_untrusted
cargo test -p harness test_ingress_ack_projection_and_gc
cargo test -p harness test_typed_outbound_queue_retries_without_receiver
cargo test -p harness
rustfmt --edition 2024 --check harness/src/main.rs harness/src/ingress.rs harness/src/authority_store.rs
git diff --check
```

The old S4b queue test may be refactored to the new durable semantics, but its >16/no-lag/FIFO evidence must remain. The reviewer must explicitly reject any removal on mpsc enqueue rather than WebSocket write completion.

Because Task 6 now projects the recovered authority head before either port is exposed, the
pre-existing fixed-port smoke may replace its whole-`AgentDoc::default()` startup assertion with
an exact legacy-field-default assertion plus an exact generation/log-seq-0 genesis
`AuthorityHead` assertion. No Task 7 crash/restart, process-spawn, or WAL-inspection behavior is
authorized in this compatibility edit.

Commit: `feat(harness): recover and deliver authority outbox`

---

### Task 7: Prove real kill/restart, Harness-only reachability, and CI gates

**Files:**
- Modify: `harness/tests/integration_smoke.rs`
- Modify: `makepad-host/tests/fork_notify_smoke.rs`
- Modify: `shared/tests/authority_head_contract.rs`
- Modify: `.github/workflows/ci.yml`

- [ ] **Step 1: Refactor the sole process spawn and write the recovery RED**

Keep exactly one `#[tokio::test]` and one source occurrence of `Command::new(...).spawn()`. Extract one production-test spawn helper accepting Harness binary, temp HOME, explicit AuthorityStore directory, and optional failpoint. Call it twice sequentially; never overlap children.

In `smoke_json_ws_launch_clear_debug_streaming`:

1. start Harness A with `after_ingress_commit` and no Pi connection;
2. connect one samod replica, append the fixed valid `agent.ask`, and require Harness A to exit nonzero;
3. prove the old IngressDoc still has no ack and the old RuntimeDoc head remains at genesis generation/log-seq 0 after the crash seam;
4. start Harness B with the same AuthorityStore directory and no failpoint;
5. find its fresh RuntimeDoc/IngressDoc and require recovered log-seq 1 head plus the old stream's durable ack;
6. connect Pi, receive welcome and the exact original `interaction.proposed`, then wait for the write-success removal generation/head projection;
7. append the same old wire item to B's fresh IngressDoc; because the process-scoped principal changed it may classify as duplicate or conflict, but head log-seq must stay 1 and no second typed frame may appear;
8. continue through every existing launch/debug/streaming/clear assertion;
9. reap B on success and retain RAII kill/wait on every error/panic path.

Inspect the framed WAL or use an in-test read-only parser to confirm exactly one proposed event ID and no second outbox-enqueue operation. Do not expose a production AuthorityStore read endpoint.

- [ ] **Step 2: Add the source and CI contract REDs**

Add:

- `test_s4c_authority_store_is_harness_only` in the existing Makepad Host integration test;
- `test_s4c_ci_contract_gate_is_present` in the shared authority-head integration test.

The reachability audit recursively inspects manifests/source/env projection/shared schemas. It must permit AuthorityStore modules, `fs2`, lock/WAL/snapshot constants, and dedicated authority env handling only from Harness product code; existing unrelated Host filesystem use such as the ready marker is not forbidden. Reject the authority directory/env/handle or arbitrary append request in Host, Pi, AgentDoc, and IngressDoc, and require the Harness child builder to remove dedicated authority/failpoint env values. Phrase this as a product path boundary, not an OS ACL guarantee.

- [ ] **Step 3: Add ordered S4c CI commands without weakening prior gates**

Keep the existing Node install/typecheck/build/tests before Rust wrappers, all S1–S4b parse/lint steps, workspace tests, and ignored-dist cleanup. Add exact independent commands:

```bash
agent-spec parse specs/cfp-lite-s4c-authority-store-runtime-log.spec
agent-spec lint specs/cfp-lite-s4c-authority-store-runtime-log.spec --min-score 0.7
```

The workspace test remains the single owner of the fixed 2341/2342 kill/restart smoke.

- [ ] **Step 4: Repeat the actual crash test and review**

```bash
cargo test -p harness --test integration_smoke smoke_json_ws_launch_clear_debug_streaming -- --nocapture
cargo test -p harness --test integration_smoke smoke_json_ws_launch_clear_debug_streaming -- --nocapture
cargo test -p harness --test integration_smoke smoke_json_ws_launch_clear_debug_streaming -- --nocapture
cargo test -p makepad-host test_s4c_authority_store_is_harness_only
cargo test -p shared test_s4c_ci_contract_gate_is_present
agent-spec parse specs/cfp-lite-s4c-authority-store-runtime-log.spec
agent-spec lint specs/cfp-lite-s4c-authority-store-runtime-log.spec --min-score 0.7
rustfmt --edition 2024 --check harness/tests/integration_smoke.rs makepad-host/tests/fork_notify_smoke.rs shared/tests/authority_head_contract.rs
git diff --check
```

The independent reviewer must inspect process exit status, port/process non-overlap, exact crash seam, recovered ack/head/outbox, stable event ID, no second log-seq, complete legacy assertions, and unconditional child reap.

Commit: `test(harness): prove authority recovery across restart`

---

### Task 8: Full lifecycle, regression verification, independent review, and push

**Files:**
- Modify only in-boundary paths if verification identifies a real defect.
- Write ignored reports under `.superpowers/sdd/`.

- [ ] **Step 1: Fresh complete verification**

Start from clean ignored Node artifacts:

```bash
npm --prefix .pi/extensions/makepad install --ignore-scripts --no-package-lock
npm --prefix .pi/extensions/makepad run typecheck
npm --prefix .pi/extensions/makepad run build
npm --prefix .pi/extensions/makepad run test:cfp
npm --prefix .pi/extensions/makepad run test:typed
rm -rf .pi/extensions/makepad/dist
cargo test --workspace
cargo check --workspace
agent-spec parse specs/cfp-lite-s4c-authority-store-runtime-log.spec
agent-spec lint specs/cfp-lite-s4c-authority-store-runtime-log.spec --min-score 0.7
rustfmt --edition 2024 --check cfp-lite-core/src/lib.rs cfp-lite-core/src/ingress.rs cfp-lite-core/src/event.rs cfp-lite-core/tests/ingress_contract.rs cfp-lite-core/tests/runtime_event_contract.rs cfp-lite-core/tests/source_discipline.rs cfp-lite-core/tests/dependency_discipline.rs shared/src/lib.rs shared/tests/authority_head_contract.rs harness/src/main.rs harness/src/ingress.rs harness/src/authority_store.rs harness/tests/integration_smoke.rs makepad-host/tests/fork_notify_smoke.rs
git diff --check
git status --short
```

Confirm no tracked `dist`, `node_modules`, package lock, Makepad Host/Pi production edit, core manifest change, shared manifest change, gate/manifest/review production wiring, action execution, visual UI run, or unrelated user file is present.

- [ ] **Step 2: Run a non-empty 12-scenario lifecycle**

Derive the S4c product change set from this plan commit through product HEAD. Pass every actual product/test/manifest/lockfile/CI path as repeatable `--change`; exclude only the contract and plan documents. Run `agent-spec lifecycle` with explicit `--code`, `--min-score 0.7`, and a fresh run-log directory. Require 12 authored scenarios plus the synthetic boundary scenario, zero failed/skipped/uncertain/pending.

Run `agent-spec explain`, `stamp`, and an S4c-only boundary guard. The report must contain a scenario → selector → production path → assertion matrix and identify the exact commit range.

- [ ] **Step 3: Whole-stage independent review**

The final reviewer must directly inspect:

- no unchecked IngressState restore and no terminal accepted/rejected payload leak;
- RuntimeEvent full-order/parent/ID validation and hash-only payload/actor facts;
- WAL framing, complete-vs-partial corruption rule, sync and snapshot directory ordering;
- exact store-ID/writer-epoch/generation fencing and process-lifetime lock;
- one durable frame binding ingress next-state/events/ack/outbox;
- no `IngressProcessor<QueuedPiSink>` masquerading as a durable API;
- CRDT head/ack are post-commit rebuildable projections only;
- WebSocket writer completion rather than mpsc enqueue triggers removal;
- honest no-application-ack/no-exactly-once language;
- real sequential kill/restart with one fixed-port spawn source and full legacy regression;
- execution ledger/outbox remain empty and no gate/review/dispatcher/action expansion exists;
- Host/Pi have no product write path, without claiming OS sandboxing or CFP v0.3 conformance.

- [ ] **Step 4: Publish only after PASS**

After controller verification and fresh `Spec PASS / Quality PASS / Push YES`, push `docs/cfp-crdt-evolution-plan` to `fork`, verify the remote ref byte-for-byte equals local HEAD, and do not merge automatically.
