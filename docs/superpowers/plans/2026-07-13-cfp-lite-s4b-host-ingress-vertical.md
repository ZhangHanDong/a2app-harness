# CFP-lite S4b Host Ingress Vertical Slice Plan

> **For agent execution:** Use `superpowers:subagent-driven-development` task by task. Every implementation task requires RED → GREEN → REFACTOR evidence, an ignored task report, and a fresh independent read-only review before commit.

**Goal:** Carry a real Makepad `agent.notify(action, payload)` through a separate CRDT ingress document, the S4a deterministic processor, a process-local reliable outbound queue, and a typed JSON WebSocket envelope into the Pi extension while retaining the complete legacy AgentDoc/Label path.

**Architecture:** The Harness creates two in-memory Automerge documents in one samod repo. `AgentDoc` remains the compatibility RuntimeDoc; `IngressDoc` is a hostile replicated inbox plus Harness-owned ack projection. The spawned Host appends only notify items using list insertion and captures actions once at the top-level `MatchEvent`. The Harness binds every item to a spawn-scoped channel principal, reduces it through `IngressProcessor`, atomically queues accepted typed messages before state installation, projects terminal ack cursors, and hands queued messages to the current Pi WebSocket through a per-connection mpsc sender rather than the capacity-16 broadcast channel. Pi validates the complete typed envelope and maps it, or the legacy `ai:*` strings, into one internal action dispatcher. Nothing in S4b is durable or authoritative.

**Toolchain:** Rust stable, samod 0.6.1, Automerge 0.7.4, autosurgeon 0.10, Makepad fork rev `06e2d4ce860bde839f4798c8332a28e42a375104`, Node 24, TypeScript 5.9, agent-spec 1.0.0.

**Contract:** `specs/cfp-lite-s4b-host-ingress-vertical.spec` — 11 authored scenarios.

**Baseline:** S4a remote/product head `d6ad1c3afb51a0cc7d91c65648bbb4539e50ba00`; S4b contract commit `9f0cfad`. The current workspace has 61 passing Rust tests, including the one fixed-port Harness smoke and its nested Node fixture.

**Security and reliability boundary:** The UUID-derived Host producer/principal labels are spawn scoped, not authenticated writer identities. CRDT values remain untrusted. Ack means terminal reduction completed and accepted items were queued in memory; it does not mean Pi or an external system executed anything. Harness restart loses processor state, docs, and outbound queue.

---

### Task 1: Create distinct Runtime/Ingress documents and a pure Host spawn contract

**Files:**
- Modify: `harness/src/main.rs`
- Modify: `harness/tests/integration_smoke.rs`

- [ ] **Step 1: Write REDs without creating another fixed-port process**

Add `test_makepad_host_spawn_contract` as a non-port unit test around an absent pure spawn-configuration helper. Extend the existing `smoke_json_ws_launch_clear_debug_streaming`—do not add a second `#[tokio::test]`—to query absent `/ingress_doc_id`, find both documents over the same samod connection, and require different IDs plus exact `AgentDoc`/`IngressDoc` hydration.

Record both failures before production edits:

```bash
cargo test -p harness test_makepad_host_spawn_contract
cargo test -p harness --test integration_smoke smoke_json_ws_launch_clear_debug_streaming -- --nocapture
```

- [ ] **Step 2: Build two docs and deterministic Host spawn inputs**

Extract helpers that initialize fresh `AgentDoc` and `IngressDoc` values and create two distinct repo documents. Keep `/doc_id` and `MAKEPAD_HOST_DOC_ID` unchanged; add `/ingress_doc_id`. Generate one UUID v4 `host_channel_id` per Harness process, then derive exactly:

```text
producer_id = makepad-host:<uuid>
principal_id = transport:makepad-host:<uuid>
```

Add a pure `HostChannelIdentity::from_uuid`/equivalent constructor that derives both labels from the same fixed UUID, and a pure `HostSpawnConfig` constructor that accepts that identity plus the binary path, both doc IDs, WS URL, and ready marker. Unit-test the exact identity derivation and env projection without spawning a process or binding a port. The real command builder consumes this value and sets `MAKEPAD_HOST_INGRESS_DOC_ID` and `MAKEPAD_HOST_PRODUCER_ID` in addition to existing env values; the Harness ingress runtime retains the identity's principal field rather than reconstructing it from wire data. Headless mode still creates and publishes both docs but never spawns Host.

Do not add ingress processing yet. Do not change manifests, lockfile, RuntimeDoc fields, or existing Pi message semantics.

- [ ] **Step 3: Verify and review**

```bash
cargo test -p harness test_makepad_host_spawn_contract
cargo test -p harness --test integration_smoke smoke_json_ws_launch_clear_debug_streaming -- --nocapture
cargo test -p harness --test integration_smoke
rustfmt --edition 2024 --check harness/src/main.rs harness/tests/integration_smoke.rs
git diff --check
```

Commit: `feat(harness): create separate host ingress document`

---

### Task 2: Capture real Makepad actions and append field-isolated Host ingress

**Files:**
- Create: `makepad-host/src/ingress.rs`
- Modify: `makepad-host/src/main.rs`
- Modify: `makepad-host/src/app.rs`
- Modify: `makepad-host/tests/fork_notify_smoke.rs`

- [ ] **Step 1: Write the real-VM mapper/writer RED**

Add `test_agent_notify_maps_to_ingress_item`. Reuse the S3 real Script VM and public action receiver to produce `SplashAction::Notify { event_id: "agent.ask", payload: "{\"message\":\"hello\"}" }`, then pass that real action through an absent production action-consumer/sequencer. Require exact protocol, producer, sequence, ingress/request IDs, app, null claimed actor, raw payload, and injected Unix-millisecond string.

The RED must also expect:

- sequence 2 for the next successful append;
- no append for `None`;
- missing `notify_items` list or injected insertion failure leaves both doc bytes and next sequence unchanged;
- production source has top-level `impl MatchEvent for MakepadHostApp`, `self.match_event(cx, event)`, and delegation to the tested consumer;
- `agent_splash.rs` has no competing `SplashAction::Notify` capture.

- [ ] **Step 2: Implement dual-doc Host startup and the single capture point**

Add `INGRESS_DOC: OnceLock<DocHandle>` and the spawn-provided producer ID. The background thread must find/store both RuntimeDoc and IngressDoc before writing the ready marker. The RuntimeDoc change listener remains responsible only for legacy UI signals; no ingress action may fall back to `AgentDoc` or hidden labels.

Implement a small `HostIngressSequencer`/equivalent production consumer. It starts at sequence 1, maps `event_id` to the CFP-lite action, derives `ingress_id=request_id=<producer>:<sequence>`, uses the current top-level app ID, and accepts an injected created-at value for tests. Production time is decimal Unix epoch milliseconds.

Append by obtaining the root `notify_items` list object and calling `autosurgeon::reconcile_insert` at its end inside one transaction. Never hydrate and reconcile the full `IngressDoc`. Increment sequence only after the insertion transaction commits successfully. Treat a missing doc/list or reconciliation error as a no-op with unchanged sequence.

Implement `MatchEvent::handle_actions` on `MakepadHostApp`; for each action, cast to `SplashAction` and delegate to the tested production consumer exactly once. Call `self.match_event(cx, event)` inside the existing panic-contained `AppMain::handle_event` before widget propagation, preserving window-close handling, debug input ordering, and legacy Signal/Draw behavior.

- [ ] **Step 3: Verify and review**

```bash
cargo test -p makepad-host test_agent_notify_maps_to_ingress_item -- --nocapture
cargo test -p makepad-host test_agent_notify_is_callable_from_host_vm
cargo test -p makepad-host
cargo check -p makepad-host
rustfmt --edition 2024 --check makepad-host/src/main.rs makepad-host/src/app.rs makepad-host/src/ingress.rs makepad-host/tests/fork_notify_smoke.rs
git diff --check
```

Commit: `feat(host): append typed notify ingress`

---

### Task 3: Reduce ingress into a queued typed envelope and project ack/GC

**Files:**
- Create: `harness/src/ingress.rs`
- Modify: `harness/src/main.rs`

- [ ] **Step 1: Write processor/outbound/CRDT REDs**

Add exact selectors:

- `test_ingress_ack_projection_and_gc`
- `test_ingress_doc_concurrent_append_and_ack_merge`
- `test_typed_outbound_queue_retries_without_receiver`

The ack test must include two streams and an accepted→rejected→accepted terminal run. Assert the rejected item advances ack without entering outbound; retention keeps the last 32 acknowledged items and all future/gap items. The concurrency test forks a common Automerge head, performs the exact Host-style `reconcile_insert` on one replica and Harness ack/targeted GC on the other, merges in both orders, and compares normalized hydrated results.

The outbound test must close three loopholes:

1. a batch larger than 16 is serialized and queued in exact producer order;
2. no connection or a closed per-connection sender retains the unsent head;
3. an injected encoder failure appends zero messages and leaves `IngressProcessor` state byte-identical.

- [ ] **Step 2: Implement the process-local ingress runtime**

Define a serde DTO named exactly `interaction.proposed` with:

```text
protocol, event_id, request_id, parent_event_id=null, app_id,
claimed_actor, action, payload, created_at, producer_id,
producer_sequence, transport_principal_id, intent_hash
```

Set `event_id` from ingress ID and `intent_hash` directly from `AcceptedIngress::intent().intent_hash()`. Add a JSON encoder boundary that can be replaced by a failing test function. `QueuedPiSink::commit_batch` first encodes the entire batch into a temporary `Vec<String>` and only then extends its `VecDeque`; no fallible work follows a successful sink commit before S4a installs next state.

Build `IngressRuntime` around one `IngressProcessor<QueuedPiSink>` for the Harness process lifetime. On every IngressDoc change, hydrate the untrusted item list, sort deterministically by producer ID/sequence/ingress ID, convert through `shared` into raw core ingress, and call the processor with the internally retained channel principal. Wire producer and claimed actor never replace that principal.

For every successful transition, project the maximum `ack_cursor_after` in its outcomes. Rejected terminals may advance ack with no outbound message. Upsert the Harness-owned `acks` field monotonically using field-level reconcile; ignore/overwrite peer ack claims. GC only acknowledged items older than the last-32 window, deleting selected list indices from highest to lowest. Never full-document reconcile.

Keep the legacy broadcast channel for legacy status/error/user-response notifications. Typed outbound uses a separately registered per-WebSocket mpsc sender. Flush from the queue head and pop only after that sender accepts the message; absent/closed sender leaves the head queued. Register and flush when a Pi WebSocket connection is established and after each successful ingress transition. Do not claim WebSocket receipt or execution acknowledgement.

- [ ] **Step 3: Verify and review**

```bash
cargo test -p harness test_ingress_ack_projection_and_gc
cargo test -p harness test_ingress_doc_concurrent_append_and_ack_merge
cargo test -p harness test_typed_outbound_queue_retries_without_receiver
cargo test -p harness
rustfmt --edition 2024 --check harness/src/main.rs harness/src/ingress.rs
git diff --check
```

Commit: `feat(harness): reduce and queue typed host ingress`

---

### Task 4: Normalize typed and legacy Pi actions through one dispatcher

**Files:**
- Modify: `.pi/extensions/makepad/types.ts`
- Create: `.pi/extensions/makepad/typed-ingress.ts`
- Create: `.pi/extensions/makepad/tests/typed-ingress.test.ts`
- Modify: `.pi/extensions/makepad/background-agent.ts`
- Modify: `.pi/extensions/makepad/package.json`
- Modify: `makepad-host/tests/fork_notify_smoke.rs`

- [ ] **Step 1: Install without a lockfile and write wrapper REDs**

```bash
npm --prefix .pi/extensions/makepad install --ignore-scripts --no-package-lock
```

Add Rust wrapper selectors in the already existing Makepad Host integration test:

- `test_typed_ingress_normalizer_contract`
- `test_typed_ingress_rejection_contract`
- `test_typed_ingress_source_build_contract`

Each wrapper invokes one exact npm script and fails before the script/test exists. The source-build wrapper owns an RAII cleanup guard for ignored `dist/`, including panic/failure paths. Do not add a fake Cargo package named `node` and do not commit `dist`, `node_modules`, or a package lock.

- [ ] **Step 2: Implement strict types and the pure normalizer**

Add package scripts:

```json
"typecheck": "tsc -p tsconfig.json --noEmit",
"build": "tsc -p tsconfig.json",
"test:typed": "node --experimental-strip-types --test ./tests/typed-ingress.test.ts",
"test:s4b:normalizer": "node --experimental-strip-types --test --test-name-pattern=typed_ingress_normalizer_contract ./tests/typed-ingress.test.ts",
"test:s4b:rejection": "node --experimental-strip-types --test --test-name-pattern=typed_ingress_rejection_contract ./tests/typed-ingress.test.ts",
"test:s4b:source": "npm run typecheck && npm run build && node --experimental-strip-types --test --test-name-pattern=typed_ingress_source_build_contract ./tests/typed-ingress.test.ts"
```

Extend `HarnessMessage` with the complete typed envelope. Implement a dependency-free pure normalizer returning either a normalized action plus source metadata or a stable `{code, field}` refusal. Accept only exact `cfp-lite/0.1`, `interaction.proposed`, `parent_event_id:null`, nonempty correctly typed mandatory fields, a 64-character lowercase hexadecimal intent hash, null or well-shaped claimed actor, and the two exact payload shapes:

- `agent.ask` → `{message:string}`
- `agent.session.init` → `{system_prompt:string}`

Reject missing or extra payload keys. The source principal comes only from `transport_principal_id`. Add one malformed sample for every mandatory envelope field, missing/non-null/wrong-type parent samples, malformed actor shapes, and forged-but-well-shaped actor samples.

Refactor `background-agent.ts` so typed messages and legacy `ai:ask:`/`ai:init:` adapters call one normalized business dispatcher. Session creation, prompt, streaming, and responses live only behind that dispatcher. Pure tests inject a callback and never import model/network code. Preserve existing blank-slate resource loading and legacy hidden-label behavior.

Build ignored `dist/`, prove the emitted route exists, then remove it. Verify Git has no tracked/generated artifact changes.

- [ ] **Step 3: Verify and review**

```bash
npm --prefix .pi/extensions/makepad run typecheck
npm --prefix .pi/extensions/makepad run build
npm --prefix .pi/extensions/makepad run test:typed
rm -rf .pi/extensions/makepad/dist
cargo test -p makepad-host test_typed_ingress_normalizer_contract
cargo test -p makepad-host test_typed_ingress_rejection_contract
cargo test -p makepad-host test_typed_ingress_source_build_contract
git status --short
git diff --check
```

Commit: `feat(pi): normalize typed host interactions`

---

### Task 5: Complete the sole end-to-end smoke and CI contract gate

**Files:**
- Modify: `harness/tests/integration_smoke.rs`
- Modify: `makepad-host/tests/fork_notify_smoke.rs`
- Modify: `.github/workflows/ci.yml`

- [ ] **Step 1: Extend the existing smoke and add the CI RED**

Inside the one existing `smoke_json_ws_launch_clear_debug_streaming`, append a sequence-1 `agent.ask` wire item with a forged admin actor to IngressDoc, then append an exact duplicate. Require one and only one typed WS message with exact full fields, Harness channel principal, canonical 64-character lowercase intent hash, ack cursor 1, and no duplicate outbound. Continue through every existing legacy launch/debug/streaming/clear assertion in the same process/client/repo flow.

Do not create another Harness child, another fixed-port test, or a second JSON/samod connection. Retain the recursive uniqueness audit and run the smoke repeatedly.

Add `test_s4b_ci_contract_gate_is_present` first and record its failure while the S4b commands are absent.

- [ ] **Step 2: Add ordered Node/Rust and S4b CI gates**

Before `cargo test --workspace`, CI must:

```bash
npm --prefix .pi/extensions/makepad install --ignore-scripts --no-package-lock
npm --prefix .pi/extensions/makepad run typecheck
npm --prefix .pi/extensions/makepad run build
npm --prefix .pi/extensions/makepad run test:typed
rm -rf .pi/extensions/makepad/dist
```

This ordering makes the Rust wrapper selectors executable. Keep the existing fixture test and every S1/S2a/S3/S4a parse/lint gate. Add exact independent S4b commands:

```bash
agent-spec parse specs/cfp-lite-s4b-host-ingress-vertical.spec
agent-spec lint specs/cfp-lite-s4b-host-ingress-vertical.spec --min-score 0.7
```

- [ ] **Step 3: Verify and review**

```bash
cargo test -p harness --test integration_smoke smoke_json_ws_launch_clear_debug_streaming -- --nocapture
cargo test -p harness --test integration_smoke smoke_json_ws_launch_clear_debug_streaming -- --nocapture
cargo test -p harness --test integration_smoke smoke_json_ws_launch_clear_debug_streaming -- --nocapture
cargo test -p makepad-host test_s4b_ci_contract_gate_is_present
agent-spec parse specs/cfp-lite-s4b-host-ingress-vertical.spec
agent-spec lint specs/cfp-lite-s4b-host-ingress-vertical.spec --min-score 0.7
git diff --check
```

Commit: `ci: gate S4b host ingress vertical slice`

---

### Task 6: Full lifecycle, regression verification, independent review, and push

**Files:**
- Modify only in-boundary paths if verification finds a real defect.
- Write ignored reports under `.superpowers/sdd/`.

- [ ] **Step 1: Fresh complete verification**

Start from a clean ignored `dist/`, install Node dependencies without a lockfile, and run:

```bash
npm --prefix .pi/extensions/makepad install --ignore-scripts --no-package-lock
npm --prefix .pi/extensions/makepad run typecheck
npm --prefix .pi/extensions/makepad run build
npm --prefix .pi/extensions/makepad run test:cfp
npm --prefix .pi/extensions/makepad run test:typed
rm -rf .pi/extensions/makepad/dist
cargo test --workspace
cargo check --workspace
agent-spec parse specs/cfp-lite-s4b-host-ingress-vertical.spec
agent-spec lint specs/cfp-lite-s4b-host-ingress-vertical.spec --min-score 0.7
rustfmt --edition 2024 --check harness/src/main.rs harness/src/ingress.rs harness/tests/integration_smoke.rs makepad-host/src/main.rs makepad-host/src/app.rs makepad-host/src/ingress.rs makepad-host/tests/fork_notify_smoke.rs
git diff --check
git status --short
```

Confirm manifests, `Cargo.lock`, core/shared production, ignored artifacts, AuthorityStore/RuntimeEventLog/gate/review code, and legacy Pi→Harness protocol remain outside the product diff.

- [ ] **Step 2: Non-empty lifecycle and whole-stage review**

Derive actual S4b product changes from this plan commit to product HEAD. Pass every actual product/test/CI path as a repeatable lifecycle `--change`; exclude only the contract and plan documents. Require 11 authored scenarios plus the synthetic boundary scenario, zero fail/skip/uncertain/pending, and a scenario→selector→path→assertion matrix.

Run explain/stamp on all 11 authored scenarios and an S4b-only boundary guard. The final independent reviewer must directly inspect:

- the single top-level Makepad action capture and sequence-on-commit rule;
- field-isolated Automerge append/ack/GC and concurrent merge evidence;
- S4a terminal rejection ack behavior;
- >16 typed batch handoff without broadcast lag;
- exact canonical intent hash and principal provenance;
- complete Pi refusal matrix and shared dispatcher;
- one fixed-port Harness process with all legacy assertions retained;
- no durability, authentication, gate, execution, or review overclaim.

- [ ] **Step 3: Publish only after PASS**

After fresh controller verification and independent `Spec PASS / Quality PASS / Push YES`, push `docs/cfp-crdt-evolution-plan` to `fork`, verify the remote ref equals local HEAD, and do not merge automatically.
