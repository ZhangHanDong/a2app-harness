# CFP-lite Core S2a Gate/Review Implementation Plan

> **For agent execution:** Use `superpowers:subagent-driven-development` task by task. Every task requires RED → GREEN → REFACTOR evidence, a task report, and an independent read-only review before the next task.

**Goal:** Implement the approved `specs/cfp-lite-core-s2-gate-review.spec` as a deterministic, transport-agnostic gate/review foundation without changing the existing Harness, Host, Pi runtime, or shared `AgentDoc`.

**Architecture:** `ExecutionIntent` is an opaque, self-validating content-bound value. `evaluate_gate` validates authority context and policy before returning Dispatch/Park/Refuse. `ReviewChain` is an immutable-input reducer with ordered history, a single active slot, deterministic proposal sequences, and transactional errors. A versioned JSON fixture is embedded once in core for S2b makepad-dev consumption.

**Toolchain:** Rust stable, edition 2024, serde/serde_json/blake3 only, agent-spec 1.0.0.

**Contract:** `specs/cfp-lite-core-s2-gate-review.spec` — 23 authored scenarios.

**S2a base:** `9edcb0c` (contract commit). The implementation base becomes the plan commit created from this file.

**Known baseline:** `cargo fmt --all -- --check` fails only in five pre-existing S2-forbidden Harness/Host files. Do not format or modify them. S2 must pass `cargo fmt -p cfp-lite-core -- --check`.

---

### Task 1: Opaque ExecutionIntent and error vocabulary

**Files:**
- Create: `cfp-lite-core/src/intent.rs`
- Create: `cfp-lite-core/tests/intent_contract.rs`
- Modify: `cfp-lite-core/src/envelope.rs`
- Modify: `cfp-lite-core/src/lib.rs`

**Interfaces:**
- `ExecutionIntent::try_new(action: impl Into<String>, payload: serde_json::Value) -> Result<Self, ProtocolError>`
- `ExecutionIntent::from_json_str(action: impl Into<String>, payload_json: &str) -> Result<Self, ProtocolError>`
- Read-only getters for action, payload, payload_hash, intent_hash
- `ExecutionIntent::validate_integrity() -> Result<(), ProtocolError>`
- Add `ActionForbidden`, `ReviewNotFound`, `ReviewBindingMismatch`, `InvalidReviewTransition` to `ProtocolErrorCode`

- [ ] **Step 1: Write failing public intent tests**

Add exact selectors:
- `test_execution_intent_hash_is_canonical`
- `test_execution_intent_hash_binds_action_and_payload`
- `test_execution_intent_rejects_invalid_input`

The RED run must execute the exact selector and fail to compile or fail assertions because the API is absent. Record test counts; a zero-test run is invalid evidence.

- [ ] **Step 2: Implement the minimal opaque intent**

Keep all fields private. Compute `payload_hash` from `canonical_json(payload)` and `intent_hash` from canonical JSON containing exactly action and payload_hash. Do not derive an unchecked `Deserialize` implementation.

- [ ] **Step 3: Verify and self-review**

Run each exact selector, then:

```bash
cargo test -p cfp-lite-core --test intent_contract
cargo fmt -p cfp-lite-core -- --check
cargo clippy -p cfp-lite-core --all-targets -- -D warnings
```

Commit: `feat(core): add immutable execution intent`

---

### Task 2: Authoritative pure gate

**Files:**
- Create: `cfp-lite-core/src/gate.rs`
- Create: `cfp-lite-core/tests/gate_contract.rs`
- Modify: `cfp-lite-core/src/lib.rs`
- Modify only for test support: `cfp-lite-core/src/intent.rs`

**Interfaces:**
- `Principal { id: String }`
- `Scope { app_id: String }`
- `ParkDecision { intent, principal, scope }`
- `GateDecision::{Dispatch { intent, permission }, Park(ParkDecision), Refuse { code, action }}`
- `evaluate_gate(...) -> Result<GateDecision, ProtocolError>`

- [ ] **Step 1: Write failing gate tests**

Add exact selectors:
- `test_gate_refuses_unregistered_action`
- `test_gate_parks_registered_action_without_permission`
- `test_gate_dispatches_auto_and_read_only_actions`
- `test_gate_refuses_forbidden_action`
- `test_gate_rejects_empty_principal_or_scope`
- `test_gate_validation_order_and_invalid_manifest`

For the validation-order selector, use a `#[cfg(test)] pub(crate)` corruption helper and a unit test if necessary; do not expose a public unchecked constructor.

- [ ] **Step 2: Implement deterministic validation and decisions**

Validation order is exact: intent integrity, `principal.id`, `scope.app_id`, manifest validation, registry/permission. Invalid structure returns `Err`. UnknownAction and Forbidden are valid policy evaluations represented as Refuse.

- [ ] **Step 3: Verify and self-review**

Run the six exact selectors plus:

```bash
cargo test -p cfp-lite-core --test gate_contract
cargo test -p cfp-lite-core
cargo fmt -p cfp-lite-core -- --check
cargo clippy -p cfp-lite-core --all-targets -- -D warnings
```

Commit: `feat(core): add deterministic capability gate`

---

### Task 3: Transactional ReviewChain core transitions

**Files:**
- Create: `cfp-lite-core/src/review.rs`
- Create: `cfp-lite-core/tests/review_contract.rs`
- Modify: `cfp-lite-core/src/lib.rs`

**Interfaces:**
- `ReviewStatus::{Pending, Approved, Rejected, Deferred, Withdrawn, Expired}`
- Ordered `ReviewRecord` projection with proposal_seq, review_id, intent_hash, principal, scope, intent, status
- `ReviewChain` with records, active_review_id, next_proposal_seq
- `ReviewEvent::{Propose, Approve, Reject, Defer, Withdraw, Expire}`
- Exact `ReviewOutcome` variants from the contract
- `ReviewChain::apply(&self, event) -> Result<(ReviewChain, ReviewOutcome), ProtocolError>`

- [ ] **Step 1: Write failing basic reducer tests**

Add exact selectors:
- `test_review_propose_creates_pending_record`
- `test_review_approve_dispatches_bound_intent`
- `test_review_events_reject_binding_mismatch_transactionally`
- `test_review_reject_is_terminal_without_dispatch`
- `test_review_defer_then_approve`
- `test_review_withdraw_and_expire_are_terminal`

Every failed transition assertion must compare the serialized or structural chain before/after and prove there is no outcome.

- [ ] **Step 2: Implement proposal identity and addressed transitions**

Review IDs use canonical `{ intent_hash, principal_id, scope_app_id, proposal_seq }`. All non-Propose events resolve ID first, then hash, then transition. Approved/Rejected/Withdrawn/Expired clear active; Deferred retains it.

- [ ] **Step 3: Verify and self-review**

Run all six exact selectors and:

```bash
cargo test -p cfp-lite-core --test review_contract
cargo fmt -p cfp-lite-core -- --check
cargo clippy -p cfp-lite-core --all-targets -- -D warnings
```

Commit: `feat(core): add transactional review chain`

---

### Task 4: Full transition matrix, replacement, replay, and tamper defense

**Files:**
- Modify: `cfp-lite-core/src/intent.rs`
- Modify: `cfp-lite-core/src/gate.rs`
- Modify: `cfp-lite-core/src/review.rs`
- Modify: `cfp-lite-core/src/lib.rs`
- Modify: `cfp-lite-core/tests/review_contract.rs`

- [ ] **Step 1: Write failing adversarial tests**

Add exact selectors:
- `test_execution_intent_integrity_is_revalidated`
- `test_review_id_is_stable_for_replay_and_unique_per_proposal`
- `test_review_transition_matrix_is_complete`
- `test_review_proposal_replaces_active_single_slot`
- `test_review_chain_replay_is_deterministic`

The tamper selector must mutate payload, payload_hash, and intent_hash through test-only crate-private support, and prove both gate and Propose reject without output/state change.

- [ ] **Step 2: Complete matrix and replacement semantics**

Cover every Pending/Deferred legal edge and every terminal × non-Propose invalid edge. Both same-intent and different-intent proposals withdraw the prior active record, increment proposal_seq, append a new Pending record, and return `Some(old_review_id)`.

- [ ] **Step 3: Verify and self-review**

Run all five exact selectors and the full core suite. Serialize independent replays and compare bytes.

Commit: `test(core): close review replay and tamper gaps`

---

### Task 5: Versioned aichat fixture, source discipline, and CI

**Files:**
- Create: `cfp-lite-core/fixtures/aichat-gate-v1.json`
- Create: `cfp-lite-core/src/fixtures.rs`
- Create: `cfp-lite-core/tests/aichat_gate_fixture_contract.rs`
- Create: `cfp-lite-core/tests/source_discipline.rs`
- Modify: `cfp-lite-core/src/lib.rs`
- Modify: `.github/workflows/ci.yml`

- [ ] **Step 1: Write failing fixture and discipline tests**

Add exact selectors:
- `test_aichat_gate_fixture_matches_core_outcomes`
- `test_gate_review_sources_exclude_side_effect_apis`

Fixture IDs must be exactly the 14 contract IDs. Execute the 12 core-governed cases. For confirm/deny without pending, validate only their adapter expectation literals. Assert embedded bytes equal the checked-in file and the exposed BLAKE3 constant.

- [ ] **Step 2: Add fixture namespace and CI contract gate**

Expose `fixtures::AICHAT_GATE_V1_JSON` and `fixtures::AICHAT_GATE_V1_BLAKE3`. Update CI to parse/lint both S1 and S2a specs while retaining workspace and TypeScript tests.

- [ ] **Step 3: Verify dependency and source discipline**

Run:

```bash
cargo test -p cfp-lite-core --test aichat_gate_fixture_contract
cargo test -p cfp-lite-core --test source_discipline
cargo test -p cfp-lite-core --test dependency_discipline test_core_dependency_allowlist -- --exact
cargo test --workspace
cargo fmt -p cfp-lite-core -- --check
cargo clippy -p cfp-lite-core --all-targets -- -D warnings
agent-spec parse specs/cfp-lite-core-s2-gate-review.spec
agent-spec lint specs/cfp-lite-core-s2-gate-review.spec --min-score 0.7
```

Commit: `test(core): add shared aichat gate fixture`

---

### Task 6: S2a lifecycle acceptance and handoff to S2b

**Files:**
- Modify only if verification exposes an in-boundary defect.

- [ ] **Step 1: Fresh full verification**

Run workspace tests, direct TypeScript fixture test, focused fmt, core clippy, S1 parse/lint, and S2a parse/lint. Record `agent-spec --version`.

- [ ] **Step 2: Non-empty boundary lifecycle**

Derive actual S2a implementation paths from the implementation-plan commit to final product HEAD. Exclude only plan/spec documentation, assert the expected nonzero file count, and pass every path as repeatable `--change` to:

```bash
agent-spec lifecycle specs/cfp-lite-core-s2-gate-review.spec --code . \
  --change <each-s2a-path> --format json \
  --run-log-dir /private/tmp/a2app-agent-spec-runs
agent-spec guard --spec-dir specs --code . --change <each-s2a-path> --min-score 0.7
agent-spec explain specs/cfp-lite-core-s2-gate-review.spec --code . --format markdown
agent-spec stamp specs/cfp-lite-core-s2-gate-review.spec --code . --dry-run
```

Expected: 23 authored scenarios + 1 synthetic boundary scenario = 24/24 lifecycle; explain/stamp = 23/23; zero failed/skipped/uncertain/pending.

- [ ] **Step 3: Independent S2a final review**

Generate a whole-S2a review package. Require a reviewer to build a 23-scenario spec→code→assertion matrix, inspect fixture semantics instead of trusting IDs, and verify no forbidden runtime changes.

- [ ] **Step 4: Controller push and S2b start**

After fresh controller verification and clean review, push `docs/cfp-crdt-evolution-plan`. Record the exact S2a commit rev. Then create and approve `specs/cfp-lite-core-s2b-aichat-integration.spec` in `/private/tmp/makepad-dev-cfp-lite-s2` before changing aichat source or Cargo dependencies.

Do not mark umbrella S2 complete until S2b passes its own lifecycle, `cargo test -p makepad-example-aichat-agent2app`, duplicate-implementation audit, shared-fixture byte check, independent review, and remote branch push.
