# CFP-lite S4d Authoritative Gate and Execution Ledger Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Route every Host/Pi/legacy/debug executable input through one Harness-owned capability gate and a crash-recoverable execution ledger/outbox while preserving current behavior in default shadow mode and delivering a complete enforce mode.

**Architecture:** `cfp-lite-core` supplies opaque validated execution bindings, a deterministic ledger reducer and hash-only runtime facts. Harness compiles one checked-in capability manifest, normalizes all transports into `CommandIntent`, commits gate plus park/request state atomically in AuthorityStore, and executes only durable FIFO work through a completion-driven runtime. RuntimeDoc and Pi messages are bounded projections; neither can authorize an effect.

**Tech Stack:** Rust 2024, serde/serde_json/blake3, tokio/axum/tungstenite, samod/autosurgeon, TypeScript 5.9/Node WebSocket, agent-spec 3.1.

## Global Constraints

- Work only on branch `docs/cfp-crdt-evolution-plan`; do not merge automatically.
- Contract: `specs/cfp-lite-s4d-capability-execution.spec`; design: `docs/superpowers/specs/2026-07-13-cfp-lite-s4d-capability-execution-design.md`.
- Default `A2APP_CFP_PROFILE` is `shadow`; accepted values are exactly `observe|shadow|enforce`; an enforce watermark cannot be downgraded.
- `harness/capability-manifest-v1.json` is compiled with `include_str!`; no runtime/AppBundle/CRDT override exists.
- Host/Pi/claimed actor fields never supply Principal, permission, profile, manifest hash, execution ID or retry class.
- RuntimeEvent is hash-only; validated outbox snapshots may retain bounded pending payload in WAL.
- Execution identity is deterministic from source event ID plus intent hash; no time, randomness, writer epoch or manifest hash participates.
- Reserved scopes are exact: `runtime.get_doc` uses `runtime`, `harness.exit` uses `harness`, and every other command uses its validated `app_id`; legacy Pi messages without `command_id` use `pi:<connection_epoch>:<sequence>`.
- No Makepad Host production edit, visual UI run, ReviewChain/approval path, CFP Claim/Commitment/AppBundle, Cargo dependency change or old-WAL migration.
- `cfp-lite-core` direct normal dependencies remain exactly `serde`, `serde_json`, `blake3` and core remains free of I/O/runtime/clock/entropy APIs.
- Keep the sole fixed-port tokio integration test and the sole Harness child-spawn helper; children are sequential and unconditionally reaped.

---

### Task 1: Validated execution bindings, snapshots, IDs and pure ledger reducer

**Files:**
- Create: `cfp-lite-core/src/execution.rs`
- Create: `cfp-lite-core/tests/execution_contract.rs`
- Modify: `cfp-lite-core/src/intent.rs`
- Modify: `cfp-lite-core/src/lib.rs`
- Modify: `cfp-lite-core/src/event.rs` (remove the S4c placeholder execution structs only)
- Modify: `cfp-lite-core/tests/source_discipline.rs`
- Modify: `cfp-lite-core/tests/dependency_discipline.rs`

**Interfaces:**
- Consumes: existing `ExecutionIntent`, `Principal`, `Scope`, `PermissionLevel`, `canonical_json`, `ProtocolError`.
- Produces:

```rust
pub const EXECUTION_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionIntentSnapshotV1 {
    pub schema_version: u32,
    pub action: String,
    pub payload: serde_json::Value,
    pub payload_hash: String,
    pub intent_hash: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum GateProfile { Observe, Shadow, Enforce }

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum PolicyDecision { ReadOnly, AutoExecutable, Park, RefuseUnknown, RefuseForbidden }

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum EffectiveDecision { Query, Dispatch, CompatibilityDispatch, Park, Refuse }

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RetryClass { ReplaySafe, AmbiguousExternalEffect }

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ExecutorKind { RuntimeQuery, RuntimeMutation, PiAgent, InteractiveDebug, Control }

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ExecutionState { Requested, DispatchStarted, ResultObserved, Failed, ReconcileRequired }

pub struct GateBindingV1 {
    source_event_id: String,
    intent: ExecutionIntent,
    principal: Principal,
    scope: Scope,
    manifest_hash: String,
    profile: GateProfile,
    permission: Option<PermissionLevel>,
    policy_decision: PolicyDecision,
    effective_decision: EffectiveDecision,
    enforced: bool,
    compatibility_override: bool,
    executor_kind: Option<ExecutorKind>,
    retry_class: Option<RetryClass>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GateBindingSnapshotV1 {
    pub schema_version: u32,
    pub source_event_id: String,
    pub intent: ExecutionIntentSnapshotV1,
    pub principal_id: String,
    pub scope_app_id: String,
    pub manifest_hash: String,
    pub profile: GateProfile,
    pub permission: Option<PermissionLevel>,
    pub policy_decision: PolicyDecision,
    pub effective_decision: EffectiveDecision,
    pub enforced: bool,
    pub compatibility_override: bool,
    pub executor_kind: Option<ExecutorKind>,
    pub retry_class: Option<RetryClass>,
}

pub struct ExecutionLedgerEntry {
    execution_id: String,
    source_event_id: String,
    intent_hash: String,
    state: ExecutionState,
    executor_kind: ExecutorKind,
    retry_class: RetryClass,
    result_ref: Option<String>,
    code: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionLedgerEntrySnapshotV1 {
    pub schema_version: u32,
    pub execution_id: String,
    pub source_event_id: String,
    pub intent_hash: String,
    pub state: ExecutionState,
    pub executor_kind: ExecutorKind,
    pub retry_class: RetryClass,
    pub result_ref: Option<String>,
    pub code: Option<String>,
}

pub struct ExecutionOutboxItem {
    execution_id: String,
    binding: GateBindingV1,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionOutboxItemSnapshotV1 {
    pub schema_version: u32,
    pub execution_id: String,
    pub binding: GateBindingSnapshotV1,
}

pub fn stable_execution_id(source_event_id: &str, intent_hash: &str)
    -> Result<String, ExecutionError>;

pub struct ExecutionBook {
    ledger: BTreeMap<String, ExecutionLedgerEntry>,
    outbox: Vec<ExecutionOutboxItem>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionBookSnapshotV1 {
    pub schema_version: u32,
    pub ledger: Vec<ExecutionLedgerEntrySnapshotV1>,
    pub outbox: Vec<ExecutionOutboxItemSnapshotV1>,
}
pub enum ExecutionTransition {
    Request { binding: GateBindingV1 },
    DispatchStarted { execution_id: String },
    ResultObserved { execution_id: String, result_ref: Option<String> },
    Failed { execution_id: String, code: String },
    ReconcileRequired { execution_id: String, code: String },
}

impl ExecutionBook {
    pub fn apply(&self, transition: ExecutionTransition)
        -> Result<(Self, ExecutionOutcome), ExecutionError>;
    pub fn to_snapshot(&self) -> ExecutionBookSnapshotV1;
    pub fn try_from_snapshot(snapshot: ExecutionBookSnapshotV1)
        -> Result<Self, ExecutionError>;
}
```

- `ExecutionIntent` additionally produces and validates `ExecutionIntentSnapshotV1`; public deserialization is accepted only on the DTO and always followed by `try_from_snapshot`.

- [ ] **Step 1: Write the contract test before adding execution APIs**

Add `test_execution_binding_snapshot_and_stable_identity` and `test_execution_reducer_is_transactional_and_fail_closed`. The first constructs exact bindings, verifies the domain-separated ID and table-drives corruptions. The second enumerates every legal and illegal state edge and compares pre/post canonical bytes on failure.

```rust
let id = stable_execution_id(source_id, intent.intent_hash()).unwrap();
assert_eq!(id, expected_execution_id);
assert_eq!(id, stable_execution_id(source_id, intent.intent_hash()).unwrap());
assert_ne!(id, stable_execution_id("source-2", intent.intent_hash()).unwrap());

let before = canonical_bytes(&book);
let err = book.apply(ExecutionTransition::ResultObserved {
    execution_id: "unknown".into(),
    result_ref: None,
}).unwrap_err();
assert_eq!(err.field(), Some("execution_id"));
assert_eq!(canonical_bytes(&book), before);
```

- [ ] **Step 2: Run the new tests and confirm RED**

Run:

```bash
cargo test -p cfp-lite-core test_execution_binding_snapshot_and_stable_identity -- --nocapture
cargo test -p cfp-lite-core test_execution_reducer_is_transactional_and_fail_closed -- --nocapture
```

Expected: compile failure because `execution` APIs do not exist.

- [ ] **Step 3: Implement opaque values, versioned restore and reducer**

Use private fields for runtime values. Validate schema, bounded strings, 64-lower-hex hashes, intent integrity, `permission ↔ policy decision`, profile/enforced/override consistency, executor/retry pairing, stable ID and FIFO/ledger cross-links on every constructor and restore. Clone the book before applying; install only on a fully valid outcome.

The ID preimage is canonical JSON with these exact keys and values:

```rust
serde_json::json!({
    "domain": "cfp-lite/execution-id/v1",
    "intent_hash": intent_hash,
    "source_event_id": source_event_id,
})
```

- [ ] **Step 4: Prove core discipline and the complete package**

Run:

```bash
cargo test -p cfp-lite-core test_execution_ -- --nocapture
cargo test -p cfp-lite-core
cargo check -p cfp-lite-core
rustfmt --edition 2024 --check cfp-lite-core/src/execution.rs cfp-lite-core/src/intent.rs cfp-lite-core/src/lib.rs cfp-lite-core/tests/execution_contract.rs
git diff --check
```

Expected: all PASS; dependency/source audit still reports the exact three normal dependencies and no side-effect APIs.

- [ ] **Step 5: Commit Task 1**

```bash
git add cfp-lite-core/src/execution.rs cfp-lite-core/src/intent.rs cfp-lite-core/src/lib.rs cfp-lite-core/src/event.rs cfp-lite-core/tests/execution_contract.rs cfp-lite-core/tests/source_discipline.rs cfp-lite-core/tests/dependency_discipline.rs
git commit -m "feat(core): add validated execution ledger reducer"
```

---

### Task 2: Hash-only capability/execution RuntimeEvents and deterministic projection

**Files:**
- Modify: `cfp-lite-core/src/event.rs`
- Modify: `cfp-lite-core/tests/runtime_event_contract.rs`
- Modify: `cfp-lite-core/tests/source_discipline.rs`

**Interfaces:**
- Consumes: Task 1 `GateBindingV1`, execution states and stable IDs.
- Produces versioned `RuntimeEventBodyV2` variants and a projection that can rebuild gate/execution status without payload bytes:

```rust
pub enum RuntimeEventBodyV2 {
    InteractionProposed(InteractionProposedV1),
    InteractionRejected(InteractionRejectedV1),
    CommandReceived(CommandReceivedV1),
    CapabilityEvaluated(CapabilityEvaluatedV1),
    ExecutionRequested(ExecutionFactV1),
    ExecutionDispatchStarted(ExecutionFactV1),
    ExecutionResultObserved(ExecutionResultFactV1),
    ExecutionFailed(ExecutionResultFactV1),
    ExecutionReconcileRequired(ExecutionResultFactV1),
}

pub struct RuntimeGateProjection {
    pub source_event_id: String,
    pub action: String,
    pub intent_hash: String,
    pub principal_id: String,
    pub scope_app_id: String,
    pub manifest_hash: String,
    pub profile: GateProfile,
    pub policy_decision: PolicyDecision,
    pub effective_decision: EffectiveDecision,
    pub enforced: bool,
    pub compatibility_override: bool,
}

pub struct RuntimeExecutionProjection {
    pub execution_id: String,
    pub source_event_id: String,
    pub intent_hash: String,
    pub state: ExecutionState,
    pub retry_class: RetryClass,
    pub result_ref: Option<String>,
    pub code: Option<String>,
}
```

- Bump `RUNTIME_EVENT_SCHEMA_VERSION`, `RUNTIME_PROJECTION_SCHEMA_VERSION` and `RUNTIME_REDUCER_VERSION` to 2. Old S4c persistence is rejected explicitly.

- [ ] **Step 1: Add one full-chain failing test and adversarial matrix**

Create `test_capability_execution_events_rebuild_projection_and_redact_payloads`. Build this exact order:

```text
CommandReceived → CapabilityEvaluated → ExecutionRequested
→ ExecutionDispatchStarted → ExecutionResultObserved
```

Add sibling branches for shadow compatibility override, enforce Park, Refuse and ReconcileRequired. Corrupt event ID, log sequence, parent, source ID, execution ID, intent hash and state order one at a time. Serialize the complete history and assert secret fixtures are absent.

- [ ] **Step 2: Run the selector and confirm RED**

```bash
cargo test -p cfp-lite-core test_capability_execution_events_rebuild_projection_and_redact_payloads -- --nocapture
```

Expected: compile failure for missing V2 bodies/projection.

- [ ] **Step 3: Implement constructors, validation and projection reducer**

Each constructor accepts a validated binding or ledger outcome and copies only bounded identities/hashes. Parent validation must accept only an earlier committed event or an earlier event in the same batch. Projection state edges reuse the Task 1 transition rules instead of defining a looser duplicate state machine.

The canonical projection hash covers ordered source IDs, gate projections, execution projections, schema/reducer version and head log sequence using BTree collections.

- [ ] **Step 4: Run event and package regressions**

```bash
cargo test -p cfp-lite-core test_capability_execution_events_rebuild_projection_and_redact_payloads -- --nocapture
cargo test -p cfp-lite-core test_runtime_event_reducer_rebuilds_projection_and_fails_closed -- --nocapture
cargo test -p cfp-lite-core
rustfmt --edition 2024 --check cfp-lite-core/src/event.rs cfp-lite-core/tests/runtime_event_contract.rs cfp-lite-core/tests/source_discipline.rs
git diff --check
```

Expected: V1 interaction behavior remains semantically identical under the V2 envelope; all PASS.

- [ ] **Step 5: Commit Task 2**

```bash
git add cfp-lite-core/src/event.rs cfp-lite-core/tests/runtime_event_contract.rs cfp-lite-core/tests/source_discipline.rs
git commit -m "feat(core): project capability execution events"
```

---

### Task 3: Compiled Harness manifest, strict profiles, action schemas and GateCoordinator planner

**Files:**
- Create: `harness/capability-manifest-v1.json`
- Create: `harness/src/capability.rs`
- Modify: `harness/src/main.rs` (module declaration and startup-order test only)

**Interfaces:**
- Consumes: core `evaluate_gate`, Task 1 bindings/IDs and existing wire structs.
- Produces:

```rust
pub(crate) const BUILTIN_MANIFEST_JSON: &str = include_str!("../capability-manifest-v1.json");

pub(crate) struct CapabilityRuntime {
    profile: GateProfile,
    manifest_hash: String,
    registry: ActionRegistry,
    actions: BTreeMap<String, HarnessActionSpec>,
}

pub(crate) struct CommandIntent {
    pub source_event_id: String,
    pub app_id: String,
    pub principal: Principal,
    pub intent: ExecutionIntent,
}

pub(crate) enum GatePlan {
    ObserveCompatibility { binding: GateBindingV1 },
    Persist { binding: GateBindingV1, disposition: GateDisposition },
    RejectBeforeAuthority { code: ProtocolErrorCode, field: Option<String> },
}

impl CapabilityRuntime {
    pub(crate) fn from_env_and_builtin() -> Result<Self, CapabilityError>;
    pub(crate) fn from_parts(profile: &str, manifest_json: &str)
        -> Result<Self, CapabilityError>;
    pub(crate) fn plan(&self, command: CommandIntent) -> Result<GatePlan, CapabilityError>;
}
```

- The Harness manifest schema contains `permission`, `payload_schema`, `max_payload_bytes`, `principal_classes`, `scope`, `executor_kind`, `retry_class`. Its canonical hash covers the entire object.
- Use exact action entries from the contract. Add explicitly Forbidden `fs.write`, `fs.delete`, `process.spawn`, `process.kill` so dangerous known actions differ from unknown actions.

- [ ] **Step 1: Write the manifest/profile contract test**

Add `test_builtin_capability_manifest_and_profile_contract` in `capability.rs`. Assert every exact action tuple, the fixed canonical hash, profile parse table, field uniqueness and schema bounds. Exercise the pure startup configuration constructor with invalid profile/manifest and a recording factory that proves it returns before any repo/listener/Host callback. Task 8 extends this same selector with the real `background_main` order after production wiring exists.

Also test action payload matrices: exact keys, wrong types, extra keys, UTF-8 byte boundaries, principal classes and app scope. Errors assert code/field and absence of raw values.

- [ ] **Step 2: Confirm RED**

```bash
cargo test -p harness test_builtin_capability_manifest_and_profile_contract -- --nocapture
```

Expected: compile failure because the module/manifest do not exist.

- [ ] **Step 3: Implement strict manifest/profile parsing and pure planning**

Deserialize with duplicate-field rejection (reuse the unique JSON visitor pattern from core fixtures or implement a focused seed). Reject unknown manifest/action-rule fields. Validate the manifest before calculating the hash. Map core gate decisions to policy/effective decisions exactly:

```rust
match (profile, decision) {
    (Observe, decision) => ObserveCompatibility { binding: bind(decision, false, true)? },
    (Shadow, decision) => Persist {
        binding: bind(decision, false, matches!(decision, Park | Refuse { .. }))?,
        disposition: DispatchCompatibility,
    },
    (Enforce, Dispatch { permission: ReadOnly, .. }) => Persist { disposition: Query, .. },
    (Enforce, Dispatch { permission: AutoExecutable, .. }) => Persist { disposition: Dispatch, .. },
    (Enforce, Park(_)) => Persist { disposition: Park, .. },
    (Enforce, Refuse { .. }) => Persist { disposition: Refuse, .. },
}
```

No method in this module mutates RuntimeDoc, sends WebSocket frames or opens AuthorityStore.

- [ ] **Step 4: Run focused and package checks**

```bash
cargo test -p harness test_builtin_capability_manifest_and_profile_contract -- --nocapture
cargo test -p harness capability -- --nocapture
cargo check -p harness
rustfmt --edition 2024 --check harness/src/capability.rs harness/src/main.rs
git diff --check
```

Expected: all PASS; no runtime wiring changed.

- [ ] **Step 5: Commit Task 3**

```bash
git add harness/capability-manifest-v1.json harness/src/capability.rs harness/src/main.rs
git commit -m "feat(harness): define compiled capability policy"
```

---

### Task 4: AuthorityStore V2 atomic gate, park, ledger and execution-outbox commits

**Files:**
- Modify: `harness/src/authority_store.rs`
- Modify: `harness/src/ingress.rs` (test adapters only; production wiring waits for Task 8)
- Modify: `harness/src/main.rs` (store/open assertions only)

**Interfaces:**
- Consumes: Task 2 RuntimeEvent constructors; Task 3 `GatePlan`.
- Produces:

```rust
pub(crate) struct PolicyActivation {
    pub profile: GateProfile,
    pub manifest_hash: String,
}

pub(crate) struct GatedIngressCommit {
    pub outcomes: Vec<IngressOutcome>,
    pub appended_events: Vec<RuntimeEvent>,
    pub execution_ids: Vec<String>,
}

impl AuthorityStore {
    pub(crate) fn activate_policy(
        &mut self,
        fence: &WriterFence,
        activation: PolicyActivation,
        regate: impl Fn(&GateBindingV1) -> Result<GatePlan, AuthorityStoreError>,
    ) -> Result<&AuthorityState, AuthorityStoreError>;

    pub(crate) fn commit_gated_ingress(
        &mut self,
        fence: &WriterFence,
        principal: Principal,
        raw: RawIngressItem,
        plan: impl Fn(&AcceptedIngress) -> Result<GatePlan, AuthorityStoreError>,
    ) -> Result<GatedIngressCommit, AuthorityStoreError>;

    pub(crate) fn commit_gated_command(
        &mut self,
        fence: &WriterFence,
        command: CommandIntent,
        plan: GatePlan,
    ) -> Result<String, AuthorityStoreError>;

    pub(crate) fn commit_execution_transition(
        &mut self,
        fence: &WriterFence,
        transition: ExecutionTransition,
    ) -> Result<&AuthorityState, AuthorityStoreError>;
}
```

- `AuthorityState` V2 contains policy watermark/current manifest, ordered parked bindings and Task 1 `ExecutionBook`. `AuthorityCommitV2` stores their validated snapshot/ops plus V2 projection.
- The existing Pi delivery outbox gains optional execution/source binding and can only be enqueued by an execution transition, never directly by accepted ingress.

- [ ] **Step 1: Add atomic gated-ingress and watermark/regate tests**

Write `test_gated_ingress_commit_is_atomic_and_shadow_compatible` and `test_policy_activation_watermark_and_manifest_regate`. Reuse the S4c injected writer/sync failures. Parse WAL frames in the test and assert the exact operation sets per generation.

Include these negative cases:

```text
old S4c schema/reducer → UnsupportedVersion
shadow store → enforce activation → success
enforce store → shadow/observe activation → ProfileDowngrade, zero bytes
park old hash → same Park / Auto / Forbidden under new hash
terminal execution under new hash → unchanged
```

- [ ] **Step 2: Confirm both selectors fail before store changes**

```bash
cargo test -p harness test_gated_ingress_commit_is_atomic_and_shadow_compatible -- --nocapture
cargo test -p harness test_policy_activation_watermark_and_manifest_regate -- --nocapture
```

Expected: compile failure for missing V2 APIs.

- [ ] **Step 3: Upgrade snapshot/WAL validation before adding writers**

Bump Authority schema/reducer constants. Replace S4c placeholder execution operations with validated snapshots/ops. Recovery must reconstruct Task 1 `ExecutionBook`, RuntimeProjection and parked indexes from genesis/snapshot plus frames; never trust serialized projection or ledger indexes without recomputation.

Open an old schema store with a stable `UnsupportedVersion` code. Do not truncate, rewrite or migrate its bytes.

- [ ] **Step 4: Implement activation, gated ingress/command and transition commits**

Build the complete candidate in memory, validate every event/reducer/ledger/outbox cross-link, then append one existing two-phase frame. Only marker sync success installs memory state. Preserve S4c pre-marker/indeterminate poisoning rules.

For `commit_gated_ingress`, call the gate planner for each newly terminal Accepted item in producer order before encoding the candidate. Rejected terminals add only interaction rejection and ack. Remove the unconditional S4c `encode_pi_delivery` call; invoke it only when the GatePlan creates a compatibility/Pi execution.

- [ ] **Step 5: Run all AuthorityStore regressions**

```bash
cargo test -p harness authority_store -- --nocapture
cargo test -p harness test_gated_ingress_commit_is_atomic_and_shadow_compatible -- --nocapture
cargo test -p harness test_policy_activation_watermark_and_manifest_regate -- --nocapture
cargo check -p harness
rustfmt --edition 2024 --check harness/src/authority_store.rs harness/src/ingress.rs harness/src/main.rs
git diff --check
```

Expected: S4c corruption/lock/outbox tests remain PASS under V2 fixtures; new tests PASS.

- [ ] **Step 6: Commit Task 4**

```bash
git add harness/src/authority_store.rs harness/src/ingress.rs harness/src/main.rs
git commit -m "feat(harness): atomically persist capability decisions"
```

---

### Task 5: Bounded untrusted RuntimeDoc gate/execution projection

**Files:**
- Modify: `shared/src/lib.rs`
- Create: `shared/tests/execution_projection_contract.rs`
- Modify: `shared/tests/authority_head_contract.rs`
- Modify: `shared/tests/ingress_doc_contract.rs` (AgentDoc compatibility fixture default for the new projection field only)
- Modify: `harness/src/main.rs` (projection helper and test only)

**Interfaces:**
- Consumes: AuthorityState V2 deterministic gate/execution projection.
- Produces:

```rust
#[derive(Clone, Debug, Eq, PartialEq, Reconcile, Hydrate, Serialize, Deserialize)]
pub struct GateExecutionView {
    pub source_event_id: String,
    pub execution_id: Option<String>,
    pub action: String,
    pub effective_decision: String,
    pub state: String,
    pub manifest_hash: String,
    pub retry_class: Option<String>,
    pub code: Option<String>,
    pub result_ref: Option<String>,
}

// AgentDoc field
pub gate_execution_views: Vec<GateExecutionView>, // maximum 64 from Harness projection
```

```rust
fn project_gate_execution_views(
    document: &DocHandle,
    store: &AuthorityStore,
) -> Result<(), ProjectionError>;
```

- [ ] **Step 1: Write round-trip/boundary and rebuild tests**

Add `test_gate_execution_projection_round_trip_and_boundary`. Reconcile/hydrate a 64-entry view, preserve all legacy/AuthorityHead fields, then scan shared source for forbidden payload/binding/outbox/credential fields or conversion APIs.

In Harness tests create 70 authority facts, forge/clear the document, call the real projection helper, and assert the exact latest 64 store-derived entries. Inject projection failure and assert AuthorityStore bytes/generation remain unchanged.

- [ ] **Step 2: Confirm RED**

```bash
cargo test -p shared test_gate_execution_projection_round_trip_and_boundary -- --nocapture
cargo test -p harness test_gate_execution_projection_round_trip_and_boundary -- --nocapture
```

Expected: compile failure for missing schema/helper.

- [ ] **Step 3: Implement field-scoped projection**

Use `reconcile_prop` only for `gate_execution_views`; do not hydrate/reconcile the full AgentDoc. Build views from AuthorityStore projection, truncate by authoritative order to the latest 64, and overwrite any CRDT value. No RuntimeDoc value is read into a policy decision.

- [ ] **Step 4: Run shared/Harness regressions**

```bash
cargo test -p shared
cargo test -p harness test_gate_execution_projection_round_trip_and_boundary -- --nocapture
cargo check --workspace
rustfmt --edition 2024 --check shared/src/lib.rs shared/tests/execution_projection_contract.rs shared/tests/authority_head_contract.rs shared/tests/ingress_doc_contract.rs harness/src/main.rs
git diff --check
```

Expected: all PASS; legacy AgentDoc defaults/round trips remain unchanged except the empty new projection.

- [ ] **Step 5: Commit Task 5**

```bash
git add shared/src/lib.rs shared/tests/execution_projection_contract.rs shared/tests/authority_head_contract.rs shared/tests/ingress_doc_contract.rs harness/src/main.rs
git commit -m "feat(shared): project gate execution status"
```

---

### Task 6: Pi stable command identity and typed execution correlation

**Files:**
- Modify: `.pi/extensions/makepad/doc-bridge.ts`
- Modify: `.pi/extensions/makepad/types.ts`
- Modify: `.pi/extensions/makepad/typed-ingress.ts`
- Modify: `.pi/extensions/makepad/background-agent.ts`
- Modify: `.pi/extensions/makepad/tests/typed-ingress.test.ts`
- Create: `.pi/extensions/makepad/tests/capability-execution.test.ts`
- Modify: `.pi/extensions/makepad/package.json`
- Modify: `makepad-host/tests/fork_notify_smoke.rs` (Node build/test wrapper only)

**Interfaces:**
- Consumes: existing `sendToHarness` call sites and typed `InteractionProposedMessage.event_id`.
- Produces:

```ts
export type GateStatusMessage = {
  type: "gate_status";
  source_event_id: string;
  execution_id: string | null;
  action: string;
  decision: "query" | "dispatch" | "compatibility_dispatch" | "park" | "refuse";
  code: string | null;
};

export type ExecutionStatusMessage = {
  type: "execution_status";
  source_event_id: string;
  execution_id: string;
  state: "requested" | "dispatch_started" | "result_observed" | "failed" | "reconcile_required";
  code: string | null;
};

export function prepareHarnessMessage(
  msg: Record<string, unknown>,
  idFactory?: () => string,
): Record<string, unknown>;
```

- `prepareHarnessMessage` uses a `WeakMap<object,string>` so resending the same non-delta object reuses one `command_id`; a newly created command gets a new ID. Delta objects do not receive command IDs.
- `NormalizedAutoAction.source` always exposes a source event ID: typed uses the event ID; legacy accepts the Harness-supplied source ID. Background agent includes it on every typed delta/final/error response.

- [ ] **Step 1: Write Node RED tests for identity, exact keys and correlation**

Create table tests for:

```ts
const msg = { type: "launch", app_id: "app", splash_body: "Label{text:\"ok\"}" };
assert.equal(prepareHarnessMessage(msg, () => "cmd-1").command_id, "cmd-1");
assert.equal(prepareHarnessMessage(msg, () => "cmd-2").command_id, "cmd-1");
assert.equal(Object.hasOwn(prepareHarnessMessage({ type: "send_streaming_delta", source_event_id: "src", app_id: "app", delta: "x" }), "command_id"), false);
```

Test typed/legacy source propagation, 65536/65537-byte delta, mismatched app/source, final-after-terminal and unknown keys. Test `gate_status`/`execution_status` exact shapes. Unsupported or payload-invalid typed PiAgent proposals with safe app/source correlation must emit exactly one redacted `PiActionRejected`; malformed correlation emits none.

- [ ] **Step 2: Run Node selectors and confirm RED**

```bash
npm --prefix .pi/extensions/makepad run typecheck
node --experimental-strip-types --test .pi/extensions/makepad/tests/capability-execution.test.ts
```

Expected: compile/test failure for missing APIs/types.

- [ ] **Step 3: Implement preparation and correlation without touching tools/index**

Prepare the message inside `sendToHarness` before `JSON.stringify`; do not modify caller objects. Use `crypto.randomUUID()` as the default ID factory; the ID is transport identity only and never an AuthorityStore-generated execution ID.

Extend `typed-ingress.ts` exact-key sets and `NormalizedAutoAction.source`. Pass the source through `dispatchNormalizedAutoAction`; every delta/end/error message generated from a typed action includes `source_event_id`. Legacy auto messages use the Harness source ID rather than inventing authority. Route unsupported typed actions to the bounded refusal callback rather than silently dropping them after Harness has committed `DispatchStarted`.

- [ ] **Step 4: Build and run all Node tests**

```bash
npm --prefix .pi/extensions/makepad run typecheck
npm --prefix .pi/extensions/makepad run build
npm --prefix .pi/extensions/makepad run test:cfp
npm --prefix .pi/extensions/makepad run test:typed
npm --prefix .pi/extensions/makepad run test:s4d
cargo test -p makepad-host test_s4d_pi_command_identity_and_correlation_contract -- --nocapture
rm -rf .pi/extensions/makepad/dist
git diff --check
```

Expected: all PASS; source/build wrapper proves compiled behavior; `tools.ts` and `index.ts` have no diff.

- [ ] **Step 5: Commit Task 6**

```bash
git add .pi/extensions/makepad/doc-bridge.ts .pi/extensions/makepad/types.ts .pi/extensions/makepad/typed-ingress.ts .pi/extensions/makepad/background-agent.ts .pi/extensions/makepad/tests/typed-ingress.test.ts .pi/extensions/makepad/tests/capability-execution.test.ts .pi/extensions/makepad/package.json makepad-host/tests/fork_notify_smoke.rs
git commit -m "feat(pi): correlate capability executions"
```

---

### Task 7: Durable execution runtime, FIFO completion and restart classification

**Files:**
- Create: `harness/src/execution.rs`
- Modify: `harness/src/authority_store.rs`
- Modify: `harness/src/main.rs` (module declaration/test harness only)

**Interfaces:**
- Consumes: AuthorityStore V2 execution book/outbox and transition commit APIs.
- Produces:

```rust
pub(crate) enum ExecutionWork {
    Query { execution_id: String, binding: GateBindingSnapshotV1 },
    Effect { execution_id: String, binding: GateBindingSnapshotV1 },
    Control { execution_id: String, binding: GateBindingSnapshotV1 },
}

pub(crate) struct ExecutionCompletion {
    pub execution_id: String,
    pub epoch: u64,
    pub result: Result<Option<String>, ExecutionFailure>,
}

pub(crate) struct ExecutionRuntime {
    sender: Option<mpsc::UnboundedSender<ExecutionWork>>,
    connection_epoch: u64,
    in_flight: Option<(String, u64)>,
}

impl ExecutionRuntime {
    pub(crate) fn recover(store: &mut AuthorityStore) -> Result<Self, ExecutionRuntimeError>;
    pub(crate) fn flush(&mut self, store: &mut AuthorityStore) -> Result<(), ExecutionRuntimeError>;
    pub(crate) fn complete(&mut self, store: &mut AuthorityStore, completion: ExecutionCompletion)
        -> Result<(), ExecutionRuntimeError>;
}
```

- `recover` turns an Ambiguous `DispatchStarted` without terminal result into `ReconcileRequired`; ReplaySafe remains retryable with the same ID. It runs before listeners.

- [ ] **Step 1: Write the FIFO/completion/recovery contract test**

Add `test_execution_outbox_completion_and_fifo_contract` with no sender, closed sender, pending completion, stale epoch, matching success/failure, drop/reopen and mixed retry classes. Capture the AuthorityStore trace and assert `DispatchStarted` marker sync precedes executor work enqueue.

- [ ] **Step 2: Confirm RED**

```bash
cargo test -p harness test_execution_outbox_completion_and_fifo_contract -- --nocapture
```

Expected: compile failure for missing runtime.

- [ ] **Step 3: Implement completion-driven runtime**

Never hold BridgeState/AuthorityStore mutexes across mpsc send, completion wait or retry sleep. The synchronous state machine performs one short store transition per call. Use `(execution_id, epoch)` to reject stale completion. A send failure clears ephemeral in-flight but leaves durable state according to whether DispatchStarted committed.

For a newly Requested head, commit DispatchStarted first, then enqueue. For ReplaySafe recovered DispatchStarted, enqueue with the same ID. For Ambiguous recovered DispatchStarted, commit ReconcileRequired and remove it from automatic work without calling the executor.

- [ ] **Step 4: Run runtime and store regressions**

```bash
cargo test -p harness test_execution_outbox_completion_and_fifo_contract -- --nocapture
cargo test -p harness authority_store -- --nocapture
cargo test -p harness --lib
cargo check -p harness
rustfmt --edition 2024 --check harness/src/execution.rs harness/src/authority_store.rs harness/src/main.rs
git diff --check
```

Expected: all PASS; S4c Pi outbox completion semantics remain distinct and green.

- [ ] **Step 5: Commit Task 7**

```bash
git add harness/src/execution.rs harness/src/authority_store.rs harness/src/main.rs
git commit -m "feat(harness): recover durable execution outbox"
```

---

### Task 8: Wire every production adapter through GateCoordinator and durable executors

**Files:**
- Modify: `harness/src/main.rs`
- Modify: `harness/src/ingress.rs`
- Modify: `harness/src/capability.rs`
- Modify: `harness/src/execution.rs`
- Modify: `harness/src/authority_store.rs`
- Modify: `makepad-host/tests/fork_notify_smoke.rs` (authority/source audit only)

**Interfaces:**
- Consumes: all Tasks 1–7 interfaces.
- Produces one runtime path:

```rust
fn accept_command(
    bridge: &mut BridgeState,
    command: CommandIntent,
) -> Result<CommandAdmission, RuntimeError>;

fn execute_work(
    bridge: Arc<Mutex<BridgeState>>,
    work: ExecutionWork,
) -> impl Future<Output = ExecutionCompletion>;

fn schedule_execution(bridge: Arc<Mutex<BridgeState>>);
```

- Extract current direct mutation code into executor functions: `execute_launch`, `execute_clear`, `execute_get_doc`, `execute_debug`, `execute_pi_response`, `execute_streaming_end`, `execute_exit`, `execute_pi_agent_delivery`. Match arms only parse/bind/submit.

- [ ] **Step 1: Add source-graph and enforce reachability tests before rewiring**

Write `test_command_adapters_share_one_gate_coordinator` and `test_enforce_permissions_cannot_dispatch_parked_or_refused_actions`. Enumerate `PiToHarnessMsg` variants and debug subcommands from source, call real adapters with counting executors, and scan for direct RuntimeDoc/Pi/process-control calls outside executor functions.

Add the initial `test_s4d_authority_boundary_and_ci_gates` source/manifests audit in `makepad-host/tests/fork_notify_smoke.rs`: at this task it proves Harness-only authority/profile/dispatcher reachability, unchanged Host production, Pi correlation-only access and unchanged dependency manifests. Task 9 extends the same selector with final CI command assertions.

The enforce test submits ReadOnly, Auto, Park, Forbidden, unknown, malformed, forged principal/profile/manifest/execution/approved fields from Host, Pi and legacy paths. Assert exact event/park/ledger/outbox/executor counters.

- [ ] **Step 2: Confirm RED on both selectors**

```bash
cargo test -p harness test_command_adapters_share_one_gate_coordinator -- --nocapture
cargo test -p harness test_enforce_permissions_cannot_dispatch_parked_or_refused_actions -- --nocapture
```

Expected: tests fail because current Pi/legacy handlers mutate/forward directly.

- [ ] **Step 3: Activate policy and recover execution before external visibility**

In `background_main`, keep this exact order:

```text
AuthorityStore::open_from_env
CapabilityRuntime::from_env_and_builtin
AuthorityStore::activate_policy (including parked re-gate)
ExecutionRuntime::recover
samod repo/doc creation
RuntimeDoc projections
listener binds
Host spawn
```

Invalid profile/manifest/downgrade/recovery errors return from main and produce nonzero exit. Strip `A2APP_CFP_PROFILE`, execution failpoints and test-effect env from Host child.

Extend `test_builtin_capability_manifest_and_profile_contract` to source-audit these real statements in this order and to reject a synthetic ordering where listener/spawn text precedes activation/recovery.

- [ ] **Step 4: Wire Host and legacy agent paths**

Replace `IngressRuntime::consume_next` production commit with `commit_gated_ingress`. Accepted Host `agent.ask/session.init` only reaches Pi if the effective decision produces execution work. Shadow compatibility must serialize the exact S4b `interaction.proposed` body. If an accepted core item fails capability validation, append a redacted `InteractionRejected` and ack it in the same candidate, then continue later sorted items; do not return a retryable whole-batch error.

For RuntimeDoc `user_response`, only `ai:ask:` and `ai:init:` become low-trust legacy commands; other app responses remain non-executable notifications. Add a stable source ID from app ID, response version and canonical response hash. In enforce, Park/Refuse sends only bounded `gate_status`, never the legacy user_response to the auto-agent.

- [ ] **Step 5: Wire Pi commands and bounded streaming exception**

Add optional `command_id` to every executable/query Pi enum variant without breaking old JSON. Bind Principal as `transport:pi:loopback`; ignore/reject any self-reported authority fields. Old messages get `pi:<connection_epoch>:<sequence>` and no cross-reconnect promise. Bind `runtime.get_doc` to reserved scope `runtime`, `harness.exit` to `harness`, and every app-bearing variant to its validated `app_id`.

For deltas, require `source_event_id`, app match, an execution in DispatchStarted, and nonterminal stream; enforce 65536 UTF-8 bytes. Final/error becomes executor completion for the same source. A mismatched/late delta changes no RuntimeDoc or authority state.

- [ ] **Step 6: Implement executors and projections**

Move each existing mutation verbatim into its named executor, then add completion. Runtime set/query/launch/clear/response are ReplaySafe. Pi agent delivery and interactive debug are Ambiguous. Dispatch by validated executor kind: only RuntimeQuery/InteractiveDebug enter the local debug executor; a compatibility action whose name collides with `host.debug.*` but whose executor is PiAgent must retain the exact typed Pi path. A correlated `PiActionRejected` is accepted only for PiAgent waiters and terminates before RuntimeDoc mutation. `harness.exit` commits its terminal control result before setting the exit projection and is never replayed on startup.

After every authority commit, best-effort project AuthorityHead, durable ack and GateExecutionView; projection errors schedule retry and never alter store state. Broadcast gate/execution status only from newly committed RuntimeEvents and locate the new suffix with ordered-log `partition_point`. On Pi registration, subscribe and build the latest-64 current-state snapshot under the same bridge lock, enqueue it after welcome, and reject connection-epoch exhaustion before replacing the sender.

- [ ] **Step 7: Run focused production regressions**

```bash
cargo test -p harness test_command_adapters_share_one_gate_coordinator -- --nocapture
cargo test -p harness test_enforce_permissions_cannot_dispatch_parked_or_refused_actions -- --nocapture
cargo test -p harness test_authority_head_projection_is_rebuildable_and_untrusted -- --nocapture
cargo test -p harness test_authority_pi_outbox_recovery_and_delivery_semantics -- --nocapture
cargo test -p makepad-host test_s4d_authority_boundary_and_ci_gates -- --nocapture
cargo check --workspace
rustfmt --edition 2024 --check harness/src/main.rs harness/src/ingress.rs harness/src/capability.rs harness/src/execution.rs harness/src/authority_store.rs makepad-host/tests/fork_notify_smoke.rs
git diff --check
```

Expected: all PASS; source audit finds no direct bypass and no Makepad Host production diff.

- [ ] **Step 8: Commit Task 8**

```bash
git add harness/src/main.rs harness/src/ingress.rs harness/src/capability.rs harness/src/execution.rs harness/src/authority_store.rs makepad-host/tests/fork_notify_smoke.rs
git commit -m "feat(harness): enforce capability execution pipeline"
```

---

### Task 9: Real crash/restart seams, CI gates, full lifecycle and publication

**Files:**
- Modify: `harness/tests/integration_smoke.rs`
- Modify: `harness/src/execution.rs` (headless failpoint guard only)
- Modify: `makepad-host/tests/fork_notify_smoke.rs`
- Modify: `.github/workflows/ci.yml`
- Modify only other allowed paths if verification exposes a contract defect
- Write ignored reports under `.superpowers/sdd/`

**Interfaces:**
- Consumes: complete S4d runtime.
- Produces final contract evidence and remote branch equality.

- [ ] **Step 1: Extend the existing sole smoke with two execution crash cycles**

Do not add a tokio test or spawn helper. Within `smoke_json_ws_launch_clear_debug_streaming`, keep the existing S4c crash/recovery phase and add sequential phases using the same temporary AuthorityStore:

1. Start Harness with default shadow and `after_effect_before_result` targeted at ReplaySafe `app.clear`; observe the RuntimeDoc effect, require SIGABRT, restart, and require the same execution ID to reach one ResultObserved.
2. Start Harness with the failpoint targeted at shadow `agent.ask`; connect a Pi socket, inject stable Host typed ingress, receive the one exact Pi frame, require SIGABRT, restart, and require ReconcileRequired with no second Pi frame. Reconnect Pi and require an exact `execution_status` snapshot whose stable IDs/state and redacted code match the AuthorityStore-derived RuntimeDoc view.
3. Parse framed WAL and assert one ExecutionRequested per source, continuous log sequence, exact dispatch/result/reconcile counts and profile/manifest bindings.
4. Continue all existing launch/clear/debug/streaming and S4c ingress replay assertions.

The failpoint parser accepts only exact headless values and aborts after the observable effect but before terminal result commit. RAII guards kill/wait every child on assertion failure.

- [ ] **Step 2: Run the real smoke three times**

```bash
for run in 1 2 3; do
  cargo test -p harness smoke_json_ws_launch_clear_debug_streaming -- --nocapture --test-threads=1 || exit 1
done
```

Expected each run: all sequential children exit/reap as expected; ReplaySafe has one result, Ambiguous has ReconcileRequired/no resend, legacy regression passes.

- [ ] **Step 3: Add S4d boundary/CI and Node gates**

Extend `test_s4d_authority_boundary_and_ci_gates` to audit all workspace and Node manifests, production source, child env and CI commands. It must prove:

```text
core dependencies = serde, serde_json, blake3
AuthorityStore/manifest/profile/gate/ledger/outbox writers = Harness only
Makepad Host production source unchanged
Pi has correlation/types only, no authority/dispatcher/store API
tools.ts and index.ts unchanged from Task 6 baseline
no review decision or CFP conformance implementation
```

Add independent CI commands for S4d parse/lint, `npm run test:s4d`, focused authority boundary and the existing workspace test. Preserve all S1–S4c gates.

- [ ] **Step 4: Run fresh complete verification**

```bash
npm --prefix .pi/extensions/makepad install --ignore-scripts --no-package-lock
npm --prefix .pi/extensions/makepad run typecheck
npm --prefix .pi/extensions/makepad run build
npm --prefix .pi/extensions/makepad run test:cfp
npm --prefix .pi/extensions/makepad run test:typed
npm --prefix .pi/extensions/makepad run test:s4d
rm -rf .pi/extensions/makepad/dist
cargo test --workspace
cargo check --workspace
agent-spec parse specs/cfp-lite-s4d-capability-execution.spec
agent-spec lint specs/cfp-lite-s4d-capability-execution.spec --min-score 0.7
rustfmt --edition 2024 --check cfp-lite-core/src/lib.rs cfp-lite-core/src/intent.rs cfp-lite-core/src/manifest.rs cfp-lite-core/src/gate.rs cfp-lite-core/src/event.rs cfp-lite-core/src/execution.rs cfp-lite-core/tests/intent_contract.rs cfp-lite-core/tests/manifest_contract.rs cfp-lite-core/tests/gate_contract.rs cfp-lite-core/tests/runtime_event_contract.rs cfp-lite-core/tests/execution_contract.rs cfp-lite-core/tests/source_discipline.rs cfp-lite-core/tests/dependency_discipline.rs harness/src/main.rs harness/src/ingress.rs harness/src/authority_store.rs harness/src/capability.rs harness/src/execution.rs harness/tests/integration_smoke.rs shared/src/lib.rs shared/tests/authority_head_contract.rs shared/tests/ingress_doc_contract.rs shared/tests/execution_projection_contract.rs makepad-host/tests/fork_notify_smoke.rs
git diff --check
git status --short
```

Expected: all PASS; no tracked dist/node_modules/package-lock/Cargo lock/manifest/forbidden path/unrelated user file.

- [ ] **Step 5: Run non-empty strict lifecycle and acceptance tools**

Derive the exact S4d product change list from this plan commit through product HEAD, excluding only this contract, design and plan documents. Pass every path as repeatable `--change`:

```bash
S4D_PLAN_COMMIT=$(git log -1 --format=%H --fixed-strings --grep='docs: plan S4d capability execution')
test -n "$S4D_PLAN_COMMIT"
candidate_paths=(
  cfp-lite-core/src/lib.rs
  cfp-lite-core/src/intent.rs
  cfp-lite-core/src/manifest.rs
  cfp-lite-core/src/gate.rs
  cfp-lite-core/src/event.rs
  cfp-lite-core/src/execution.rs
  cfp-lite-core/tests/intent_contract.rs
  cfp-lite-core/tests/manifest_contract.rs
  cfp-lite-core/tests/gate_contract.rs
  cfp-lite-core/tests/runtime_event_contract.rs
  cfp-lite-core/tests/execution_contract.rs
  cfp-lite-core/tests/source_discipline.rs
  cfp-lite-core/tests/dependency_discipline.rs
  harness/capability-manifest-v1.json
  harness/src/main.rs
  harness/src/ingress.rs
  harness/src/authority_store.rs
  harness/src/capability.rs
  harness/src/execution.rs
  harness/tests/integration_smoke.rs
  shared/src/lib.rs
  shared/tests/authority_head_contract.rs
  shared/tests/ingress_doc_contract.rs
  shared/tests/execution_projection_contract.rs
  makepad-host/tests/fork_notify_smoke.rs
  .pi/extensions/makepad/doc-bridge.ts
  .pi/extensions/makepad/types.ts
  .pi/extensions/makepad/typed-ingress.ts
  .pi/extensions/makepad/background-agent.ts
  .pi/extensions/makepad/tests/typed-ingress.test.ts
  .pi/extensions/makepad/tests/capability-execution.test.ts
  .pi/extensions/makepad/package.json
  .github/workflows/ci.yml
)
change_args=()
for candidate in "${candidate_paths[@]}"; do
  if ! git diff --quiet "$S4D_PLAN_COMMIT"..HEAD -- "$candidate"; then
    change_args+=(--change "$candidate")
  fi
done
test "${#change_args[@]}" -gt 0
agent-spec lifecycle specs/cfp-lite-s4d-capability-execution.spec \
  --code . \
  "${change_args[@]}" \
  --min-score 0.7 \
  --format json \
  --run-log-dir .superpowers/sdd/s4d-lifecycle-final \
  --review-mode strict
agent-spec explain specs/cfp-lite-s4d-capability-execution.spec --code . --format markdown
agent-spec stamp specs/cfp-lite-s4d-capability-execution.spec --code . --dry-run
rm -rf .superpowers/sdd/s4d-guard-specs
mkdir -p .superpowers/sdd/s4d-guard-specs
ln -s ../../../specs/cfp-lite-s4d-capability-execution.spec .superpowers/sdd/s4d-guard-specs/cfp-lite-s4d-capability-execution.spec
agent-spec guard --spec-dir .superpowers/sdd/s4d-guard-specs --code . "${change_args[@]}" --min-score 0.7
```

Expected: 13 authored scenarios plus the synthetic boundary scenario, 14/14 PASS, zero failed/skipped/uncertain/pending; S4d-only guard 1/1 PASS. Create an ignored scenario→selector→production path→assertion matrix with the exact commit range.

- [ ] **Step 6: Whole-stage contract/quality review**

The reviewer directly checks:

- one coordinator and no Host/Pi/legacy/debug bypass;
- shadow honesty and enforce no-dispatch for Park/Refuse;
- immutable manifest authority and irreversible enforce watermark;
- one-frame Host ingress/gate/ack/park-or-request atomicity;
- opaque snapshot restore and hash-only RuntimeEvents;
- stable identity, FIFO completion and no lock across await;
- ReplaySafe retry versus Ambiguous ReconcileRequired after real crash;
- untrusted bounded RuntimeDoc projection;
- no ReviewChain/approval, Host production change, Cargo dependency change or CFP conformance claim.

Require exact verdicts `Spec: PASS`, `Quality: PASS`, `Push: YES` before publication.

- [ ] **Step 7: Commit final recovery/CI changes and publish**

```bash
git add harness/tests/integration_smoke.rs harness/src/ingress.rs harness/src/execution.rs makepad-host/tests/fork_notify_smoke.rs .github/workflows/ci.yml
git commit -m "test(harness): prove gated execution recovery"
git push fork docs/cfp-crdt-evolution-plan
local_head=$(git rev-parse HEAD)
remote_head=$(git ls-remote fork refs/heads/docs/cfp-crdt-evolution-plan | awk '{print $1}')
test "$local_head" = "$remote_head"
```

Expected: push succeeds, local and remote hashes are identical, branch is not merged.
