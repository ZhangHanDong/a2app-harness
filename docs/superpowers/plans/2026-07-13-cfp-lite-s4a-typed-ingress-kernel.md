# CFP-lite S4a Typed Ingress Kernel Plan

> **For agent execution:** Use `superpowers:subagent-driven-development` task by task. Every implementation task requires RED → GREEN → REFACTOR evidence, an ignored task report, and a fresh independent read-only review before commit.

**Goal:** Add the deterministic typed-ingress kernel and samod-ready wire schema that S4b–S4e can reuse, without wiring any current runtime process or claiming persistence.

**Architecture:** `cfp-lite-core` owns validation, transport-principal binding, deduplication, per-stream ordering, ack progression, and a pure transition planner. Stream identity is `(Principal, producer_id)`, never the untrusted producer alone. An in-memory orchestrator exercises transactional batch delivery, while S4c will persist the complete transition atomically rather than treating the test sink as a durable transaction. `shared` owns only the autosurgeon-compatible wire projection and explicit conversion into core values. The legacy `AgentDoc` remains untouched.

**Toolchain:** Rust stable, serde/serde_json/blake3, Automerge 0.7.4, autosurgeon 0.10, agent-spec 1.0.0.

**Contract:** `specs/cfp-lite-s4a-typed-ingress-kernel.spec` — 9 authored scenarios.

**Baseline:** S3 remote head `6c35b050f7e554091d4b396884c917875afa8188`; `cargo test --workspace` passes 52 Rust tests. The branch has no S4 production changes.

---

### Task 1: Core ingress types, grammar, limits, and principal binding

**Files:**
- Create: `cfp-lite-core/src/ingress.rs`
- Modify: `cfp-lite-core/src/lib.rs`
- Modify: `cfp-lite-core/src/envelope.rs`
- Create: `cfp-lite-core/tests/ingress_contract.rs`

- [ ] **Step 1: Write selector REDs**

Add failing selectors:

- `test_ingress_accepts_with_transport_principal`
- `test_ingress_limits_and_action_grammar`

The first RED must fail because ingress types do not exist; the second must enumerate exact boundary/over-boundary cases rather than testing a sample only.

- [ ] **Step 2: Implement validated values**

Add wire candidate `RawIngressItem`, validated typed `IngressItem`, `AcceptedIngress`, `IngressStreamKey`, stable ingress error codes, constants for every fixed limit, JSON-depth calculation, action grammar validation, and conversion to `ExecutionIntent`. Keep client `claimed_actor`, untrusted `producer_id`, and caller-supplied `Principal` in separate fields. Require a bounded nonempty principal/producer stream key, nonzero sequence, and bounded nonempty ingress ID before the planner can form a transition; those routing-header errors return zero-state Err and allow corrected same-sequence retry.

The shared wire conversion must preserve raw payload text without parsing. In the planner, check the 131072-byte raw limit before JSON parsing, then parse and enforce canonical payload bytes at 65536 bytes. Keeping the raw cap larger makes both limits independently reachable and testable while still bounding pre-parse resource use. A payload parse/size/depth failure with valid routing header becomes a redacted terminal-Rejected binding so ack can progress. Bound claimed-actor fields and Principal ID. Define JSON depth exactly as the contract states and test empty/nested object and array boundaries. Do not add any I/O-like dependency or ID/time generator.

- [ ] **Step 3: Verify and review**

```bash
cargo test -p cfp-lite-core test_ingress_accepts_with_transport_principal
cargo test -p cfp-lite-core test_ingress_limits_and_action_grammar
rustfmt --edition 2024 --check cfp-lite-core/src/ingress.rs cfp-lite-core/src/lib.rs cfp-lite-core/src/envelope.rs cfp-lite-core/tests/ingress_contract.rs
git diff --check
```

Commit: `feat(core): define validated typed ingress`

---

### Task 2: Deterministic processor, deduplication, ordering, and transactional sink

**Files:**
- Modify: `cfp-lite-core/src/ingress.rs`
- Modify: `cfp-lite-core/tests/ingress_contract.rs`

- [ ] **Step 1: Write processor REDs**

Add failing selectors:

- `test_ingress_duplicate_and_conflict_are_not_redelivered`
- `test_ingress_out_of_order_ack_progression`
- `test_ingress_sink_failure_is_transactional`
- `test_ingress_replay_is_deterministic`

Use a recording transaction sink whose failed batch provably leaves its committed list unchanged. Include duplicate IDs across producer positions, position conflicts, a rejected item between valid sequences, and a gap-closing batch.

- [ ] **Step 2: Implement reducer and processor**

Implement a pure `plan_ingress` transition first. Private state uses ordered pending terminals, `(Principal, producer_id)` stream keys, global ingress-ID binding, sequence binding, deterministic full-item fingerprints, and monotonic ack cursors. Reserve IDs/positions consistently when buffering so duplicates cannot occupy two pending slots or cross principals. Drain only consecutive terminals. Rejected terminals retain only routing identity, fingerprint, and redacted error metadata—not the rejected payload.

`IngressTransition` exposes next state, exact outcomes, and an accepted batch in stream sequence order. `EventSink` exposes an all-or-nothing batch operation only for the in-memory S4a orchestrator. `IngressProcessor` asks that sink to commit the planned batch and swaps in next state only after sink success. Any error returns the exact pre-call processor state; after a successful sink call there must be no remaining fallible operation before state install. Document explicitly that S4c must atomically persist the whole transition and may not infer crash atomicity from this test sink.

Serialize state/outcomes in tests to prove deterministic replay. Do not introduce `HashMap` iteration order into serialized behavior; use ordered collections.

- [ ] **Step 3: Verify and review**

```bash
cargo test -p cfp-lite-core --test ingress_contract
cargo test -p cfp-lite-core
rustfmt --edition 2024 --check cfp-lite-core/src/ingress.rs cfp-lite-core/tests/ingress_contract.rs
git diff --check
```

Commit: `feat(core): reduce typed ingress deterministically`

---

### Task 3: Separate shared IngressDoc wire schema and Automerge round trip

**Files:**
- Modify: `shared/src/lib.rs`
- Create: `shared/tests/ingress_doc_contract.rs`

- [ ] **Step 1: Write wire-schema RED**

Add `test_ingress_doc_automerge_round_trip_and_core_conversion`. It must fail before production types exist. The test reconciles and hydrates a nontrivial document, converts its item to core, and checks invalid JSON. It also repeats a legacy `AgentDoc` round trip to prove no schema regression.

- [ ] **Step 2: Implement wire-only types and conversion**

Add `IngressDoc { schema_version, notify_items, acks }`, a fully fielded `NotifyInboxItem`, `IngressAck { transport_principal_id, producer_id, through_sequence }`, and a wire claimed-actor type with `Reconcile`/`Hydrate`. Store payload as a JSON string. Convert wire values losslessly to core `RawIngressItem` without parsing or semantic validation; the core planner owns parse/limits and terminal rejection. Do not embed `serde_json::Value` in the CRDT wire type.

`IngressDoc::default()` must emit schema version 1. Keep it a separate root type; do not add ingress fields to `AgentDoc`. The raw conversion requires no new shared dependency and must not change `Cargo.lock`.

- [ ] **Step 3: Verify and review**

```bash
cargo test -p shared test_ingress_doc_automerge_round_trip_and_core_conversion
cargo test -p shared
rustfmt --edition 2024 --check shared/src/lib.rs shared/tests/ingress_doc_contract.rs
git diff --check
```

Commit: `feat(shared): define ingress CRDT wire schema`

---

### Task 4: Purity/CI gates, lifecycle, whole-stage review, and push

**Files:**
- Modify: `cfp-lite-core/tests/source_discipline.rs`
- Modify if needed: `cfp-lite-core/tests/dependency_discipline.rs`
- Modify: `.github/workflows/ci.yml`
- Modify: `shared/tests/ingress_doc_contract.rs`
- Modify only if verification finds an in-boundary defect.

- [ ] **Step 1: Add REDs for purity and CI**

Add `test_ingress_module_preserves_core_purity` using the existing syntax-aware source discipline framework, extending it only where the new reachable module exposes a real blind spot. Add `test_s4a_ci_contract_gate_is_present` and first prove it fails because S4a parse/lint commands are absent.

- [ ] **Step 2: Add S4a CI commands without weakening earlier gates**

Add exact independent commands:

```bash
agent-spec parse specs/cfp-lite-s4a-typed-ingress-kernel.spec
agent-spec lint specs/cfp-lite-s4a-typed-ingress-kernel.spec --min-score 0.7
```

Retain S1, S2a, and S3 parse/lint commands unchanged.

- [ ] **Step 3: Fresh complete verification**

```bash
agent-spec parse specs/cfp-lite-s4a-typed-ingress-kernel.spec
agent-spec lint specs/cfp-lite-s4a-typed-ingress-kernel.spec --min-score 0.7
cargo test --workspace
cargo check --workspace
rustfmt --edition 2024 --check cfp-lite-core/src/ingress.rs cfp-lite-core/src/lib.rs cfp-lite-core/src/envelope.rs cfp-lite-core/tests/ingress_contract.rs shared/src/lib.rs shared/tests/ingress_doc_contract.rs
git diff --check
```

Confirm no Host/Harness/Pi production path changed and the resolved core dependency graph contains no transport/runtime dependency.

- [ ] **Step 4: Lifecycle and independent whole-stage review**

Derive product change paths from the S4a plan commit to product HEAD. Run lifecycle, explain, stamp, and an S4a-only boundary guard with every actual product/test/CI path. Require 9 authored scenarios plus the synthetic boundary scenario, zero fail/skip/uncertain/pending, and a scenario→path→assertion review matrix.

After fresh controller verification and review PASS, push `docs/cfp-crdt-evolution-plan` to `fork` and verify the remote ref. Do not merge automatically.

Commit: `ci: gate S4a typed ingress kernel`
