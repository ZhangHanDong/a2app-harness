# CFP-lite S3 Makepad Fork and Agent Notify Prerequisite Plan

> **For agent execution:** Use `superpowers:subagent-driven-development` task by task. Each implementation task requires RED → GREEN → REFACTOR evidence, an ignored task report, and independent read-only review before commit.

**Goal:** Pin `makepad-host` to the verified ZhangHanDong/makepad fork commit that exposes `agent.notify`, prove the Host VM emits the real typed Splash action, and strengthen the existing single headless Harness smoke across JSON WS and CRDT projections without beginning S4 ingress work.

**Architecture:** S3 changes no production Rust source. The dependency switch supplies the renderer-side primitive. A host integration test initializes the exact widgets VM, invokes `agent.notify`, drains the public Cx action receiver, and checks the emitted `SplashAction`. The existing one-process fixed-port Harness smoke is upgraded in place to drive port 2341 and observe port 2342. Typed Host→CRDT capture remains S4.

**Toolchain:** Rust stable, Cargo lockfile v4, Makepad fork rev `06e2d4ce860bde839f4798c8332a28e42a375104`, agent-spec 1.0.0.

**Contract:** `specs/cfp-lite-s3-makepad-fork-notify.spec` — 5 authored scenarios.

**S3 contract base:** `0a3b2f9`. The implementation base becomes the plan commit created from this file.

**Known baseline:** `cargo test -p makepad-host` passes with 0 tests on upstream Makepad `cb93fa98`; `cargo test -p harness --test integration_smoke` passes 1/1. Workspace-wide rustfmt is not a valid S3 gate because five pre-existing forbidden Harness/Host production files are not formatted; use rustfmt only on the two changed/new test files.

---

### Task 1: Exact fork pin and real `agent.notify` action smoke

**Files:**
- Modify: `makepad-host/Cargo.toml`
- Modify: `Cargo.lock`
- Create: `makepad-host/tests/fork_notify_smoke.rs`

- [ ] **Step 1: Write failing fork tests before switching dependency**

Add exact selectors:

- `test_makepad_fork_dependency_is_pinned`
- `test_agent_notify_is_callable_from_host_vm`
- `test_splash_action_notify_surface_is_available`

The RED run must use at least the callable selector and fail under the upstream dependency because `makepad_widgets::SplashAction` / injected `agent.notify` is absent. A compile RED is valid; record the exact missing API. Do not edit production source.

- [ ] **Step 2: Switch manifest/lock and implement the real receiver smoke**

Set exactly:

```toml
makepad-widgets = { git = "https://github.com/ZhangHanDong/makepad.git", rev = "06e2d4ce860bde839f4798c8332a28e42a375104" }
```

Add test-only `toml = "0.8"` if needed for structural manifest/lock parsing. Parse all lock packages, require the selected Makepad git package set to be non-empty, and require every package in that set to use the same fork/full rev; reject an empty audit result, upstream sources, and old revs globally.

For the callable smoke, use an `Arc<Mutex<Vec<Vec<SplashAction>>>>` captured by the Cx event callback. The callback accepts only `Event::Actions`, casts every action, and stores actual Notify values. Initialize platform and widgets script modules, eval:

```rust
agent.notify("s3.smoke", {value:7})
```

Assert NIL/non-error, eval a later numeric expression, call `cx.handle_action_receiver()`, then assert exactly one Actions event containing exactly one Notify with `event_id == "s3.smoke"` and `payload == "{\"value\":7}"`. A no-op or duplicate emission must fail.

- [ ] **Step 3: Verify and self-review**

```bash
cargo test -p makepad-host test_makepad_fork_dependency_is_pinned
cargo test -p makepad-host test_agent_notify_is_callable_from_host_vm
cargo test -p makepad-host test_splash_action_notify_surface_is_available
cargo test -p makepad-host
rustfmt --edition 2024 --check makepad-host/tests/fork_notify_smoke.rs
git diff --check
```

Commit: `build(host): pin makepad fork with agent notify`

---

### Task 2: Upgrade the sole headless Harness smoke to JSON WS→CRDT

**Files:**
- Modify: `harness/tests/integration_smoke.rs`

- [ ] **Step 1: Establish RED without adding a second port test**

Rename the existing `smoke_basic_connect_and_sync` to `smoke_json_ws_launch_clear_debug_streaming` and make it call an absent `run_json_ws_projection_flow`; run the selector and record the compile RED. Keep exactly one `#[tokio::test]` and one Harness child.

- [ ] **Step 2: Implement a bounded, data-driven client flow with panic-safe child ownership**

Replace the flow-dependent cleanup wrapper with an RAII `HarnessChildGuard` that owns the `std::process::Child`. While armed, its `Drop` implementation must unconditionally attempt both `kill` and `wait`, so panic, assertion failure, timeout propagation, and every early return reap the Harness. An explicit successful-path reap may consume/disarm the guard only after the child has already been waited; cleanup must never depend on the async client flow returning normally.

The flow must:

1. Discover doc ID and attach one samod replica.
2. Connect one JSON WS client at `ws://127.0.0.1:2341/` and parse `welcome`.
3. Send `launch`; bounded-poll CRDT for exact app/body/Launched and bounded-read WS for matching status.
4. Send projection-only `debug`; bounded-poll exact command/params.
5. Send first streaming delta and wait for `"hel"`; send second and wait for append result `"hello"`.
6. Send streaming end and wait for `pi_response == final`, `user_response == final`, nonzero version, and cleared streaming text.
7. Send clear and wait for `pending_app == None`.
8. Terminate/reap the sole child through `HarnessChildGuard`; do not send/claim protocol exit. Exercise the normal explicit reap path, while retaining `Drop` as the unconditional panic/early-return fallback.

Use timeout-based WS reads and a generic 20-second bounded CRDT predicate helper with short poll intervals. No fixed sleep may stand in for a state assertion.

The uniqueness audit must recursively walk the entire workspace's Rust test sources and unit-test modules, not only `harness/tests`. Exclude `.git`, `target`, `.superpowers`, and build/output directories. Assert that exactly one Rust source/test contains the combined signature of the Harness spawn marker (`CARGO_BIN_EXE_harness`/Harness `Command` spawn), `HARNESS_HEADLESS=1`, and both fixed-port uses (2341/2342, directly or through `JSON_WS_PORT`/`SAMOD_WS_PORT` after asserting those constants equal 2341/2342). Zero matches or any second combined fixed-port Harness smoke must fail.

- [ ] **Step 3: Verify and self-review**

```bash
cargo test -p harness --test integration_smoke smoke_json_ws_launch_clear_debug_streaming -- --nocapture
cargo test -p harness --test integration_smoke
rustfmt --edition 2024 --check harness/tests/integration_smoke.rs
git diff --check
```

Run the smoke repeatedly at least three times to check cleanup/port stability.

Commit: `test(harness): cover headless JSON WS projections`

---

### Task 3: CI contract gate, lifecycle, whole-S3 review, and publication

**Files:**
- Modify: `.github/workflows/ci.yml`
- Modify: `makepad-host/tests/fork_notify_smoke.rs`
- Modify only if verification finds an in-boundary defect.

- [ ] **Step 1: Add a failing CI source assertion, then the S3 gate**

Add `test_s3_ci_contract_gate_is_present` first; RED because S3 parse/lint steps are absent. Then append CI parse and `--min-score 0.7` lint steps for `specs/cfp-lite-s3-makepad-fork-notify.spec`, retaining S1/S2a steps.

- [ ] **Step 2: Fresh complete verification**

```bash
agent-spec --version
agent-spec parse specs/cfp-lite-s3-makepad-fork-notify.spec
agent-spec lint specs/cfp-lite-s3-makepad-fork-notify.spec --min-score 0.7
cargo test --workspace
cargo check -p makepad-host
rustfmt --edition 2024 --check makepad-host/tests/fork_notify_smoke.rs harness/tests/integration_smoke.rs
git diff --check
```

Confirm the resolved Cargo graph and every Makepad lock source use the exact fork rev.

- [ ] **Step 3: Non-empty lifecycle**

Derive actual S3 implementation paths from the plan commit to product HEAD, exclude only spec/plan docs, and require exactly the allowed product/test/CI paths. Pass every path as repeatable `--change` to lifecycle/guard. Expected: 5 authored + 1 synthetic boundary = 6/6; explain/stamp = 5/5; zero fail/skip/uncertain/pending.

- [ ] **Step 4: Independent whole-S3 review and push**

Require a five-scenario spec→path→assertion matrix, direct inspection of the VM action receiver, lockfile closure, unique fixed-port smoke, and proof no production source/S4 work changed. After fresh controller verification and review PASS, push `docs/cfp-crdt-evolution-plan` to `fork` and verify the remote ref. Do not merge automatically.

Commit: `ci: gate S3 makepad fork prerequisite`
