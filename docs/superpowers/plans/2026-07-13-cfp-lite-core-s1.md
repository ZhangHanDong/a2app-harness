# CFP-lite Core S1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Deliver the S1 transport-agnostic `cfp-lite-core` crate, P0 protocol fixtures, dependency discipline, and compatibility re-export defined by `specs/cfp-lite-core-s1.spec`.

**Architecture:** `cfp-lite-core` owns only serializable protocol types and deterministic pure functions. `shared` keeps the existing Automerge-facing `AgentDoc` and re-exports the core under `shared::cfp_lite`; TypeScript consumes the same checked-in JSON fixtures but no runtime bridge behavior changes in S1.

**Tech Stack:** Rust 2024, serde, serde_json, blake3, Node 24 type stripping, agent-spec 1.0.0.

## Global Constraints

- The core production dependency set is exactly `serde`, `serde_json`, and `blake3`.
- Core production code performs no I/O and reads no clock, randomness, environment, samod, Automerge, Tokio, WebSocket, or Makepad API.
- Existing Harness, Host, and Pi runtime behavior remains byte-for-byte untouched in S1.
- Every production API starts with a failing bound test and follows RED → GREEN → REFACTOR.
- The authoritative contract is `specs/cfp-lite-core-s1.spec`; discovered behavior changes require editing and re-linting that contract first.

---

### Task 1: Core crate and Envelope contract

**Files:**
- Modify: `Cargo.toml`
- Create: `cfp-lite-core/Cargo.toml`
- Create: `cfp-lite-core/src/lib.rs`
- Create: `cfp-lite-core/src/envelope.rs`
- Create: `cfp-lite-core/tests/envelope_contract.rs`
- Create: `cfp-lite-core/tests/fixtures/cfp_lite/envelope-valid.json`
- Create: `cfp-lite-core/tests/fixtures/cfp_lite/envelope-invalid-unsupported.json`

**Interfaces:**
- Produces: `PROTOCOL_V0_1`, `ProtocolErrorCode`, `ProtocolError`, `ClaimedActor`, `Envelope`, `Envelope::validate()`, and `negotiate_protocol()`.
- Consumes: only serde/serde_json types.

- [ ] **Step 1: Scaffold only the workspace member and empty library**

```toml
[package]
name = "cfp-lite-core"
version = "0.1.0"
edition = "2024"

[dependencies]
serde = { version = "1", features = ["derive"] }
serde_json = "1"
blake3 = "1"
```

- [ ] **Step 2: Write the failing Envelope tests and fixtures**

```rust
#[test]
fn test_envelope_fixture_round_trips() {
    let raw = include_str!("fixtures/cfp_lite/envelope-valid.json");
    let envelope: Envelope = serde_json::from_str(raw).unwrap();
    envelope.validate().unwrap();
    let reparsed: Envelope = serde_json::from_str(&serde_json::to_string(&envelope).unwrap()).unwrap();
    assert_eq!(reparsed, envelope);
}

#[test]
fn test_envelope_rejects_unsupported_protocol() {
    let mut envelope = valid_envelope();
    envelope.protocol = "cfp-lite/9.9".into();
    assert_eq!(envelope.validate().unwrap_err().code, ProtocolErrorCode::UnsupportedProtocolVersion);
}

#[test]
fn test_version_negotiation_rejects_no_common_version() {
    let error = negotiate_protocol(&[PROTOCOL_V0_1], &["cfp-lite/1.0"]).unwrap_err();
    assert_eq!(error.code, ProtocolErrorCode::UnsupportedProtocolVersion);
}
```

- [ ] **Step 3: Run the bound tests and verify RED**

Run: `cargo test -p cfp-lite-core envelope -- --nocapture`

Expected: compile failure for missing `Envelope`, `ProtocolErrorCode`, and `negotiate_protocol` APIs.

- [ ] **Step 4: Implement the minimal Envelope API**

```rust
pub const PROTOCOL_V0_1: &str = "cfp-lite/0.1";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ProtocolErrorCode {
    UnsupportedProtocolVersion,
    InvalidField,
    UnknownAction,
    UnknownLegacyMessage,
    InvalidManifest,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ProtocolError {
    pub code: ProtocolErrorCode,
    pub field: Option<String>,
    pub detail: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClaimedActor {
    pub kind: String,
    pub id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    pub protocol: String,
    pub event_id: String,
    pub request_id: String,
    pub parent_event_id: Option<String>,
    pub app_id: String,
    pub claimed_actor: Option<ClaimedActor>,
    #[serde(rename = "type")]
    pub event_type: String,
    pub action: String,
    pub payload: serde_json::Value,
    pub created_at: String,
}
```

`Envelope::validate()` checks the protocol first, then every required string in field order. `negotiate_protocol()` iterates the local list and returns the first exact peer match.

- [ ] **Step 5: Run focused and workspace tests**

Run: `cargo test -p cfp-lite-core envelope -- --nocapture`

Expected: all Envelope tests pass.

Run: `cargo test --workspace`

Expected: existing integration smoke remains green.

- [ ] **Step 6: Commit**

```bash
git add Cargo.toml Cargo.lock cfp-lite-core
git commit -m "feat(core): add CFP-lite envelope contract"
```

### Task 2: Canonical manifest, registry, wildcard precedence, and hash

**Files:**
- Create: `cfp-lite-core/src/manifest.rs`
- Create: `cfp-lite-core/tests/manifest_contract.rs`
- Create: `cfp-lite-core/tests/fixtures/cfp_lite/manifest-valid.json`

**Interfaces:**
- Consumes: `ProtocolError` and `ProtocolErrorCode` from Task 1.
- Produces: `PermissionLevel`, `CapabilityRule`, `CapabilityManifest`, `ActionRegistry`, `canonical_json()`, `CapabilityManifest::validate()`, `permission_for()`, and `content_hash()`.

- [ ] **Step 1: Write manifest tests before the module exists**

```rust
#[test]
fn test_manifest_prefers_exact_then_longest_prefix() {
    let registry = ActionRegistry::new(["timer.admin.stop", "timer.admin.start"]);
    let manifest = manifest_with([
        ("timer.*", PermissionLevel::ReadOnly),
        ("timer.admin.*", PermissionLevel::RequiresConfirmation),
        ("timer.admin.stop", PermissionLevel::Forbidden),
    ]);
    assert_eq!(manifest.permission_for(&registry, "timer.admin.stop").unwrap(), PermissionLevel::Forbidden);
    assert_eq!(manifest.permission_for(&registry, "timer.admin.start").unwrap(), PermissionLevel::RequiresConfirmation);
}

#[test]
fn test_manifest_hash_is_canonical() {
    let left: serde_json::Value = serde_json::from_str(r#"{"b":1,"a":{"y":2,"x":3}}"#).unwrap();
    let right: serde_json::Value = serde_json::from_str(r#"{"a":{"x":3,"y":2},"b":1}"#).unwrap();
    assert_eq!(canonical_hash(&left), canonical_hash(&right));
    assert_eq!(canonical_hash(&left).len(), 64);
}
```

- [ ] **Step 2: Verify RED**

Run: `cargo test -p cfp-lite-core manifest -- --nocapture`

Expected: compile failure because manifest APIs are missing.

- [ ] **Step 3: Implement deterministic canonical JSON and manifest lookup**

```rust
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum PermissionLevel {
    ReadOnly,
    RequiresConfirmation,
    AutoExecutable,
    Forbidden,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CapabilityRule {
    pub permission: PermissionLevel,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CapabilityManifest {
    pub manifest_version: String,
    pub actions: BTreeMap<String, CapabilityRule>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ActionRegistry {
    actions: BTreeSet<String>,
}
```

The lookup algorithm rejects an action absent from the registry, then checks exact, then the longest matching `prefix.*`, then defaults to `RequiresConfirmation`. Validation rejects empty versions/actions and every pattern containing `*` except one terminal `.*`. Canonicalization recursively sorts object keys, preserves array order, uses compact JSON scalar encoding, and hashes the resulting UTF-8 bytes with BLAKE3.

- [ ] **Step 4: Verify GREEN and refactor without changing behavior**

Run: `cargo test -p cfp-lite-core manifest -- --nocapture`

Expected: canonical hash, default permission, unknown action, wildcard precedence, and invalid wildcard tests all pass.

- [ ] **Step 5: Commit**

```bash
git add cfp-lite-core
git commit -m "feat(core): add canonical capability manifest"
```

### Task 3: Legacy mapping and safe error projection

**Files:**
- Create: `cfp-lite-core/src/legacy.rs`
- Create: `cfp-lite-core/src/redaction.rs`
- Create: `cfp-lite-core/tests/legacy_redaction_contract.rs`

**Interfaces:**
- Produces: `map_legacy_action(kind, debug_command)`, `ErrorMetadata`, `RedactedError`, and `redact_error(error, metadata, sensitive_detail)`.

- [ ] **Step 1: Write failing mapping and redaction tests**

```rust
#[test]
fn test_legacy_mapping_is_exhaustive() {
    assert_eq!(map_legacy_action("ai:init", None).unwrap(), "agent.session.init");
    assert_eq!(map_legacy_action("ai:ask", None).unwrap(), "agent.ask");
    assert_eq!(map_legacy_action("launch", None).unwrap(), "app.launch");
    assert_eq!(map_legacy_action("clear", None).unwrap(), "app.clear");
    assert_eq!(map_legacy_action("debug", Some("widget_snapshot")).unwrap(), "host.debug.widget_snapshot");
    assert_eq!(map_legacy_action("send_streaming_end", None).unwrap(), "agent.response.completed");
    assert_eq!(map_legacy_action("unknown", None).unwrap_err().code, ProtocolErrorCode::UnknownLegacyMessage);
}

#[test]
fn test_redacted_error_excludes_sensitive_values() {
    let redacted = redact_error(&error(), &metadata(), "SECRET_PAYLOAD SECRET_STACK");
    let json = serde_json::to_string(&redacted).unwrap();
    assert!(json.contains("event-1"));
    assert!(!json.contains("SECRET_PAYLOAD"));
    assert!(!json.contains("SECRET_STACK"));
}
```

- [ ] **Step 2: Verify RED**

Run: `cargo test -p cfp-lite-core legacy_redaction -- --nocapture`

Expected: compile failure for missing mapping and redaction APIs.

- [ ] **Step 3: Implement exact mappings and a non-sensitive result type**

```rust
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RedactedError {
    pub code: ProtocolErrorCode,
    pub field: Option<String>,
    pub action: Option<String>,
    pub event_id: Option<String>,
    pub request_id: Option<String>,
}
```

The `sensitive_detail` argument is intentionally not stored. `debug` requires a non-empty command and produces `host.debug.<command>`; all unknown kinds return `UnknownLegacyMessage`.

- [ ] **Step 4: Verify GREEN**

Run: `cargo test -p cfp-lite-core legacy_redaction -- --nocapture`

Expected: all mapping and redaction tests pass.

- [ ] **Step 5: Commit**

```bash
git add cfp-lite-core
git commit -m "feat(core): add legacy mapping and redaction"
```

### Task 4: Shared compatibility and dependency discipline

**Files:**
- Modify: `shared/Cargo.toml`
- Modify: `shared/src/lib.rs`
- Create: `shared/tests/cfp_lite_compat.rs`
- Create: `cfp-lite-core/tests/dependency_discipline.rs`

**Interfaces:**
- Produces: `shared::cfp_lite` alias without moving `AgentDoc`.

- [ ] **Step 1: Write failing shared and allowlist tests**

```rust
#[test]
fn test_shared_reexports_cfp_lite_without_changing_agent_doc() {
    let doc = shared::AgentDoc::default();
    assert!(doc.pending_app.is_none());
    assert!(doc.debug_command.is_none());
    assert!(doc.streaming_text.is_none());
    assert_eq!(shared::cfp_lite::PROTOCOL_V0_1, "cfp-lite/0.1");
}

#[test]
fn test_core_dependency_allowlist() {
    let manifest = include_str!("../Cargo.toml");
    assert_eq!(dependency_names(manifest), BTreeSet::from(["blake3", "serde", "serde_json"]));
}
```

- [ ] **Step 2: Verify RED**

Run: `cargo test -p shared test_shared_reexports_cfp_lite_without_changing_agent_doc -- --nocapture`

Expected: compile failure because `shared::cfp_lite` does not exist.

- [ ] **Step 3: Add the path dependency and re-export only**

```rust
pub use cfp_lite_core as cfp_lite;
```

Do not move or edit `AgentDoc`, `DebugCommand`, `PendingApp`, or `AppStatus` fields.

- [ ] **Step 4: Verify GREEN and the existing smoke test**

Run: `cargo test -p shared test_shared_reexports_cfp_lite_without_changing_agent_doc -- --nocapture`

Expected: pass.

Run: `cargo test --workspace`

Expected: all core/shared tests and `smoke_basic_connect_and_sync` pass.

- [ ] **Step 5: Commit**

```bash
git add shared cfp-lite-core/tests/dependency_discipline.rs Cargo.lock
git commit -m "feat(shared): re-export CFP-lite core"
```

### Task 5: Cross-language fixtures and CI gate

**Files:**
- Modify: `.pi/extensions/makepad/package.json`
- Create: `.pi/extensions/makepad/tests/cfp-lite-fixtures.test.ts`
- Create: `cfp-lite-core/tests/typescript_fixture_contract.rs`
- Create: `.github/workflows/ci.yml`

**Interfaces:**
- Consumes: the exact JSON fixture files used by Rust tests.
- Produces: `npm run test:cfp` and Rust-bound `cfp_lite_typescript_fixture_contract` evidence.

- [ ] **Step 1: Write the TypeScript test and Rust launcher before adding the script**

```typescript
import assert from "node:assert/strict";
import test from "node:test";
import { readFileSync } from "node:fs";

test("cfp_lite_typescript_fixture_contract", () => {
  const envelope = JSON.parse(readFixture("envelope-valid.json"));
  assert.equal(validateEnvelope(envelope), null);
  const invalid = JSON.parse(readFixture("envelope-invalid-unsupported.json"));
  assert.equal(validateEnvelope(invalid).code, "UnsupportedProtocolVersion");
});
```

```rust
#[test]
fn cfp_lite_typescript_fixture_contract() {
    let status = Command::new("npm")
        .args(["--prefix", ".pi/extensions/makepad", "run", "test:cfp"])
        .current_dir(repo_root())
        .status()
        .unwrap();
    assert!(status.success());
}
```

- [ ] **Step 2: Verify RED**

Run: `cargo test -p cfp-lite-core cfp_lite_typescript_fixture_contract -- --nocapture`

Expected: failure because the `test:cfp` package script is absent.

- [ ] **Step 3: Add the Node 24 script and CI workflow**

```json
"test:cfp": "node --experimental-strip-types --test ./tests/cfp-lite-fixtures.test.ts"
```

CI checks out the repository, installs stable Rust, Node 24, and `agent-spec 1.0.0`, then runs:

```bash
cargo install agent-spec --version 1.0.0 --locked
cargo test --workspace
npm --prefix .pi/extensions/makepad run test:cfp
agent-spec parse specs/cfp-lite-core-s1.spec
agent-spec lint specs/cfp-lite-core-s1.spec --min-score 0.7
```

- [ ] **Step 4: Verify GREEN**

Run: `cargo test -p cfp-lite-core cfp_lite_typescript_fixture_contract -- --nocapture`

Expected: Rust launches the real TypeScript parser and the test passes.

Run: `npm --prefix .pi/extensions/makepad run test:cfp`

Expected: valid fixtures pass and invalid fixtures return the same error codes as Rust.

- [ ] **Step 5: Commit**

```bash
git add .pi/extensions/makepad/package.json .pi/extensions/makepad/tests .github/workflows/ci.yml cfp-lite-core/tests
git commit -m "test(core): enforce cross-language CFP fixtures"
```

### Task 6: Contract lifecycle and S1 acceptance

**Files:**
- Modify this plan to record the acceptance baseline; modify product code only if
  lifecycle evidence requires a fix within the contract boundaries.

**Interfaces:**
- Consumes: all 14 bound scenarios.
- Produces: agent-spec run log, explain summary, and stamp trailers.

- [ ] **Step 1: Run formatting and complete tests**

Run: `cargo fmt --all -- --check`

The full-workspace format check is an audit of a known pre-existing baseline: it
currently reports formatting differences in S1-forbidden `harness` and
`makepad-host` runtime files. Record the exact files, but do not format or modify
them as part of S1.

Run: `cargo fmt -p cfp-lite-core -p shared -- --check`

Run: `cargo test --workspace`

Run: `npm --prefix .pi/extensions/makepad run test:cfp`

Expected: the focused format check and both test commands exit 0. The full-workspace
format audit may fail only for the documented pre-existing, S1-forbidden runtime
files.

- [ ] **Step 2: Run lifecycle with the explicit S1 implementation boundary and logs**

Derive the implementation audit set with `git diff --name-only 627354c..<S1 implementation HEAD>`.
Confirm every implementation path is allowed by the spec, exclude this plan from
the spec change list, and pass every actual implementation path as a repeatable
`--change` argument:

Run: `agent-spec lifecycle specs/cfp-lite-core-s1.spec --code . <repeatable --change arguments> --format json --run-log-dir /private/tmp/a2app-agent-spec-runs`

Expected: the 14 authored business scenarios plus the synthetic boundary scenario
pass: 15/15 pass, 0 fail, 0 skip, 0 uncertain.

- [ ] **Step 3: Run repository guard and review summary**

Run: `agent-spec guard --spec-dir specs --code . <repeatable --change arguments> --min-score 0.7`

Run: `agent-spec explain specs/cfp-lite-core-s1.spec --code . --format markdown`

Expected: guard passes; explain reports the 14 authored scenarios as 14/14 verified.

- [ ] **Step 4: Preview stamp and commit any verification-only adjustments**

Run: `agent-spec stamp specs/cfp-lite-core-s1.spec --code . --dry-run`

Expected trailers include `Spec-Passing: true` and `Spec-Summary: 14/14 passed`.
Explain and stamp summarize authored business scenarios only; the lifecycle's
synthetic boundary scenario is why its total is 15/15.

- [ ] **Step 5: Hand off S1 for independent full review**

Do not push from this task. The controller performs the independent full S1 review,
pushes `docs/cfp-crdt-evolution-plan` only after that review is clean, and then
authors `specs/cfp-lite-core-s2-gate-review.spec` before changing makepad-dev.
