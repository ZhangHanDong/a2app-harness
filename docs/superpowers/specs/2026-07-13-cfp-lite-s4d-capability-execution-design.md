# CFP-lite S4d Capability Gate and Execution Ledger Design

## Context and selected approach

S4c made accepted typed ingress, RuntimeEvents, acknowledgements and Pi delivery durable, but intentionally left the capability gate and execution collections inert. Today Host typed ingress is persisted and forwarded to Pi before any policy decision, while Pi legacy commands mutate RuntimeDoc directly inside their individual WebSocket match arms. That is the exact bypass S4d must remove.

Three integration approaches were considered:

1. **Call `evaluate_gate` inside every existing handler.** This has the smallest diff, but each new or forgotten handler becomes a policy bypass, and gate decisions cannot share one atomic AuthorityStore transaction.
2. **Normalize every executable input into one Harness command pipeline.** A central coordinator binds the transport principal and scope, evaluates the compiled manifest, commits the policy result and durable execution transition, then routes only an authorized execution outbox item. This is the selected approach.
3. **Replace the Harness with a new event-sourced actor runtime.** This produces a clean long-term shape but combines S4d with unrelated process, transport and UI rewrites. It is rejected for this stage.

The rollout implements `observe`, `shadow` and `enforce`. S4d defaults to `shadow`: the gate is evaluated and durably recorded, but legacy behavior is retained through an explicit compatibility dispatch. `enforce` is complete and mechanically tested in S4d; S4e changes the default only after persistent review decisions exist. An AuthorityStore that has entered `enforce` records that fact and refuses a later `observe` or `shadow` startup, so an environment change cannot silently remove an established gate.

## Architecture

The S4d path is:

```text
Host IngressDoc / Pi WS / legacy Label action
        │
        ▼
CommandAdapter ── validates exact action payload and binds source identity
        │
        ▼
GateCoordinator ── ExecutionIntent + transport Principal + app Scope
        │             + compiled CapabilityManifest/content hash/profile
        ▼
AuthorityStore atomic commit
  interaction/command fact
  + capability decision fact
  + parked intent OR execution ledger/outbox
        │
        ├── ReadOnly ─────────► query executor
        ├── AutoExecutable ───► durable effect dispatcher
        ├── RequiresConfirmation ─► parked, no dispatch in enforce
        └── Forbidden/unknown ────► redacted refusal, no dispatch in enforce
```

The responsibilities are split into focused units:

- `cfp-lite-core::execution` owns versioned, I/O-free gate bindings, stable execution identity, retry classification, ledger transitions and validated persistence DTOs.
- `cfp-lite-core::event` owns hash-only capability and execution RuntimeEvent bodies and their deterministic projection rules.
- `harness/src/capability.rs` owns the compiled manifest, registry, profile parsing, action schemas and the single gate coordinator. No Host, Pi or RuntimeDoc value supplies a principal, permission or manifest.
- `harness/src/execution.rs` owns FIFO durable effect dispatch, in-flight state and crash recovery. Existing RuntimeDoc mutations become executor functions instead of direct WebSocket match-arm writes.
- `harness/src/authority_store.rs` owns the atomic gate/park/request/ledger/outbox commits and their WAL/snapshot replay validation.
- Pi and Host adapters may shape input and render output, but cannot append authority facts or request an unchecked dispatch.

## Built-in action model

S4d uses a compiled, checked-in manifest. Runtime file overrides and AppBundle-provided manifests remain out of scope. Startup parses the exact bytes, validates them, calculates the canonical content hash and builds a closed-world registry before ports are opened or Host is spawned. An invalid manifest or profile aborts startup.

The initial action families are:

- `runtime.get_doc` and `host.debug.widget_dump|widget_snapshot|widget_query`: `ReadOnly`.
- `app.launch`, `app.clear`, `agent.response.deliver`, `agent.response.completed` and the operational shutdown action: `AutoExecutable` with exact bounded payload schemas.
- `agent.ask`, `agent.session.init`, `host.debug.click` and `host.debug.type_text`: `RequiresConfirmation`.
- dangerous filesystem/process actions are registered `Forbidden`; actions outside the registry are refused as unknown.
- streaming deltas remain an explicitly non-authoritative display transport: they are size-bounded and correlated with an already accepted response stream, but are neither permanent RuntimeEvents nor independent executable actions.

Commands without an app field still receive an explicit scope: `runtime.get_doc` uses the reserved `runtime` scope and `harness.exit` uses `harness`; all other commands use their validated `app_id`. A missing or empty scope is never inferred from RuntimeDoc. Pi messages without a `command_id` receive a connection-local source ID of `pi:<connection_epoch>:<sequence>`; that compatibility identity is persisted before execution but is not promised to survive a reconnect.

The concrete manifest may use exact rules rather than wildcards where payload schema or retry classification differs. `ReadOnly` does not mean “trusted”; it selects an executor proven not to mutate external state. `AutoExecutable` still requires an action-specific schema, principal/app scope, resource bounds and retry classification.

## Profiles and compatibility

All three profiles use the same adapters and gate evaluation. They differ only in what the policy result authorizes:

- `observe`: evaluate and emit bounded diagnostics, then use the compatibility executor without adding policy or execution facts. This is the pre-authority diagnostic mode.
- `shadow` (S4d default): atomically append the actual gate decision with `enforced=false`; route the legacy-compatible effect through the same durable execution ledger/outbox even when the policy result is Park or Refuse. The event explicitly records `compatibility_override=true`, so shadow is never presented as an enforced security boundary.
- `enforce`: only `ReadOnly` and `AutoExecutable` produce an ExecutionRequested fact and outbox item. `RequiresConfirmation` persists a parked binding and produces no effect. Forbidden, unknown, structurally invalid and scope-invalid inputs produce redacted refusals and no effect.

Legacy Label `ai:ask:` / `ai:init:`, Host typed actions, Pi WebSocket commands and all debug variants enter the same coordinator. The adapter may preserve the old wire response shape, but it cannot call an executor directly. Streaming deltas are the only explicit transient exception and cannot create a new stream or finalize a request.

Compatibility execution follows the validated `executor_kind`, not an action-name prefix. Known read-only/interactive `host.debug.*` actions use the local Debug executor, while an unknown `host.debug.vendor` compatibility action remains `PiAgent` and is forwarded as the exact typed proposal. If the Pi extension cannot execute a typed PiAgent action, it returns one bounded correlated `PiActionRejected` terminal. Only a PiAgent waiter accepts that terminal; Harness records `Failed` before advancing FIFO and never writes the rejection marker into RuntimeDoc.

## Authority facts and atomicity

RuntimeEvent gains versioned bodies for command receipt, capability evaluation, capability refusal, execution request, dispatch start, result observation and reconcile-required. These facts carry stable IDs, action, intent hash, manifest hash, principal ID, app scope, permission/profile flags and redacted result/error references. They do not carry the full payload, prompt, Splash body, file contents or secret-bearing errors.

Payload needed for pending work lives in a validated AuthorityStore outbox DTO, not in RuntimeEvent. As with S4c Pi delivery, old WAL frames can therefore retain bounded pending payload bytes until a future compaction stage; S4d does not claim secure erasure or payload-free storage.

For accepted Host ingress, the S4c transaction is extended so terminal reduction, InteractionProposed, capability decision, durable ack and the resulting park/request/outbox operations share one WAL frame. The unconditional S4c Pi outbox enqueue is removed. If core ingress validation succeeds but capability validation rejects the payload, scope or principal, the same transaction records a redacted `InteractionRejected` and the ack, then continues later sorted items; one bad item cannot be retried forever or poison its producer stream. Buffered ingress remains durable but is gated only when it becomes terminal. Duplicate/conflict/unbindable input creates neither a second gate decision nor a second execution.

Pi and legacy adapters assign or preserve a stable source command ID before the authority commit. Updated Pi messages carry an optional stable `command_id`; old clients remain parse-compatible but receive a Harness-assigned ID and therefore do not gain a cross-reconnect exactly-once promise. Stable `execution_id` is derived from source event ID plus canonical intent hash, independent of manifest hash, so re-gating the same parked intent cannot create a second execution identity.

## Execution and crash recovery

The ledger transition order is:

```text
Requested → DispatchStarted → ResultObserved | Failed | ReconcileRequired
```

Each transition and its RuntimeEvent are durable before the next external step. FIFO outbox delivery uses a process-local in-flight marker and completion channel; enqueue success alone never advances the ledger.

Every executor declares one retry class:

- `ReplaySafe`: retry after restart with the same `execution_id`. The implementation is a deterministic set/query or passes the idempotency key to the target. Repeated completion cannot create a second result event.
- `AmbiguousExternalEffect`: after restart finds `DispatchStarted` without a durable terminal result, it moves to `ReconcileRequired` and does not automatically repeat the effect. The projection exposes the execution ID, action and redacted status for an operator. S4d models and tests this manual-reconciliation boundary; an approval/retry UI is not invented before S4e.

This gives effectively-once behavior only to executors whose target honors the stable key or whose state transition is intrinsically replay-safe. Other targets are explicitly “at least once only after operator reconciliation” and may have acted before the crash; the project never labels them exactly-once.

Manifest changes are checked before listeners open. Every persisted parked item stores its original manifest hash and full validated gate binding. If the compiled hash changes, Harness atomically re-evaluates each parked item in source order: still-Park replaces the binding, Dispatch creates the same stable execution ID, and Refuse removes the park without executing. Capability fact identity includes the previous authority event, so an A→B→A manifest rollback remains deterministic without colliding with the first A fact. Already terminal executions are never re-gated or repeated.

## Projection and user-visible errors

RuntimeDoc remains untrusted and rebuildable. It gains only a bounded execution/gate projection suitable for diagnostics: source ID, execution ID, action, effective decision, state, manifest hash prefix and redacted code. It contains no full intent payload, manifest authority, outbox bytes or write handle. Clearing or forging this projection changes no policy or execution state; Harness overwrites it from AuthorityStore.

In `shadow`, existing Pi/Host success responses remain compatible. In `enforce`, Park and Refuse return a stable typed error/status to Pi and project the same redacted code to Host. Gate and execution messages are emitted only after their RuntimeEvent commit; Host ingress and Pi commands therefore share the same `requested → dispatch_started → terminal` observable order. On every Pi connection, Harness subscribes while holding the bridge lock and replays the latest 64 store-derived current states before releasing it, so a pre-listener `ReconcileRequired` or a terminal committed while Pi was offline is visible after reconnect without trusting RuntimeDoc. The append broadcaster locates the first new ordered event rather than rescanning history. Connection epochs use checked increment and reject registration on exhaustion. A forged “approved” string, RuntimeDoc field or direct execution-shaped WebSocket object has no adapter and cannot create an outbox item.

## Verification strategy

The implementation is accepted only with deterministic evidence for:

- all Host typed, Pi WS, legacy AI-prefix and debug execution variants reaching the one coordinator, with streaming delta documented and tested as the bounded transient exception;
- exact manifest bytes/hash, invalid-profile startup failure, shadow default and irreversible enforce watermark;
- four permissions, unknown actions, principal/app scope and payload schema validation;
- one atomic ingress/gate/ack/park-or-execution frame and no unconditional Pi enqueue;
- capability-invalid accepted Host ingress producing one redacted rejection+ack without blocking the next producer sequence;
- stable execution identity and exactly one ExecutionRequested across duplicate delivery, restart and re-gate;
- typed Pi refusal terminating only a PiAgent waiter, leaving RuntimeDoc untouched and advancing FIFO; executor-kind routing prevents namespace collisions;
- real crash injection before dispatch, after DispatchStarted and after effect completion for ReplaySafe and AmbiguousExternalEffect executors;
- post-restart Pi status replay matching the bounded AuthorityStore projection and redacted reconcile code;
- RuntimeDoc deletion/forgery followed by projection rebuild;
- legacy launch/clear/debug/streaming behavior in default shadow mode;
- `enforce` proving Park/Refuse cannot reach Pi, Host mutation helpers or any executor;
- workspace, Node, agent-spec lifecycle, dependency/source-boundary and the existing S1–S4c recovery gates.

No visual Makepad UI test is required. Headless process tests and direct Automerge replicas remain the authoritative integration evidence.

## Scope boundary

S4d does not persist ReviewChain, accept approve/reject/defer/withdraw/expire, add reviewer principals, or append ExecutionRequested from an approval. It does not implement CFP Claims, Commitments, CfpUri, AppBundle manifests, OS sandboxing, distributed fencing, encrypted WAL, compaction or a general plugin executor. Those remain S4e or later work. The result is still a CFP-inspired local profile, not CFP v0.3 conformance.
