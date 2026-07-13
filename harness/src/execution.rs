#![allow(dead_code)] // Production executor registration and scheduling are wired in Task 8.

use std::fmt;

use shared::cfp_lite::{
    ExecutionBook, ExecutionState, ExecutionTransition, ExecutorKind, GateBindingSnapshotV1,
    GateBindingV1, RetryClass,
};
use tokio::sync::mpsc;

use crate::authority_store::{AuthorityStore, AuthorityStoreError};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ExecutionFailpoint {
    AfterExecutionRequested,
    AfterDispatchStarted,
    AfterEffectBeforeResult,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ExecutionFailpointConfig {
    failpoint: ExecutionFailpoint,
    target_action: String,
}

impl ExecutionFailpointConfig {
    fn matches(&self, failpoint: ExecutionFailpoint, action: &str) -> bool {
        self.failpoint == failpoint && self.target_action == action
    }
}

fn execution_failpoint_from_values(
    headless: Option<&str>,
    failpoint: Option<&str>,
    target_action: Option<&str>,
) -> Option<ExecutionFailpointConfig> {
    if headless != Some("1") {
        return None;
    }
    let failpoint = match failpoint? {
        "after_execution_requested" => ExecutionFailpoint::AfterExecutionRequested,
        "after_dispatch_started" => ExecutionFailpoint::AfterDispatchStarted,
        "after_effect_before_result" => ExecutionFailpoint::AfterEffectBeforeResult,
        _ => return None,
    };
    let target_action = target_action?;
    if target_action.is_empty() {
        return None;
    }
    Some(ExecutionFailpointConfig {
        failpoint,
        target_action: target_action.to_owned(),
    })
}

fn abort_at_execution_failpoint(failpoint: ExecutionFailpoint, action: &str) {
    let headless = std::env::var("HARNESS_HEADLESS").ok();
    let configured = std::env::var("A2APP_EXECUTION_FAILPOINT").ok();
    let target_action = std::env::var("A2APP_EXECUTION_TEST_EFFECT").ok();
    if execution_failpoint_from_values(
        headless.as_deref(),
        configured.as_deref(),
        target_action.as_deref(),
    )
    .is_some_and(|config| config.matches(failpoint, action))
    {
        if failpoint == ExecutionFailpoint::AfterEffectBeforeResult {
            // The real-process smoke observes the disposable RuntimeDoc effect
            // through a second samod replica before this exact headless-only
            // crash. Give that independent Tokio transport thread a bounded
            // propagation window without moving the terminal WAL seam.
            tokio::task::block_in_place(|| {
                std::thread::sleep(std::time::Duration::from_secs(1));
            });
        }
        std::process::abort();
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ExecutionWork {
    Query {
        execution_id: String,
        binding: GateBindingSnapshotV1,
    },
    Effect {
        execution_id: String,
        binding: GateBindingSnapshotV1,
    },
    Control {
        execution_id: String,
        binding: GateBindingSnapshotV1,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ExecutionFailure {
    code: String,
    reconcile: bool,
}

impl ExecutionFailure {
    pub(crate) fn new(code: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            reconcile: false,
        }
    }

    pub(crate) fn reconcile(code: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            reconcile: true,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ExecutionCompletion {
    pub(crate) execution_id: String,
    pub(crate) epoch: u64,
    pub(crate) result: Result<Option<String>, ExecutionFailure>,
}

#[derive(Debug)]
pub(crate) enum ExecutionRuntimeError {
    Store(AuthorityStoreError),
    InvalidAuthorityState(&'static str),
    ConnectionEpochExhausted,
}

impl fmt::Display for ExecutionRuntimeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(error) => error.fmt(formatter),
            Self::InvalidAuthorityState(message) => {
                write!(formatter, "invalid execution authority state: {message}")
            }
            Self::ConnectionEpochExhausted => {
                write!(formatter, "execution connection epoch exhausted")
            }
        }
    }
}

impl std::error::Error for ExecutionRuntimeError {}

impl From<AuthorityStoreError> for ExecutionRuntimeError {
    fn from(error: AuthorityStoreError) -> Self {
        Self::Store(error)
    }
}

pub(crate) struct ExecutionRuntime {
    sender: Option<mpsc::UnboundedSender<ExecutionWork>>,
    connection_epoch: u64,
    in_flight: Option<(String, u64)>,
}

pub(crate) struct PreparedExecution {
    execution_id: String,
    epoch: u64,
    work: ExecutionWork,
    sender: mpsc::UnboundedSender<ExecutionWork>,
}

pub(crate) struct ExecutionSendResult {
    execution_id: String,
    epoch: u64,
    sent: bool,
}

impl PreparedExecution {
    pub(crate) fn send(self) -> ExecutionSendResult {
        let sent = self.sender.send(self.work).is_ok();
        ExecutionSendResult {
            execution_id: self.execution_id,
            epoch: self.epoch,
            sent,
        }
    }
}

impl ExecutionRuntime {
    pub(crate) fn recover(store: &mut AuthorityStore) -> Result<Self, ExecutionRuntimeError> {
        let head = execution_head(store)?;
        if let Some(head) = head
            && head.state == ExecutionState::DispatchStarted
            && head.retry_class == RetryClass::AmbiguousExternalEffect
        {
            commit_terminal_transition(
                store,
                ExecutionTransition::ReconcileRequired {
                    execution_id: head.execution_id,
                    code: "restart-after-ambiguous-dispatch".into(),
                },
            )?;
        }
        Ok(Self {
            sender: None,
            connection_epoch: 0,
            in_flight: None,
        })
    }

    pub(crate) fn register_sender(
        &mut self,
        store: &mut AuthorityStore,
        sender: mpsc::UnboundedSender<ExecutionWork>,
    ) -> Result<u64, ExecutionRuntimeError> {
        let next_epoch = self
            .connection_epoch
            .checked_add(1)
            .ok_or(ExecutionRuntimeError::ConnectionEpochExhausted)?;
        if let Some((in_flight_id, _)) = &self.in_flight {
            let head =
                execution_head(store)?.ok_or(ExecutionRuntimeError::InvalidAuthorityState(
                    "in-flight execution is missing its durable outbox head",
                ))?;
            if head.execution_id != *in_flight_id || head.state != ExecutionState::DispatchStarted {
                return Err(ExecutionRuntimeError::InvalidAuthorityState(
                    "in-flight execution does not match the durable outbox head",
                ));
            }
            if head.retry_class == RetryClass::AmbiguousExternalEffect {
                commit_terminal_transition(
                    store,
                    ExecutionTransition::ReconcileRequired {
                        execution_id: head.execution_id,
                        code: "sender-replaced-after-ambiguous-dispatch".into(),
                    },
                )?;
            }
        }
        self.connection_epoch = next_epoch;
        self.sender = Some(sender);
        self.in_flight = None;
        Ok(self.connection_epoch)
    }

    pub(crate) fn flush(
        &mut self,
        store: &mut AuthorityStore,
    ) -> Result<(), ExecutionRuntimeError> {
        if let Some(prepared) = self.prepare(store)? {
            let result = prepared.send();
            self.finish_send(result);
        }
        Ok(())
    }

    pub(crate) fn prepare(
        &mut self,
        store: &mut AuthorityStore,
    ) -> Result<Option<PreparedExecution>, ExecutionRuntimeError> {
        if self.in_flight.is_some() || self.sender.is_none() {
            return Ok(None);
        }
        let Some(mut head) = execution_head(store)? else {
            return Ok(None);
        };
        if head.state == ExecutionState::Requested {
            abort_at_execution_failpoint(ExecutionFailpoint::AfterExecutionRequested, &head.action);
            store.commit_execution_transition(
                &store.fence(),
                ExecutionTransition::DispatchStarted {
                    execution_id: head.execution_id.clone(),
                },
            )?;
            head.state = ExecutionState::DispatchStarted;
        }
        if head.state != ExecutionState::DispatchStarted {
            return Err(ExecutionRuntimeError::InvalidAuthorityState(
                "execution outbox head is not dispatchable",
            ));
        }
        abort_at_execution_failpoint(ExecutionFailpoint::AfterDispatchStarted, &head.action);

        let work = execution_work(head.execution_id.clone(), head.binding)?;
        let epoch = self.connection_epoch;
        let execution_id = head.execution_id;
        self.in_flight = Some((execution_id.clone(), epoch));
        let sender = self.sender.as_ref().expect("sender checked above").clone();
        #[cfg(test)]
        store.test_record_execution_enqueue_attempt();
        Ok(Some(PreparedExecution {
            execution_id,
            epoch,
            work,
            sender,
        }))
    }

    pub(crate) fn finish_send(&mut self, result: ExecutionSendResult) {
        if !result.sent
            && self
                .in_flight
                .as_ref()
                .is_some_and(|(execution_id, epoch)| {
                    execution_id == &result.execution_id && *epoch == result.epoch
                })
        {
            self.in_flight = None;
        }
    }

    pub(crate) fn complete(
        &mut self,
        store: &mut AuthorityStore,
        completion: ExecutionCompletion,
    ) -> Result<bool, ExecutionRuntimeError> {
        if self
            .in_flight
            .as_ref()
            .map(|(execution_id, epoch)| (execution_id.as_str(), *epoch))
            != Some((completion.execution_id.as_str(), completion.epoch))
        {
            return Ok(false);
        }
        let head = execution_head(store)?.ok_or(ExecutionRuntimeError::InvalidAuthorityState(
            "matching completion is missing its durable outbox head",
        ))?;
        if head.execution_id != completion.execution_id {
            return Err(ExecutionRuntimeError::InvalidAuthorityState(
                "matching completion does not target the durable outbox head",
            ));
        }
        abort_at_execution_failpoint(ExecutionFailpoint::AfterEffectBeforeResult, &head.action);
        let transition = match completion.result {
            Ok(result_ref) => ExecutionTransition::ResultObserved {
                execution_id: completion.execution_id,
                result_ref,
            },
            Err(failure) if failure.reconcile => ExecutionTransition::ReconcileRequired {
                execution_id: completion.execution_id,
                code: failure.code,
            },
            Err(failure) => ExecutionTransition::Failed {
                execution_id: completion.execution_id,
                code: failure.code,
            },
        };
        commit_terminal_transition(store, transition)?;
        self.in_flight = None;
        Ok(true)
    }

    pub(crate) fn in_flight(&self) -> Option<(&str, u64)> {
        self.in_flight
            .as_ref()
            .map(|(execution_id, epoch)| (execution_id.as_str(), *epoch))
    }
}

fn commit_terminal_transition(
    store: &mut AuthorityStore,
    transition: ExecutionTransition,
) -> Result<(), ExecutionRuntimeError> {
    let execution_id = match &transition {
        ExecutionTransition::ResultObserved { execution_id, .. }
        | ExecutionTransition::Failed { execution_id, .. }
        | ExecutionTransition::ReconcileRequired { execution_id, .. } => execution_id.as_str(),
        ExecutionTransition::Request { .. } | ExecutionTransition::DispatchStarted { .. } => {
            return Err(ExecutionRuntimeError::InvalidAuthorityState(
                "terminal helper received a nonterminal transition",
            ));
        }
    };
    let linked_delivery = store.linked_pi_delivery_id(execution_id).map(str::to_owned);
    if let Some(delivery_id) = linked_delivery {
        store.commit_linked_pi_execution_transition(&store.fence(), &delivery_id, transition)?;
    } else {
        store.commit_execution_transition(&store.fence(), transition)?;
    }
    Ok(())
}

struct ExecutionHead {
    execution_id: String,
    binding: GateBindingSnapshotV1,
    action: String,
    state: ExecutionState,
    retry_class: RetryClass,
}

fn execution_head(store: &AuthorityStore) -> Result<Option<ExecutionHead>, ExecutionRuntimeError> {
    ExecutionBook::try_from_snapshot(store.state().execution_book.clone()).map_err(|_| {
        ExecutionRuntimeError::InvalidAuthorityState("execution book snapshot is invalid")
    })?;
    let Some(item) = store.state().execution_book.outbox.first() else {
        return Ok(None);
    };
    let binding = GateBindingV1::try_from_snapshot(item.binding.clone()).map_err(|_| {
        ExecutionRuntimeError::InvalidAuthorityState("execution binding snapshot is invalid")
    })?;
    let index = store
        .state()
        .execution_index
        .get(&item.execution_id)
        .copied()
        .ok_or(ExecutionRuntimeError::InvalidAuthorityState(
            "execution outbox head is missing its ledger index",
        ))?;
    let ledger = store.state().execution_book.ledger.get(index).ok_or(
        ExecutionRuntimeError::InvalidAuthorityState("execution ledger index is out of bounds"),
    )?;
    if ledger.execution_id != item.execution_id {
        return Err(ExecutionRuntimeError::InvalidAuthorityState(
            "execution ledger index targets another execution",
        ));
    }
    Ok(Some(ExecutionHead {
        execution_id: item.execution_id.clone(),
        binding: item.binding.clone(),
        action: binding.intent().action().to_owned(),
        state: ledger.state,
        retry_class: ledger.retry_class,
    }))
}

pub(crate) fn execution_work(
    execution_id: String,
    binding: GateBindingSnapshotV1,
) -> Result<ExecutionWork, ExecutionRuntimeError> {
    match binding.executor_kind {
        Some(ExecutorKind::RuntimeQuery) => Ok(ExecutionWork::Query {
            execution_id,
            binding,
        }),
        Some(ExecutorKind::Control) => Ok(ExecutionWork::Control {
            execution_id,
            binding,
        }),
        Some(
            ExecutorKind::RuntimeMutation | ExecutorKind::PiAgent | ExecutorKind::InteractiveDebug,
        ) => Ok(ExecutionWork::Effect {
            execution_id,
            binding,
        }),
        None => Err(ExecutionRuntimeError::InvalidAuthorityState(
            "execution outbox binding is missing an executor",
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use shared::cfp_lite::{
        ExecutionIntent, ExecutionState, ExecutionTransition, ExecutorKind, GateProfile, Principal,
        RetryClass,
    };

    use super::{
        ExecutionCompletion, ExecutionFailpoint, ExecutionFailure, ExecutionRuntime, ExecutionWork,
        execution_failpoint_from_values,
    };
    use crate::authority_store::{AuthorityStore, PolicyActivation};
    use crate::capability::{
        BUILTIN_MANIFEST_JSON, CapabilityRuntime, CommandIntent, PI_LOOPBACK_PRINCIPAL,
    };

    fn activate_shadow(store: &mut AuthorityStore) -> CapabilityRuntime {
        let runtime = CapabilityRuntime::from_parts("shadow", BUILTIN_MANIFEST_JSON).unwrap();
        assert_eq!(runtime.profile(), GateProfile::Shadow);
        store
            .activate_policy(
                &store.fence(),
                PolicyActivation {
                    profile: runtime.profile(),
                    manifest_hash: runtime.manifest_hash().to_owned(),
                },
                |_| unreachable!("fresh test store has no parked bindings"),
            )
            .unwrap();
        runtime
    }

    fn request(
        store: &mut AuthorityStore,
        runtime: &CapabilityRuntime,
        source_event_id: &str,
        action: &str,
        payload: serde_json::Value,
        app_id: &str,
    ) -> String {
        let command = CommandIntent {
            source_event_id: source_event_id.to_owned(),
            app_id: app_id.to_owned(),
            principal: Principal {
                id: PI_LOOPBACK_PRINCIPAL.to_owned(),
            },
            intent: ExecutionIntent::try_new(action, payload).unwrap(),
        };
        let plan = runtime.plan(command.clone()).unwrap();
        store
            .commit_gated_command(&store.fence(), command, plan)
            .unwrap()
    }

    fn ledger_state(store: &AuthorityStore, execution_id: &str) -> ExecutionState {
        let index = store.state().execution_index[execution_id];
        store.state().execution_book.ledger[index].state
    }

    fn assert_work(
        work: ExecutionWork,
        expected_id: &str,
        expected_executor: ExecutorKind,
        expected_retry: RetryClass,
    ) {
        let (execution_id, binding) = match (expected_executor, work) {
            (
                ExecutorKind::RuntimeQuery,
                ExecutionWork::Query {
                    execution_id,
                    binding,
                },
            ) => (execution_id, binding),
            (
                ExecutorKind::Control,
                ExecutionWork::Control {
                    execution_id,
                    binding,
                },
            ) => (execution_id, binding),
            (
                ExecutorKind::RuntimeMutation
                | ExecutorKind::PiAgent
                | ExecutorKind::InteractiveDebug,
                ExecutionWork::Effect {
                    execution_id,
                    binding,
                },
            ) => (execution_id, binding),
            (expected, actual) => {
                panic!("executor {expected:?} was mapped to the wrong work variant: {actual:?}")
            }
        };
        assert_eq!(execution_id, expected_id);
        assert_eq!(binding.executor_kind, Some(expected_executor));
        assert_eq!(binding.retry_class, Some(expected_retry));
    }

    #[test]
    fn test_execution_failpoint_is_exact_headless_and_action_bound() {
        for (value, expected) in [
            (
                "after_execution_requested",
                ExecutionFailpoint::AfterExecutionRequested,
            ),
            (
                "after_dispatch_started",
                ExecutionFailpoint::AfterDispatchStarted,
            ),
            (
                "after_effect_before_result",
                ExecutionFailpoint::AfterEffectBeforeResult,
            ),
        ] {
            let config = execution_failpoint_from_values(Some("1"), Some(value), Some("agent.ask"))
                .expect("exact headless failpoint values must be enabled");
            assert_eq!(config.failpoint, expected);
            assert!(config.matches(expected, "agent.ask"));
            assert!(!config.matches(expected, "agent.ask.extra"));
            let wrong_phase = if expected == ExecutionFailpoint::AfterExecutionRequested {
                ExecutionFailpoint::AfterDispatchStarted
            } else {
                ExecutionFailpoint::AfterExecutionRequested
            };
            assert!(!config.matches(wrong_phase, "agent.ask"));
        }

        for (headless, failpoint, target) in [
            (None, Some("after_execution_requested"), Some("app.clear")),
            (
                Some("0"),
                Some("after_execution_requested"),
                Some("app.clear"),
            ),
            (
                Some("true"),
                Some("after_execution_requested"),
                Some("app.clear"),
            ),
            (
                Some("1 "),
                Some("after_execution_requested"),
                Some("app.clear"),
            ),
            (Some("1"), None, Some("app.clear")),
            (Some("1"), Some(""), Some("app.clear")),
            (
                Some("1"),
                Some("after_execution_requested "),
                Some("app.clear"),
            ),
            (Some("1"), Some("unknown"), Some("app.clear")),
            (Some("1"), Some("after_execution_requested"), None),
            (Some("1"), Some("after_execution_requested"), Some("")),
        ] {
            assert_eq!(
                execution_failpoint_from_values(headless, failpoint, target),
                None,
                "non-exact or incomplete execution failpoint must fail closed"
            );
        }
    }

    #[test]
    fn test_execution_outbox_completion_and_fifo_contract() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let runtime_policy = activate_shadow(&mut store);
        let query_id = request(
            &mut store,
            &runtime_policy,
            "source:execution:query",
            "runtime.get_doc",
            serde_json::json!({}),
            "runtime",
        );
        let effect_id = request(
            &mut store,
            &runtime_policy,
            "source:execution:effect",
            "app.clear",
            serde_json::json!({}),
            "app:execution",
        );
        let control_id = request(
            &mut store,
            &runtime_policy,
            "source:execution:control",
            "harness.exit",
            serde_json::json!({}),
            "harness",
        );

        let mut runtime = ExecutionRuntime::recover(&mut store).unwrap();
        let before_no_sender = store.state().clone();
        let wal_before_no_sender = fs::read(directory.path().join("authority.wal")).unwrap();
        runtime.flush(&mut store).unwrap();
        assert_eq!(store.state(), &before_no_sender);
        assert_eq!(
            fs::read(directory.path().join("authority.wal")).unwrap(),
            wal_before_no_sender
        );

        let (closed_tx, closed_rx) = tokio::sync::mpsc::unbounded_channel();
        drop(closed_rx);
        let closed_epoch = runtime.register_sender(&mut store, closed_tx).unwrap();
        store.test_clear_io_trace();
        runtime.flush(&mut store).unwrap();
        assert_eq!(
            ledger_state(&store, &query_id),
            ExecutionState::DispatchStarted
        );
        assert_eq!(runtime.in_flight(), None);
        let trace = store.test_io_trace();
        let marker_write = trace
            .iter()
            .position(|stage| *stage == "marker_write")
            .unwrap();
        let marker_sync = trace
            .iter()
            .position(|stage| *stage == "commit_sync")
            .unwrap();
        let memory_install = trace
            .iter()
            .position(|stage| *stage == "memory_install")
            .unwrap();
        let enqueue_attempt = trace
            .iter()
            .position(|stage| *stage == "execution_enqueue_attempt")
            .unwrap();
        assert!(
            marker_write < marker_sync
                && marker_sync < memory_install
                && memory_install < enqueue_attempt,
            "DispatchStarted must commit and install before executor enqueue: {trace:?}"
        );

        let generation_after_closed_send = store.state().generation;
        let (query_tx, mut query_rx) = tokio::sync::mpsc::unbounded_channel();
        let query_epoch = runtime.register_sender(&mut store, query_tx).unwrap();
        assert!(query_epoch > closed_epoch);
        runtime.flush(&mut store).unwrap();
        assert_eq!(store.state().generation, generation_after_closed_send);
        assert_work(
            query_rx.try_recv().unwrap(),
            &query_id,
            ExecutorKind::RuntimeQuery,
            RetryClass::ReplaySafe,
        );
        assert_eq!(runtime.in_flight(), Some((query_id.as_str(), query_epoch)));

        let pending_before = store.state().clone();
        runtime.flush(&mut store).unwrap();
        assert!(
            query_rx.try_recv().is_err(),
            "only one work item may be in flight"
        );
        assert_eq!(store.state(), &pending_before);

        let generation_before_replay_safe_replacement = store.state().generation;
        let (replacement_query_tx, mut replacement_query_rx) =
            tokio::sync::mpsc::unbounded_channel();
        let replacement_query_epoch = runtime
            .register_sender(&mut store, replacement_query_tx)
            .unwrap();
        assert!(replacement_query_epoch > query_epoch);
        assert_eq!(
            store.state().generation,
            generation_before_replay_safe_replacement,
            "replacing a ReplaySafe in-flight sender must preserve its durable DispatchStarted"
        );
        assert_eq!(runtime.in_flight(), None);

        runtime.flush(&mut store).unwrap();
        assert_work(
            replacement_query_rx.try_recv().unwrap(),
            &query_id,
            ExecutorKind::RuntimeQuery,
            RetryClass::ReplaySafe,
        );
        let stale_before = store.state().clone();
        let stale_wal = fs::read(directory.path().join("authority.wal")).unwrap();
        let stale_in_flight = runtime
            .in_flight()
            .map(|(execution_id, epoch)| (execution_id.to_owned(), epoch));
        runtime
            .complete(
                &mut store,
                ExecutionCompletion {
                    execution_id: query_id.clone(),
                    epoch: query_epoch,
                    result: Ok(Some("stale-result".into())),
                },
            )
            .unwrap();
        assert_eq!(store.state(), &stale_before);
        assert_eq!(
            fs::read(directory.path().join("authority.wal")).unwrap(),
            stale_wal
        );
        assert_eq!(
            runtime
                .in_flight()
                .map(|(execution_id, epoch)| (execution_id.to_owned(), epoch)),
            stale_in_flight
        );

        runtime
            .complete(
                &mut store,
                ExecutionCompletion {
                    execution_id: query_id.clone(),
                    epoch: replacement_query_epoch,
                    result: Ok(Some("query-result".into())),
                },
            )
            .unwrap();
        assert_eq!(
            ledger_state(&store, &query_id),
            ExecutionState::ResultObserved
        );
        assert_eq!(
            store.state().execution_book.outbox[0].execution_id,
            effect_id
        );
        assert_eq!(runtime.in_flight(), None);

        let terminal_before_duplicate = store.state().clone();
        let terminal_wal_before_duplicate =
            fs::read(directory.path().join("authority.wal")).unwrap();
        runtime
            .complete(
                &mut store,
                ExecutionCompletion {
                    execution_id: query_id.clone(),
                    epoch: replacement_query_epoch,
                    result: Ok(None),
                },
            )
            .unwrap();
        assert_eq!(store.state(), &terminal_before_duplicate);
        assert_eq!(
            fs::read(directory.path().join("authority.wal")).unwrap(),
            terminal_wal_before_duplicate
        );

        let (effect_tx, mut effect_rx) = tokio::sync::mpsc::unbounded_channel();
        let effect_epoch = runtime.register_sender(&mut store, effect_tx).unwrap();
        runtime.flush(&mut store).unwrap();
        assert_work(
            effect_rx.try_recv().unwrap(),
            &effect_id,
            ExecutorKind::RuntimeMutation,
            RetryClass::ReplaySafe,
        );
        runtime
            .complete(
                &mut store,
                ExecutionCompletion {
                    execution_id: effect_id.clone(),
                    epoch: effect_epoch,
                    result: Err(ExecutionFailure::new("executor-failed")),
                },
            )
            .unwrap();
        assert_eq!(ledger_state(&store, &effect_id), ExecutionState::Failed);
        assert_eq!(
            store.state().execution_book.outbox[0].execution_id,
            control_id
        );

        let (control_tx, mut control_rx) = tokio::sync::mpsc::unbounded_channel();
        let control_epoch = runtime.register_sender(&mut store, control_tx).unwrap();
        runtime.flush(&mut store).unwrap();
        assert_work(
            control_rx.try_recv().unwrap(),
            &control_id,
            ExecutorKind::Control,
            RetryClass::ReplaySafe,
        );
        runtime
            .complete(
                &mut store,
                ExecutionCompletion {
                    execution_id: control_id.clone(),
                    epoch: control_epoch,
                    result: Ok(None),
                },
            )
            .unwrap();
        assert!(store.state().execution_book.outbox.is_empty());
        assert_eq!(
            ledger_state(&store, &control_id),
            ExecutionState::ResultObserved
        );

        drop(runtime);
        let terminal_state = store.state().clone();
        drop(store);
        let mut reopened = AuthorityStore::open(directory.path()).unwrap();
        assert_eq!(reopened.state(), &terminal_state);
        let recovered = ExecutionRuntime::recover(&mut reopened).unwrap();
        assert_eq!(recovered.in_flight(), None);

        let replay_directory = tempfile::tempdir().unwrap();
        let mut replay_store = AuthorityStore::open(replay_directory.path()).unwrap();
        let replay_policy = activate_shadow(&mut replay_store);
        let replay_id = request(
            &mut replay_store,
            &replay_policy,
            "source:restart:replay-safe",
            "runtime.get_doc",
            serde_json::json!({}),
            "runtime",
        );
        let mut before_restart = ExecutionRuntime::recover(&mut replay_store).unwrap();
        let (replay_tx, mut replay_rx) = tokio::sync::mpsc::unbounded_channel();
        before_restart
            .register_sender(&mut replay_store, replay_tx)
            .unwrap();
        before_restart.flush(&mut replay_store).unwrap();
        assert_work(
            replay_rx.try_recv().unwrap(),
            &replay_id,
            ExecutorKind::RuntimeQuery,
            RetryClass::ReplaySafe,
        );
        drop(before_restart);
        drop(replay_rx);
        drop(replay_store);

        let mut replay_store = AuthorityStore::open(replay_directory.path()).unwrap();
        let generation_before_recover = replay_store.state().generation;
        let mut after_restart = ExecutionRuntime::recover(&mut replay_store).unwrap();
        assert_eq!(replay_store.state().generation, generation_before_recover);
        assert_eq!(
            ledger_state(&replay_store, &replay_id),
            ExecutionState::DispatchStarted
        );
        let (retry_tx, mut retry_rx) = tokio::sync::mpsc::unbounded_channel();
        after_restart
            .register_sender(&mut replay_store, retry_tx)
            .unwrap();
        after_restart.flush(&mut replay_store).unwrap();
        assert_work(
            retry_rx.try_recv().unwrap(),
            &replay_id,
            ExecutorKind::RuntimeQuery,
            RetryClass::ReplaySafe,
        );

        let mixed_directory = tempfile::tempdir().unwrap();
        let mut mixed_store = AuthorityStore::open(mixed_directory.path()).unwrap();
        let mixed_policy = activate_shadow(&mut mixed_store);
        let ambiguous_id = request(
            &mut mixed_store,
            &mixed_policy,
            "source:restart:ambiguous",
            "host.debug.click",
            serde_json::json!({"params": "{\"x\":10,\"y\":20}"}),
            "app:restart",
        );
        let retryable_id = request(
            &mut mixed_store,
            &mixed_policy,
            "source:restart:next-replay-safe",
            "app.clear",
            serde_json::json!({}),
            "app:restart",
        );
        let mut mixed_runtime = ExecutionRuntime::recover(&mut mixed_store).unwrap();
        let (closed_ambiguous_tx, closed_ambiguous_rx) = tokio::sync::mpsc::unbounded_channel();
        drop(closed_ambiguous_rx);
        let closed_ambiguous_epoch = mixed_runtime
            .register_sender(&mut mixed_store, closed_ambiguous_tx)
            .unwrap();
        mixed_runtime.flush(&mut mixed_store).unwrap();
        assert_eq!(mixed_runtime.in_flight(), None);
        assert_eq!(
            ledger_state(&mixed_store, &ambiguous_id),
            ExecutionState::DispatchStarted
        );
        let generation_after_proven_send_failure = mixed_store.state().generation;
        let (ambiguous_tx, mut ambiguous_rx) = tokio::sync::mpsc::unbounded_channel();
        let ambiguous_epoch = mixed_runtime
            .register_sender(&mut mixed_store, ambiguous_tx)
            .unwrap();
        assert!(ambiguous_epoch > closed_ambiguous_epoch);
        mixed_runtime.flush(&mut mixed_store).unwrap();
        assert_eq!(
            mixed_store.state().generation,
            generation_after_proven_send_failure,
            "same-process retry must not forge a second DispatchStarted fact"
        );
        assert_work(
            ambiguous_rx.try_recv().unwrap(),
            &ambiguous_id,
            ExecutorKind::InteractiveDebug,
            RetryClass::AmbiguousExternalEffect,
        );
        drop(mixed_runtime);
        drop(ambiguous_rx);
        drop(mixed_store);

        let mut mixed_store = AuthorityStore::open(mixed_directory.path()).unwrap();
        let generation_before_reconciliation = mixed_store.state().generation;
        let mut mixed_runtime = ExecutionRuntime::recover(&mut mixed_store).unwrap();
        assert_eq!(
            mixed_store.state().generation,
            generation_before_reconciliation + 1
        );
        assert_eq!(
            ledger_state(&mixed_store, &ambiguous_id),
            ExecutionState::ReconcileRequired
        );
        assert_eq!(
            ledger_state(&mixed_store, &retryable_id),
            ExecutionState::Requested
        );
        assert_eq!(
            mixed_store.state().execution_book.outbox[0].execution_id,
            retryable_id
        );
        let (mixed_tx, mut mixed_rx) = tokio::sync::mpsc::unbounded_channel();
        mixed_runtime
            .register_sender(&mut mixed_store, mixed_tx)
            .unwrap();
        mixed_runtime.flush(&mut mixed_store).unwrap();
        assert_work(
            mixed_rx.try_recv().unwrap(),
            &retryable_id,
            ExecutorKind::RuntimeMutation,
            RetryClass::ReplaySafe,
        );

        let replacement_directory = tempfile::tempdir().unwrap();
        let mut replacement_store = AuthorityStore::open(replacement_directory.path()).unwrap();
        let replacement_policy = activate_shadow(&mut replacement_store);
        let replacement_ambiguous_id = request(
            &mut replacement_store,
            &replacement_policy,
            "source:replacement:ambiguous",
            "host.debug.click",
            serde_json::json!({"params": "{\"x\":30,\"y\":40}"}),
            "app:replacement",
        );
        let mut replacement_runtime = ExecutionRuntime::recover(&mut replacement_store).unwrap();
        let (old_effect_tx, mut old_effect_rx) = tokio::sync::mpsc::unbounded_channel();
        let old_effect_epoch = replacement_runtime
            .register_sender(&mut replacement_store, old_effect_tx)
            .unwrap();
        replacement_runtime.flush(&mut replacement_store).unwrap();
        assert_work(
            old_effect_rx.try_recv().unwrap(),
            &replacement_ambiguous_id,
            ExecutorKind::InteractiveDebug,
            RetryClass::AmbiguousExternalEffect,
        );

        let (new_effect_tx, mut new_effect_rx) = tokio::sync::mpsc::unbounded_channel();
        let new_effect_epoch = replacement_runtime
            .register_sender(&mut replacement_store, new_effect_tx)
            .unwrap();
        assert!(new_effect_epoch > old_effect_epoch);
        assert_eq!(
            ledger_state(&replacement_store, &replacement_ambiguous_id),
            ExecutionState::ReconcileRequired
        );
        assert!(replacement_store.state().execution_book.outbox.is_empty());
        replacement_runtime.flush(&mut replacement_store).unwrap();
        assert!(
            new_effect_rx.try_recv().is_err(),
            "sender replacement must not replay an uncertain ambiguous effect"
        );
        let replacement_state = replacement_store.state().clone();
        let replacement_wal = fs::read(replacement_directory.path().join("authority.wal")).unwrap();
        replacement_runtime
            .complete(
                &mut replacement_store,
                ExecutionCompletion {
                    execution_id: replacement_ambiguous_id,
                    epoch: old_effect_epoch,
                    result: Ok(None),
                },
            )
            .unwrap();
        assert_eq!(replacement_store.state(), &replacement_state);
        assert_eq!(
            fs::read(replacement_directory.path().join("authority.wal")).unwrap(),
            replacement_wal,
            "completion from the replaced epoch must have zero durable mutation"
        );

        let linked_directory = tempfile::tempdir().unwrap();
        let mut linked_store = AuthorityStore::open(linked_directory.path()).unwrap();
        let linked_policy = activate_shadow(&mut linked_store);
        let linked = linked_store
            .commit_gated_ingress(
                &linked_store.fence(),
                Principal {
                    id: "transport:makepad-host:linked-recovery".into(),
                },
                shared::cfp_lite::RawIngressItem {
                    protocol: "cfp-lite/0.1".into(),
                    producer_id: "makepad-host:linked-recovery".into(),
                    producer_sequence: 1,
                    ingress_id: "makepad-host:linked-recovery:1".into(),
                    request_id: "makepad-host:linked-recovery:1".into(),
                    app_id: "app:linked-recovery".into(),
                    claimed_actor: None,
                    action: "agent.ask".into(),
                    payload_json: r#"{"message":"uncertain"}"#.into(),
                    created_at: "1700000000001".into(),
                },
                |accepted| {
                    Ok(linked_policy
                        .plan(crate::ingress::command_from_accepted_for_test(accepted))
                        .unwrap())
                },
            )
            .unwrap();
        let linked_execution_id = linked.execution_ids[0].clone();
        linked_store
            .commit_execution_transition(
                &linked_store.fence(),
                ExecutionTransition::DispatchStarted {
                    execution_id: linked_execution_id.clone(),
                },
            )
            .unwrap();
        assert_eq!(linked_store.state().pi_outbox.len(), 1);
        drop(linked_store);

        let mut linked_store = AuthorityStore::open(linked_directory.path()).unwrap();
        ExecutionRuntime::recover(&mut linked_store)
            .expect("linked uncertain Pi delivery must reconcile atomically");
        assert!(linked_store.state().pi_outbox.is_empty());
        assert_eq!(
            ledger_state(&linked_store, &linked_execution_id),
            ExecutionState::ReconcileRequired
        );
        let linked_state = linked_store.state().clone();
        drop(linked_store);
        assert_eq!(
            AuthorityStore::open(linked_directory.path())
                .unwrap()
                .state(),
            &linked_state,
            "linked removal and reconciliation must replay as one durable frame"
        );
    }
}
