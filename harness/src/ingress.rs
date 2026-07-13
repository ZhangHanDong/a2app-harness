use std::collections::BTreeMap;
use std::fmt;
#[cfg(test)]
use std::sync::Arc;

use automerge::transaction::Transactable;
use automerge::{Automerge, ObjType, ROOT, ReadDoc, Value};
use serde::{Deserialize, Serialize};
use shared::cfp_lite::{
    AcceptedIngress, GateProfile, IngressOutcome, IngressState, IngressStreamKey,
    IngressTerminalFact, Principal, canonical_json, plan_ingress,
};
use shared::{IngressAck, NotifyInboxItem};

use crate::authority_store::{
    AuthorityIngressError, AuthorityState, AuthorityStore, AuthorityStoreError,
};
#[cfg(test)]
use crate::authority_store::{GatedIngressCommit, PolicyActivation};
use crate::capability::{BUILTIN_MANIFEST_JSON, CapabilityRuntime, CommandIntent};

pub(crate) const ACK_RETENTION: u64 = 32;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct InteractionProposed {
    #[serde(rename = "type")]
    pub(crate) event_type: String,
    pub(crate) protocol: String,
    pub(crate) event_id: String,
    pub(crate) request_id: String,
    pub(crate) parent_event_id: Option<String>,
    pub(crate) app_id: String,
    pub(crate) claimed_actor: Option<shared::cfp_lite::ClaimedActor>,
    pub(crate) action: String,
    pub(crate) payload: serde_json::Value,
    pub(crate) created_at: String,
    pub(crate) producer_id: String,
    pub(crate) producer_sequence: u64,
    pub(crate) transport_principal_id: String,
    pub(crate) intent_hash: String,
}

impl From<&AcceptedIngress> for InteractionProposed {
    fn from(accepted: &AcceptedIngress) -> Self {
        let item = accepted.item();
        Self {
            event_type: "interaction.proposed".to_owned(),
            protocol: item.protocol().to_owned(),
            event_id: item.ingress_id().to_owned(),
            request_id: item.request_id().to_owned(),
            parent_event_id: None,
            app_id: item.app_id().to_owned(),
            claimed_actor: item.claimed_actor().cloned(),
            action: item.action().to_owned(),
            payload: item.payload().clone(),
            created_at: item.created_at().to_owned(),
            producer_id: item.producer_id().to_owned(),
            producer_sequence: item.producer_sequence(),
            transport_principal_id: accepted.principal().id.clone(),
            intent_hash: accepted.intent().intent_hash().to_owned(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum EncodeError {
    Json(String),
    #[cfg(test)]
    Injected(String),
}

impl fmt::Display for EncodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Json(message) => {
                write!(formatter, "typed interaction encoding failed: {message}")
            }
            #[cfg(test)]
            Self::Injected(message) => write!(formatter, "injected encoding failure: {message}"),
        }
    }
}

impl std::error::Error for EncodeError {}

pub(crate) fn encode_interaction_proposed(
    accepted: &AcceptedIngress,
) -> Result<String, EncodeError> {
    let value = serde_json::to_value(InteractionProposed::from(accepted))
        .map_err(|error| EncodeError::Json(error.to_string()))?;
    Ok(canonical_json(&value))
}

pub(crate) fn command_from_accepted(accepted: &AcceptedIngress) -> CommandIntent {
    CommandIntent {
        source_event_id: crate::authority_store::ingress_command_source_id(accepted),
        app_id: accepted.item().app_id().to_owned(),
        principal: accepted.principal().clone(),
        intent: accepted.intent().clone(),
    }
}

#[cfg(test)]
pub(crate) fn command_from_accepted_for_test(accepted: &AcceptedIngress) -> CommandIntent {
    command_from_accepted(accepted)
}

/// Establishes the one deterministic wire order used before reducing a CRDT
/// snapshot. AuthorityStore still commits each item independently, so a later
/// item cannot leak into an earlier item's durable transaction.
pub(crate) fn sort_notify_items_deterministically(items: &mut [NotifyInboxItem]) {
    items.sort_by(|left, right| {
        left.producer_id
            .cmp(&right.producer_id)
            .then(left.producer_sequence.cmp(&right.producer_sequence))
            .then(left.ingress_id.cmp(&right.ingress_id))
    });
}

#[cfg(test)]
pub(crate) type EncodeFn =
    Arc<dyn Fn(&AcceptedIngress) -> Result<String, EncodeError> + Send + Sync>;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct AckProjection {
    cursors: BTreeMap<IngressStreamKey, u64>,
}

impl AckProjection {
    pub(crate) fn from_authority_state(state: &AuthorityState) -> Self {
        let cursors = state
            .ack_cursors
            .iter()
            .flat_map(|(principal_id, producers)| {
                producers.iter().filter_map(move |(producer_id, cursor)| {
                    (*cursor != 0).then_some((
                        IngressStreamKey {
                            principal_id: principal_id.clone(),
                            producer_id: producer_id.clone(),
                        },
                        *cursor,
                    ))
                })
            })
            .collect();
        Self { cursors }
    }

    #[cfg(test)]
    pub(crate) fn observe(&mut self, outcomes: &[IngressOutcome]) {
        for outcome in outcomes {
            let (stream_key, ack_cursor_after) = outcome_cursor(outcome);
            if ack_cursor_after == 0 {
                continue;
            }
            self.cursors
                .entry(stream_key.clone())
                .and_modify(|cursor| *cursor = (*cursor).max(ack_cursor_after))
                .or_insert(ack_cursor_after);
        }
    }

    pub(crate) fn cursor(&self, principal_id: &str, producer_id: &str) -> u64 {
        self.cursors
            .get(&IngressStreamKey {
                principal_id: principal_id.to_owned(),
                producer_id: producer_id.to_owned(),
            })
            .copied()
            .unwrap_or(0)
    }

    fn acks(&self) -> Vec<IngressAck> {
        self.cursors
            .iter()
            .map(|(key, through_sequence)| IngressAck {
                transport_principal_id: key.principal_id.clone(),
                producer_id: key.producer_id.clone(),
                through_sequence: *through_sequence,
            })
            .collect()
    }
}

#[cfg(test)]
fn outcome_cursor(outcome: &IngressOutcome) -> (&IngressStreamKey, u64) {
    match outcome {
        IngressOutcome::Accepted {
            stream_key,
            ack_cursor_after,
            ..
        }
        | IngressOutcome::Rejected {
            stream_key,
            ack_cursor_after,
            ..
        }
        | IngressOutcome::Buffered {
            stream_key,
            ack_cursor_after,
            ..
        }
        | IngressOutcome::Duplicate {
            stream_key,
            ack_cursor_after,
            ..
        }
        | IngressOutcome::Conflict {
            stream_key,
            ack_cursor_after,
            ..
        } => (stream_key, *ack_cursor_after),
    }
}

#[cfg(test)]
pub(crate) fn gc_candidate_indices(
    items: &[NotifyInboxItem],
    transport_principal_id: &str,
    projection: &AckProjection,
    retention: u64,
) -> Vec<usize> {
    if retention == 0 {
        return Vec::new();
    }

    items
        .iter()
        .enumerate()
        .filter_map(|(index, item)| {
            should_gc_item(item, transport_principal_id, projection, retention).then_some(index)
        })
        .collect()
}

fn should_gc_item(
    item: &NotifyInboxItem,
    transport_principal_id: &str,
    projection: &AckProjection,
    retention: u64,
) -> bool {
    let cursor = projection.cursor(transport_principal_id, &item.producer_id);
    let first_retained = cursor.saturating_sub(retention.saturating_sub(1));
    cursor != 0 && item.producer_sequence <= cursor && item.producer_sequence < first_retained
}

struct IndexedNotifyItem {
    list_index: usize,
    item: NotifyInboxItem,
}

fn notify_items_object(document: &Automerge) -> Result<automerge::ObjId, IngressDocumentError> {
    let Some((notify_value, notify_items_obj)) = document
        .get(&ROOT, "notify_items")
        .map_err(|error| IngressDocumentError::Read(error.to_string()))?
    else {
        return Err(IngressDocumentError::MissingNotifyItems);
    };
    if !matches!(notify_value, Value::Object(ObjType::List)) {
        return Err(IngressDocumentError::NotifyItemsIsNotAList);
    }
    Ok(notify_items_obj)
}

fn hydrate_notify_items_tolerant(
    document: &Automerge,
    notify_items_obj: &automerge::ObjId,
) -> Vec<IndexedNotifyItem> {
    (0..document.length(notify_items_obj))
        .filter_map(|list_index| {
            match autosurgeon::hydrate_prop::<_, NotifyInboxItem, _, _>(
                document,
                notify_items_obj,
                list_index,
            ) {
                Ok(item) => Some(IndexedNotifyItem { list_index, item }),
                Err(error) => {
                    eprintln!(
                        "[harness] quarantined malformed ingress list element at index {list_index}: {error}"
                    );
                    None
                }
            }
        })
        .collect()
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum IngressDocumentError {
    MissingNotifyItems,
    NotifyItemsIsNotAList,
    Read(String),
    Reconcile(String),
}

impl fmt::Display for IngressDocumentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingNotifyItems => write!(formatter, "ingress document has no notify_items"),
            Self::NotifyItemsIsNotAList => write!(formatter, "notify_items is not a list"),
            Self::Read(message) => write!(formatter, "ingress document read failed: {message}"),
            Self::Reconcile(message) => write!(formatter, "ingress projection failed: {message}"),
        }
    }
}

impl std::error::Error for IngressDocumentError {}

pub(crate) fn project_ack_and_gc(
    document: &mut Automerge,
    projection: &AckProjection,
    transport_principal_id: &str,
    retention: u64,
) -> Result<(), IngressDocumentError> {
    let notify_items_obj = notify_items_object(document)?;
    let indexed_items = hydrate_notify_items_tolerant(document, &notify_items_obj);
    let mut gc_indices = indexed_items
        .iter()
        .filter_map(|indexed| {
            should_gc_item(&indexed.item, transport_principal_id, projection, retention)
                .then_some(indexed.list_index)
        })
        .collect::<Vec<_>>();
    gc_indices.sort_unstable_by(|left, right| right.cmp(left));
    let acks = projection.acks();

    let mut tx = document.transaction();
    autosurgeon::reconcile_prop(&mut tx, ROOT, "acks", &acks)
        .map_err(|error| IngressDocumentError::Reconcile(error.to_string()))?;
    for index in gc_indices {
        tx.delete(&notify_items_obj, index)
            .map_err(|error| IngressDocumentError::Reconcile(error.to_string()))?;
    }
    tx.commit();
    Ok(())
}

pub(crate) struct IngressRuntime {
    principal: Principal,
    capability_runtime: CapabilityRuntime,
    observe_commands: Vec<ObserveIngressCommand>,
    abort_after_first_event_commit: bool,
    failpoint_triggered: bool,
    #[cfg(test)]
    test_item_count: usize,
    #[cfg(test)]
    test_fail_on_item: Option<usize>,
    #[cfg(test)]
    test_projection_failures_remaining: usize,
}

pub(crate) struct ObserveIngressCommand {
    pub(crate) command: CommandIntent,
    pub(crate) external_source_event_id: String,
    pub(crate) body: String,
}

fn after_ingress_commit_failpoint_enabled(headless: bool, value: Option<&str>) -> bool {
    headless && value == Some("after_ingress_commit")
}

impl IngressRuntime {
    pub(crate) fn new(transport_principal_id: impl Into<String>, headless: bool) -> Self {
        let capability_runtime = CapabilityRuntime::from_parts("shadow", BUILTIN_MANIFEST_JSON)
            .expect("built-in Shadow capability policy must be valid");
        Self::with_capability(transport_principal_id, headless, capability_runtime)
    }

    pub(crate) fn with_capability(
        transport_principal_id: impl Into<String>,
        headless: bool,
        capability_runtime: CapabilityRuntime,
    ) -> Self {
        Self {
            principal: Principal {
                id: transport_principal_id.into(),
            },
            capability_runtime,
            observe_commands: Vec::new(),
            abort_after_first_event_commit: after_ingress_commit_failpoint_enabled(
                headless,
                std::env::var("A2APP_AUTHORITY_FAILPOINT").ok().as_deref(),
            ),
            failpoint_triggered: false,
            #[cfg(test)]
            test_item_count: 0,
            #[cfg(test)]
            test_fail_on_item: None,
            #[cfg(test)]
            test_projection_failures_remaining: 0,
        }
    }

    #[cfg(test)]
    pub(crate) fn test_enable_shadow_gating(&mut self, store: &mut AuthorityStore) {
        let runtime = CapabilityRuntime::from_parts("shadow", BUILTIN_MANIFEST_JSON)
            .expect("built-in Shadow capability policy must be valid");
        store
            .activate_policy(
                &store.fence(),
                PolicyActivation {
                    profile: runtime.profile(),
                    manifest_hash: runtime.manifest_hash().to_owned(),
                },
                |_| unreachable!("initial test policy activation has no parked bindings"),
            )
            .expect("test Shadow capability policy must activate");
        self.capability_runtime = runtime;
    }

    #[cfg(test)]
    pub(crate) fn test_commit_gated_raw(
        &self,
        store: &mut AuthorityStore,
        raw: shared::cfp_lite::RawIngressItem,
    ) -> Result<GatedIngressCommit, AuthorityStoreError> {
        store.commit_gated_ingress_with_review(
            &store.fence(),
            self.principal.clone(),
            raw,
            crate::review_proposal_context(),
            |accepted| {
                Ok(self
                    .capability_runtime
                    .plan(command_from_accepted_for_test(accepted))
                    .expect("built-in test command must have a valid gate plan"))
            },
        )
    }

    #[cfg(test)]
    pub(crate) fn test_fail_on_item(&mut self, item_number: usize) {
        assert!(item_number > 0);
        self.test_item_count = 0;
        self.test_fail_on_item = Some(item_number);
    }

    #[cfg(test)]
    pub(crate) fn test_fail_next_projections(&mut self, count: usize) {
        self.test_projection_failures_remaining = count;
    }

    pub(crate) fn process_snapshot(
        &mut self,
        store: &mut AuthorityStore,
        mut items: Vec<NotifyInboxItem>,
    ) -> Result<Vec<IngressOutcome>, AuthorityIngressError> {
        sort_notify_items_deterministically(&mut items);
        #[cfg(test)]
        {
            self.test_item_count = 0;
        }

        let mut all_outcomes = Vec::new();
        for item in items {
            #[cfg(test)]
            {
                self.test_item_count += 1;
                if self.test_fail_on_item == Some(self.test_item_count) {
                    return Err(AuthorityIngressError::Encode(EncodeError::Injected(
                        format!("test failure on ingress item {}", self.test_item_count),
                    )));
                }
            }
            let raw: shared::cfp_lite::RawIngressItem = item.into();
            let ingress = IngressState::try_from_snapshot(store.state().ingress_state.clone())
                .map_err(|error| {
                    AuthorityIngressError::Store(AuthorityStoreError::policy_regate(format!(
                        "invalid ingress snapshot during gated planning: {error:?}"
                    )))
                })?;
            let transition = match plan_ingress(&ingress, self.principal.clone(), raw.clone()) {
                Ok(transition) => transition,
                Err(error) => {
                    eprintln!(
                        "[harness] quarantined unbindable ingress item: {:?} {:?}",
                        error.code, error.field
                    );
                    continue;
                }
            };
            if self.capability_runtime.profile() == GateProfile::Observe {
                let commands = transition
                    .terminal_facts
                    .iter()
                    .filter_map(|fact| match fact {
                        IngressTerminalFact::Accepted(accepted) => Some(ObserveIngressCommand {
                            command: command_from_accepted(accepted),
                            external_source_event_id: accepted.item().ingress_id().to_owned(),
                            body: encode_interaction_proposed(accepted).ok()?,
                        }),
                        IngressTerminalFact::Rejected(_) => None,
                    })
                    .collect::<Vec<_>>();
                match store.commit_ingress(&store.fence(), self.principal.clone(), raw) {
                    Ok(result) => {
                        let appended_runtime_event = !result.appended_event_ids.is_empty();
                        all_outcomes.extend(result.outcomes);
                        self.observe_commands.extend(commands);
                        if appended_runtime_event
                            && self.abort_after_first_event_commit
                            && !self.failpoint_triggered
                        {
                            self.failpoint_triggered = true;
                            eprintln!(
                                "[harness] aborting at guarded after_ingress_commit failpoint"
                            );
                            std::process::abort();
                        }
                    }
                    Err(error) => return Err(error),
                }
                continue;
            }
            match store.commit_gated_ingress_with_review(
                &store.fence(),
                self.principal.clone(),
                raw,
                crate::review_proposal_context(),
                |accepted| {
                    self.capability_runtime
                        .plan(command_from_accepted(accepted))
                        .map_err(|error| AuthorityStoreError::policy_regate(error.to_string()))
                },
            ) {
                Ok(result) => {
                    let appended_runtime_event = !result.appended_events.is_empty();
                    all_outcomes.extend(result.outcomes);
                    if appended_runtime_event
                        && self.abort_after_first_event_commit
                        && !self.failpoint_triggered
                    {
                        self.failpoint_triggered = true;
                        eprintln!("[harness] aborting at guarded after_ingress_commit failpoint");
                        std::process::abort();
                    }
                }
                Err(error) => return Err(AuthorityIngressError::Store(error)),
            }
        }
        Ok(all_outcomes)
    }

    pub(crate) fn take_observe_commands(&mut self) -> Vec<ObserveIngressCommand> {
        std::mem::take(&mut self.observe_commands)
    }

    pub(crate) fn process_document(
        &mut self,
        store: &mut AuthorityStore,
        document: &samod::DocHandle,
    ) -> Result<(), IngressRuntimeError> {
        let items = document.with_document(|document| {
            let notify_items_obj = notify_items_object(document)?;
            Ok::<_, IngressDocumentError>(
                hydrate_notify_items_tolerant(document, &notify_items_obj)
                    .into_iter()
                    .map(|indexed| indexed.item)
                    .collect::<Vec<_>>(),
            )
        })?;
        let process_result = self.process_snapshot(store, items);
        let projection_result = self.project_authority_state(store, document);
        if let Err(error) = projection_result {
            return Err(IngressRuntimeError::Document(error));
        }
        process_result.map_err(IngressRuntimeError::Process)?;
        Ok(())
    }

    pub(crate) fn project_authority_state(
        &mut self,
        store: &AuthorityStore,
        document: &samod::DocHandle,
    ) -> Result<(), IngressDocumentError> {
        #[cfg(test)]
        if self.test_projection_failures_remaining > 0 {
            self.test_projection_failures_remaining -= 1;
            return Err(IngressDocumentError::Reconcile(
                "injected durable-ack projection failure".into(),
            ));
        }
        let projection = AckProjection::from_authority_state(store.state());
        document.with_document(|document| {
            project_ack_and_gc(document, &projection, &self.principal.id, ACK_RETENTION)
        })
    }
}

#[derive(Debug)]
pub(crate) enum IngressRuntimeError {
    Document(IngressDocumentError),
    Process(AuthorityIngressError),
}

impl fmt::Display for IngressRuntimeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Document(error) => error.fmt(formatter),
            Self::Process(error) => write!(formatter, "ingress processing failed: {error}"),
        }
    }
}

impl std::error::Error for IngressRuntimeError {}

impl From<IngressDocumentError> for IngressRuntimeError {
    fn from(error: IngressDocumentError) -> Self {
        Self::Document(error)
    }
}

#[cfg(test)]
mod tests {
    use automerge::{Automerge, ROOT, ReadDoc};
    use shared::cfp_lite::{IngressOutcome, IngressStreamKey, Principal, RawIngressItem};
    use shared::{IngressAck, IngressDoc, NotifyInboxItem};

    use super::*;

    fn raw_item(producer_id: &str, sequence: u64, payload_json: &str) -> RawIngressItem {
        RawIngressItem {
            protocol: "cfp-lite/0.1".into(),
            producer_id: producer_id.into(),
            producer_sequence: sequence,
            ingress_id: format!("{producer_id}:{sequence}"),
            request_id: format!("{producer_id}:{sequence}"),
            app_id: "app:chat".into(),
            claimed_actor: None,
            action: "agent.ask".into(),
            payload_json: payload_json.into(),
            created_at: format!("1700000000{sequence:03}"),
        }
    }

    fn wire_item(producer_id: &str, sequence: u64) -> NotifyInboxItem {
        let raw = raw_item(producer_id, sequence, r#"{"message":"hello"}"#);
        NotifyInboxItem {
            protocol: raw.protocol,
            producer_id: raw.producer_id,
            producer_sequence: raw.producer_sequence,
            ingress_id: raw.ingress_id,
            request_id: raw.request_id,
            app_id: raw.app_id,
            claimed_actor: None,
            action: raw.action,
            payload_json: raw.payload_json,
            created_at: raw.created_at,
        }
    }

    fn stream(principal_id: &str, producer_id: &str) -> IngressStreamKey {
        IngressStreamKey {
            principal_id: principal_id.into(),
            producer_id: producer_id.into(),
        }
    }

    fn accepted_outcome(
        principal_id: &str,
        producer_id: &str,
        sequence: u64,
        ack: u64,
    ) -> IngressOutcome {
        IngressOutcome::Accepted {
            stream_key: stream(principal_id, producer_id),
            producer_sequence: sequence,
            ingress_id: format!("{producer_id}:{sequence}"),
            ack_cursor_after: ack,
        }
    }

    #[test]
    fn test_ingress_ack_projection_and_gc() {
        let principal_a = "transport:makepad-host:a";
        let principal_b = "transport:makepad-host:b";
        let producer_a = "makepad-host:a";
        let producer_b = "makepad-host:b";
        let mut projection = AckProjection::default();
        projection.observe(&[
            accepted_outcome(principal_a, producer_a, 1, 1),
            IngressOutcome::Rejected {
                stream_key: stream(principal_a, producer_a),
                producer_sequence: 2,
                ingress_id: format!("{producer_a}:2"),
                ack_cursor_after: 2,
                code: shared::cfp_lite::ProtocolErrorCode::InvalidField,
                field: Some("payload".into()),
            },
            accepted_outcome(principal_a, producer_a, 3, 3),
            accepted_outcome(principal_b, producer_b, 7, 7),
        ]);
        projection.observe(&[accepted_outcome(principal_b, producer_b, 4, 4)]);

        assert_eq!(projection.cursor(principal_a, producer_a), 3);
        assert_eq!(projection.cursor(principal_b, producer_b), 7);

        let runtime_directory = tempfile::tempdir().unwrap();
        let mut runtime_store = AuthorityStore::open(runtime_directory.path()).unwrap();
        let mut runtime = IngressRuntime::new(principal_a, false);
        runtime.test_enable_shadow_gating(&mut runtime_store);
        runtime
            .process_snapshot(
                &mut runtime_store,
                vec![
                    wire_item(producer_a, 3),
                    NotifyInboxItem {
                        payload_json: "not-json".into(),
                        ..wire_item(producer_a, 2)
                    },
                    wire_item(producer_a, 1),
                ],
            )
            .expect("accepted/rejected/accepted run should reduce");
        let runtime_projection = AckProjection::from_authority_state(runtime_store.state());
        assert_eq!(runtime_projection.cursor(principal_a, producer_a), 3);
        assert_eq!(runtime_store.state().pi_outbox.len(), 2);
        assert_eq!(runtime_store.state().execution_book.outbox.len(), 2);

        let poison_producer = "makepad-host:poison";
        let unrelated_producer = "makepad-host:z-unrelated";
        let mut critical_poison = wire_item(poison_producer, 1);
        critical_poison.producer_sequence = 0;
        critical_poison.ingress_id.clear();
        let isolated_directory = tempfile::tempdir().unwrap();
        let mut isolated_store = AuthorityStore::open(isolated_directory.path()).unwrap();
        let mut isolated = IngressRuntime::new(principal_a, false);
        isolated.test_enable_shadow_gating(&mut isolated_store);
        isolated
            .process_snapshot(
                &mut isolated_store,
                vec![
                    wire_item(producer_a, 1),
                    critical_poison,
                    wire_item(unrelated_producer, 1),
                ],
            )
            .expect("an unbindable item must not poison unrelated streams");
        let isolated_projection = AckProjection::from_authority_state(isolated_store.state());
        assert_eq!(isolated_store.state().pi_outbox.len(), 2);
        assert_eq!(isolated_store.state().execution_book.outbox.len(), 2);
        assert_eq!(isolated_projection.cursor(principal_a, producer_a), 1);
        assert_eq!(
            isolated_projection.cursor(principal_a, unrelated_producer),
            1
        );
        assert_eq!(
            isolated_projection.cursor(principal_a, poison_producer),
            0,
            "critical poison has no bindable stream and receives no invented ack"
        );

        let mut malformed_doc = Automerge::new();
        {
            let mut tx = malformed_doc.transaction();
            autosurgeon::reconcile(
                &mut tx,
                &IngressDoc {
                    schema_version: 1,
                    notify_items: vec![wire_item(producer_a, 1), wire_item(unrelated_producer, 1)],
                    acks: Vec::new(),
                },
            )
            .unwrap();
            tx.commit();
        }
        let (_, notify_list) = malformed_doc.get(&ROOT, "notify_items").unwrap().unwrap();
        let mut malformed_tx = malformed_doc.transaction();
        malformed_tx
            .insert(&notify_list, 1, "malformed-wire-element")
            .unwrap();
        malformed_tx.commit();

        let tokio_runtime = tokio::runtime::Runtime::new().unwrap();
        let repo = tokio_runtime.block_on(async { samod::Repo::build_tokio().load().await });
        let doc_handle = tokio_runtime.block_on(repo.create(malformed_doc)).unwrap();
        let tolerant_directory = tempfile::tempdir().unwrap();
        let mut tolerant_store = AuthorityStore::open(tolerant_directory.path()).unwrap();
        let mut tolerant = IngressRuntime::new(principal_a, false);
        tolerant.test_enable_shadow_gating(&mut tolerant_store);
        tolerant
            .process_document(&mut tolerant_store, &doc_handle)
            .expect("one malformed list element must not poison valid typed elements");
        let tolerant_projection = AckProjection::from_authority_state(tolerant_store.state());
        assert_eq!(tolerant_store.state().pi_outbox.len(), 2);
        assert_eq!(tolerant_store.state().execution_book.outbox.len(), 2);
        assert_eq!(tolerant_projection.cursor(principal_a, producer_a), 1);
        assert_eq!(
            tolerant_projection.cursor(principal_a, unrelated_producer),
            1
        );
        let projected_acks = doc_handle.with_document(|document| {
            let acks: Vec<IngressAck> = autosurgeon::hydrate_prop(document, &ROOT, "acks").unwrap();
            let (_, list) = document.get(&ROOT, "notify_items").unwrap().unwrap();
            assert_eq!(
                document.length(&list),
                3,
                "malformed element remains quarantined rather than receiving an ack/GC identity"
            );
            acks
        });
        assert_eq!(
            projected_acks,
            vec![
                IngressAck {
                    transport_principal_id: principal_a.into(),
                    producer_id: producer_a.into(),
                    through_sequence: 1,
                },
                IngressAck {
                    transport_principal_id: principal_a.into(),
                    producer_id: unrelated_producer.into(),
                    through_sequence: 1,
                },
            ]
        );

        let mut items: Vec<_> = (1..=40).map(|seq| wire_item(producer_a, seq)).collect();
        items.push(wire_item(producer_a, 42)); // sequence 41 is a future gap
        items.push(wire_item(producer_b, 1));
        items.reverse();
        let reverse_gc = gc_candidate_indices(
            &items,
            principal_a,
            &{
                let mut ack = AckProjection::default();
                ack.observe(&[accepted_outcome(principal_a, producer_a, 40, 40)]);
                ack
            },
            ACK_RETENTION,
        );
        let reverse_retained = retained_after_gc(items.clone(), &reverse_gc);

        items.sort_by(|left, right| {
            left.producer_id
                .cmp(&right.producer_id)
                .then(left.producer_sequence.cmp(&right.producer_sequence))
                .then(left.ingress_id.cmp(&right.ingress_id))
        });
        let sorted_gc = gc_candidate_indices(
            &items,
            principal_a,
            &{
                let mut ack = AckProjection::default();
                ack.observe(&[accepted_outcome(principal_a, producer_a, 40, 40)]);
                ack
            },
            ACK_RETENTION,
        );
        let sorted_retained = retained_after_gc(items, &sorted_gc);

        assert_eq!(
            normalized_items(reverse_retained.clone()),
            normalized_items(sorted_retained)
        );
        assert_eq!(
            normalized_items(reverse_retained),
            (9..=40)
                .map(|seq| (producer_a.to_owned(), seq))
                .chain([(producer_a.to_owned(), 42), (producer_b.to_owned(), 1)])
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_capability_invalid_host_item_is_durably_rejected_without_poisoning_stream() {
        let principal = "transport:makepad-host:capability-rejection";
        let producer = "makepad-host:capability-rejection";
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let capability = CapabilityRuntime::from_parts("enforce", BUILTIN_MANIFEST_JSON).unwrap();
        store
            .activate_policy(
                &store.fence(),
                PolicyActivation {
                    profile: capability.profile(),
                    manifest_hash: capability.manifest_hash().to_owned(),
                },
                |_| unreachable!("initial policy activation has no parked bindings"),
            )
            .unwrap();
        let mut runtime = IngressRuntime::with_capability(principal, false, capability);

        let mut invalid = wire_item(producer, 1);
        invalid.payload_json = "{}".into();
        let mut valid = wire_item(producer, 2);
        valid.action = "agent.session.init".into();
        valid.payload_json = r#"{"system_prompt":"continue safely"}"#.into();
        let outcomes = runtime
            .process_snapshot(&mut store, vec![valid, invalid])
            .expect("capability refusal must not poison later sorted ingress");

        assert_eq!(outcomes.len(), 2);
        assert_eq!(
            store.state().ack_cursors[principal][producer],
            2,
            "the rejected capability item and later valid item are atomically acknowledged"
        );
        let rejected = store
            .state()
            .runtime_events
            .iter()
            .find_map(|event| match &event.body {
                shared::cfp_lite::RuntimeEventBodyV2::InteractionRejected(fact) => Some(fact),
                _ => None,
            })
            .expect("capability-invalid accepted ingress needs a durable redacted rejection");
        assert_eq!(
            rejected.code,
            shared::cfp_lite::ProtocolErrorCode::InvalidField
        );
        assert_eq!(rejected.field.as_deref(), Some("payload"));
        assert_eq!(rejected.action.as_deref(), Some("agent.ask"));
        assert_eq!(store.state().execution_book.ledger.len(), 0);
        assert_eq!(store.state().execution_book.outbox.len(), 0);
        assert_eq!(store.state().parked_bindings.len(), 1);
        assert_eq!(store.state().projection.requests["app:chat"].len(), 2);
        let encoded = serde_json::to_string(&store.state().runtime_events).unwrap();
        assert!(!encoded.contains("payload_json"));
    }

    #[test]
    fn test_partial_ingress_projection_failure_precedes_process_error() {
        let principal_id = "transport:makepad-host:partial-projection";
        let producer_id = "makepad-host:partial-projection";
        let mut ingress_document = Automerge::new();
        {
            let mut tx = ingress_document.transaction();
            autosurgeon::reconcile(
                &mut tx,
                &IngressDoc {
                    schema_version: 1,
                    notify_items: vec![wire_item(producer_id, 1), wire_item(producer_id, 2)],
                    acks: Vec::new(),
                },
            )
            .unwrap();
            tx.commit();
        }

        let tokio_runtime = tokio::runtime::Runtime::new().unwrap();
        let repo = tokio_runtime.block_on(async { samod::Repo::build_tokio().load().await });
        let doc_handle = tokio_runtime
            .block_on(repo.create(ingress_document))
            .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let mut runtime = IngressRuntime::new(principal_id, false);
        runtime.test_enable_shadow_gating(&mut store);
        runtime.test_fail_on_item(2);
        runtime.test_fail_next_projections(1);

        assert!(matches!(
            runtime.process_document(&mut store, &doc_handle),
            Err(IngressRuntimeError::Document(
                IngressDocumentError::Reconcile(message)
            )) if message == "injected durable-ack projection failure"
        ));
        assert_eq!(store.state().generation, 2);
        assert_eq!(store.state().runtime_events.len(), 4);
        assert_eq!(store.state().pi_outbox.len(), 1);
        assert_eq!(store.state().execution_book.outbox.len(), 1);
        assert_eq!(
            AckProjection::from_authority_state(store.state()).cursor(principal_id, producer_id),
            1,
            "the first item remains durably committed even when the later item and projection fail"
        );
        let acks_before_retry = doc_handle.with_document(|document| {
            autosurgeon::hydrate_prop::<_, Vec<IngressAck>, _, _>(document, &ROOT, "acks").unwrap()
        });
        assert!(acks_before_retry.is_empty());

        runtime
            .project_authority_state(&store, &doc_handle)
            .expect("a projection-only retry must recover from AuthorityStore without re-ingress");
        let acks_after_retry = doc_handle.with_document(|document| {
            autosurgeon::hydrate_prop::<_, Vec<IngressAck>, _, _>(document, &ROOT, "acks").unwrap()
        });
        assert_eq!(
            acks_after_retry,
            vec![IngressAck {
                transport_principal_id: principal_id.into(),
                producer_id: producer_id.into(),
                through_sequence: 1,
            }]
        );
        assert_eq!(store.state().generation, 2);
        assert_eq!(store.state().runtime_events.len(), 4);
        assert_eq!(store.state().pi_outbox.len(), 1);
        assert_eq!(store.state().execution_book.outbox.len(), 1);
    }

    #[test]
    fn test_ingress_doc_concurrent_append_and_ack_merge() {
        let principal = "transport:makepad-host:fixed";
        let producer = "makepad-host:fixed";
        let mut base = Automerge::new();
        {
            let mut tx = base.transaction();
            autosurgeon::reconcile(
                &mut tx,
                &IngressDoc {
                    schema_version: 1,
                    notify_items: (1..=40).map(|seq| wire_item(producer, seq)).collect(),
                    acks: Vec::new(),
                },
            )
            .unwrap();
            tx.commit();
        }
        let mut host = base.fork();
        let mut harness = base.fork();

        let (_, notify_list) = host.get(&ROOT, "notify_items").unwrap().unwrap();
        let insert_at = host.length(&notify_list);
        let mut host_tx = host.transaction();
        autosurgeon::reconcile_insert(
            &mut host_tx,
            notify_list,
            insert_at,
            wire_item(producer, 41),
        )
        .unwrap();
        host_tx.commit();

        let mut projection = AckProjection::default();
        projection.observe(&[accepted_outcome(principal, producer, 40, 40)]);
        project_ack_and_gc(&mut harness, &projection, principal, ACK_RETENTION).unwrap();

        let mut host_first = host.fork();
        let mut harness_for_host = harness.fork();
        host_first.merge(&mut harness_for_host).unwrap();
        let mut harness_first = harness.fork();
        let mut host_for_harness = host.fork();
        harness_first.merge(&mut host_for_harness).unwrap();

        let left = normalized_doc(&host_first);
        let right = normalized_doc(&harness_first);
        assert_eq!(left, right, "merge order must not affect normalized result");
        assert_eq!(
            left.0,
            (9..=41)
                .map(|seq| (producer.to_owned(), seq))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            left.1,
            vec![IngressAck {
                transport_principal_id: principal.into(),
                producer_id: producer.into(),
                through_sequence: 40,
            }]
        );
    }

    #[tokio::test]
    async fn test_typed_outbound_queue_retries_without_receiver() {
        let principal = Principal {
            id: "transport:makepad-host:fixed".into(),
        };
        let producer = "makepad-host:fixed";
        let directory = tempfile::tempdir().unwrap();
        let mut store = AuthorityStore::open(directory.path()).unwrap();
        let mut ingress = IngressRuntime::new(principal.id.clone(), false);
        ingress.test_enable_shadow_gating(&mut store);
        for sequence in 2..=18 {
            ingress
                .test_commit_gated_raw(
                    &mut store,
                    raw_item(producer, sequence, r#"{"message":"hello"}"#),
                )
                .unwrap();
        }
        assert!(
            store.state().pi_outbox.is_empty(),
            "a future gap has no premature outbound handoff"
        );
        let mut first = raw_item(producer, 1, r#"{"message":"hello"}"#);
        first.claimed_actor = Some(shared::cfp_lite::ClaimedActor {
            kind: "user".into(),
            id: "forged-admin".into(),
        });
        ingress.test_commit_gated_raw(&mut store, first).unwrap();
        assert_eq!(
            store.state().pi_outbox.len(),
            18,
            "durable FIFO exceeds the legacy broadcast capacity without lag"
        );

        let mut delivery = crate::AuthorityDeliveryRuntime::new(store);
        assert!(matches!(
            delivery.prepare_typed_delivery(),
            crate::PrepareTypedDelivery::NoSender
        ));
        assert_eq!(delivery.store().state().pi_outbox.len(), 18);

        let (closed_tx, closed_rx) = tokio::sync::mpsc::unbounded_channel();
        drop(closed_rx);
        delivery.register_sender(closed_tx).unwrap();
        assert!(matches!(
            delivery.prepare_typed_delivery(),
            crate::PrepareTypedDelivery::ClosedSender
        ));
        assert_eq!(delivery.store().state().pi_outbox.len(), 18);

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        delivery.register_sender(tx).unwrap();
        for index in 0..18 {
            let pending = match delivery.prepare_typed_delivery() {
                crate::PrepareTypedDelivery::Enqueued(pending) => pending,
                other => panic!("FIFO item {} was not enqueued: {other:?}", index + 1),
            };
            let (body, delivery_id, event_id, completion) = match rx.try_recv().unwrap() {
                crate::PiForwardItem::TypedDelivery {
                    body,
                    delivery_id,
                    event_id,
                    completion,
                } => (body, delivery_id, event_id, completion),
                crate::PiForwardItem::Legacy(_) => panic!("typed FIFO used legacy broadcast"),
            };
            let value: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(value["type"], "interaction.proposed");
            assert_eq!(value["protocol"], "cfp-lite/0.1");
            assert_eq!(value["event_id"], format!("{producer}:{}", index + 1));
            assert_eq!(delivery_id, format!("{producer}:{}", index + 1));
            assert_eq!(event_id, delivery_id);
            assert_eq!(value["request_id"], format!("{producer}:{}", index + 1));
            assert_eq!(value["parent_event_id"], serde_json::Value::Null);
            assert_eq!(value["app_id"], "app:chat");
            if index == 0 {
                assert_eq!(value["claimed_actor"]["kind"], "user");
                assert_eq!(value["claimed_actor"]["id"], "forged-admin");
            } else {
                assert_eq!(value["claimed_actor"], serde_json::Value::Null);
            }
            assert_eq!(value["action"], "agent.ask");
            assert_eq!(value["payload"], serde_json::json!({"message": "hello"}));
            assert_eq!(value["created_at"], format!("1700000000{:03}", index + 1));
            assert_eq!(value["producer_id"], producer);
            assert_eq!(value["producer_sequence"], (index + 1) as u64);
            assert_eq!(value["transport_principal_id"], principal.id);
            let hash = value["intent_hash"].as_str().unwrap();
            assert_eq!(hash.len(), 64);
            assert!(
                hash.bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            );
            assert_eq!(
                hash,
                shared::cfp_lite::ExecutionIntent::try_new(
                    "agent.ask",
                    serde_json::json!({"message": "hello"}),
                )
                .unwrap()
                .intent_hash(),
                "wire hash must be the canonical intent hash"
            );
            completion.send(Ok(())).unwrap();
            let write = pending.wait().await;
            assert_eq!(
                delivery.finish_typed_delivery(write).unwrap(),
                crate::FinishTypedDelivery::DurablyRemoved
            );
        }
        assert_eq!(
            delivery.store().state().pi_outbox.len(),
            0,
            "all 18 FIFO removals are durable only after local write completion"
        );
    }

    #[test]
    fn test_authority_failpoint_is_headless_guarded() {
        assert!(after_ingress_commit_failpoint_enabled(
            true,
            Some("after_ingress_commit")
        ));
        assert!(!after_ingress_commit_failpoint_enabled(
            false,
            Some("after_ingress_commit")
        ));
        assert!(!after_ingress_commit_failpoint_enabled(true, None));
        assert!(!after_ingress_commit_failpoint_enabled(true, Some("other")));
    }

    fn retained_after_gc(
        mut items: Vec<NotifyInboxItem>,
        indices: &[usize],
    ) -> Vec<NotifyInboxItem> {
        let mut descending = indices.to_vec();
        descending.sort_unstable_by(|left, right| right.cmp(left));
        for index in descending {
            items.remove(index);
        }
        items
    }

    fn normalized_items(mut items: Vec<NotifyInboxItem>) -> Vec<(String, u64)> {
        let mut normalized: Vec<_> = items
            .drain(..)
            .map(|item| (item.producer_id, item.producer_sequence))
            .collect();
        normalized.sort();
        normalized
    }

    fn normalized_doc(document: &Automerge) -> (Vec<(String, u64)>, Vec<IngressAck>) {
        let doc: IngressDoc = autosurgeon::hydrate(document).unwrap();
        let mut items = normalized_items(doc.notify_items);
        items.sort();
        let mut acks = doc.acks;
        acks.sort_by(|left, right| {
            left.transport_principal_id
                .cmp(&right.transport_principal_id)
                .then(left.producer_id.cmp(&right.producer_id))
        });
        (items, acks)
    }
}
