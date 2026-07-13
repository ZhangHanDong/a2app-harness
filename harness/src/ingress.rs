use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::Arc;

use automerge::transaction::Transactable;
use automerge::{Automerge, ObjType, ROOT, ReadDoc, Value};
use serde::{Deserialize, Serialize};
use shared::cfp_lite::{
    AcceptedIngress, EventSink, IngressOutcome, IngressProcessError, IngressProcessor,
    IngressStreamKey, Principal, canonical_json,
};
use shared::{IngressAck, NotifyInboxItem};
use tokio::sync::mpsc;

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

pub(crate) type EncodeFn =
    Arc<dyn Fn(&AcceptedIngress) -> Result<String, EncodeError> + Send + Sync>;

pub(crate) struct QueuedPiSink {
    queue: VecDeque<String>,
    encoder: EncodeFn,
}

impl QueuedPiSink {
    pub(crate) fn new() -> Self {
        Self::with_encoder(Arc::new(encode_interaction_proposed))
    }

    pub(crate) fn with_encoder(encoder: EncodeFn) -> Self {
        Self {
            queue: VecDeque::new(),
            encoder,
        }
    }

    #[cfg(test)]
    pub(crate) fn queue_len(&self) -> usize {
        self.queue.len()
    }

    #[cfg(test)]
    pub(crate) fn queued(&self) -> &VecDeque<String> {
        &self.queue
    }

    pub(crate) fn flush(&mut self, sender: Option<&mpsc::UnboundedSender<String>>) -> FlushResult {
        let Some(sender) = sender else {
            return FlushResult::NoReceiver;
        };

        let mut handed_off = 0;
        while let Some(message) = self.queue.front() {
            if sender.send(message.clone()).is_err() {
                return FlushResult::ClosedReceiver;
            }
            self.queue.pop_front();
            handed_off += 1;
        }
        FlushResult::Drained(handed_off)
    }
}

impl Default for QueuedPiSink {
    fn default() -> Self {
        Self::new()
    }
}

impl EventSink<EncodeError> for QueuedPiSink {
    fn commit_batch(&mut self, batch: &[AcceptedIngress]) -> Result<(), EncodeError> {
        let encoded = batch
            .iter()
            .map(|accepted| (self.encoder)(accepted))
            .collect::<Result<Vec<_>, _>>()?;
        self.queue.extend(encoded);
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FlushResult {
    NoReceiver,
    ClosedReceiver,
    Drained(usize),
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct AckProjection {
    cursors: BTreeMap<IngressStreamKey, u64>,
}

impl AckProjection {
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
    processor: IngressProcessor<QueuedPiSink>,
    ack_projection: AckProjection,
}

impl IngressRuntime {
    pub(crate) fn new(transport_principal_id: impl Into<String>) -> Self {
        Self {
            principal: Principal {
                id: transport_principal_id.into(),
            },
            processor: IngressProcessor::new(QueuedPiSink::new()),
            ack_projection: AckProjection::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn processor(&self) -> &IngressProcessor<QueuedPiSink> {
        &self.processor
    }

    #[cfg(test)]
    pub(crate) fn ack_projection(&self) -> &AckProjection {
        &self.ack_projection
    }

    pub(crate) fn process_snapshot(
        &mut self,
        mut items: Vec<NotifyInboxItem>,
    ) -> Result<Vec<IngressOutcome>, IngressProcessError<EncodeError>> {
        sort_notify_items_deterministically(&mut items);

        let mut all_outcomes = Vec::new();
        for item in items {
            match self.processor.process(self.principal.clone(), item.into()) {
                Ok(outcomes) => {
                    self.ack_projection.observe(&outcomes);
                    all_outcomes.extend(outcomes);
                }
                Err(IngressProcessError::Protocol(error)) => {
                    eprintln!(
                        "[harness] quarantined unbindable ingress item: {:?} {:?}",
                        error.code, error.field
                    );
                }
                Err(error @ IngressProcessError::Sink(_)) => return Err(error),
            }
        }
        Ok(all_outcomes)
    }

    pub(crate) fn process_document(
        &mut self,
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
        self.process_snapshot(items)
            .map_err(IngressRuntimeError::Process)?;
        document.with_document(|document| {
            project_ack_and_gc(
                document,
                &self.ack_projection,
                &self.principal.id,
                ACK_RETENTION,
            )
        })?;
        Ok(())
    }

    pub(crate) fn flush(&mut self, sender: Option<&mpsc::UnboundedSender<String>>) -> FlushResult {
        self.processor.sink_mut().flush(sender)
    }
}

#[derive(Debug)]
pub(crate) enum IngressRuntimeError {
    Document(IngressDocumentError),
    Process(IngressProcessError<EncodeError>),
}

impl fmt::Display for IngressRuntimeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Document(error) => error.fmt(formatter),
            Self::Process(error) => write!(formatter, "ingress processing failed: {error:?}"),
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
    use std::sync::Arc;

    use automerge::{Automerge, ROOT, ReadDoc};
    use shared::cfp_lite::{
        IngressOutcome, IngressProcessor, IngressStreamKey, Principal, RawIngressItem,
    };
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

        let mut runtime = IngressRuntime::new(principal_a);
        runtime
            .process_snapshot(vec![
                wire_item(producer_a, 3),
                NotifyInboxItem {
                    payload_json: "not-json".into(),
                    ..wire_item(producer_a, 2)
                },
                wire_item(producer_a, 1),
            ])
            .expect("accepted/rejected/accepted run should reduce");
        assert_eq!(runtime.ack_projection().cursor(principal_a, producer_a), 3);
        assert_eq!(runtime.processor().sink().queue_len(), 2);
        let queued_sequences: Vec<_> = runtime
            .processor()
            .sink()
            .queued()
            .iter()
            .map(|json| {
                serde_json::from_str::<serde_json::Value>(json).unwrap()["producer_sequence"]
                    .as_u64()
                    .unwrap()
            })
            .collect();
        assert_eq!(
            queued_sequences,
            vec![1, 3],
            "rejected ingress is not outbound"
        );

        let poison_producer = "makepad-host:poison";
        let unrelated_producer = "makepad-host:z-unrelated";
        let mut critical_poison = wire_item(poison_producer, 1);
        critical_poison.producer_sequence = 0;
        critical_poison.ingress_id.clear();
        let mut isolated = IngressRuntime::new(principal_a);
        isolated
            .process_snapshot(vec![
                wire_item(producer_a, 1),
                critical_poison,
                wire_item(unrelated_producer, 1),
            ])
            .expect("an unbindable item must not poison unrelated streams");
        assert_eq!(isolated.processor().sink().queue_len(), 2);
        assert_eq!(isolated.ack_projection().cursor(principal_a, producer_a), 1);
        assert_eq!(
            isolated
                .ack_projection()
                .cursor(principal_a, unrelated_producer),
            1
        );
        assert_eq!(
            isolated
                .ack_projection()
                .cursor(principal_a, poison_producer),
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
        let mut tolerant = IngressRuntime::new(principal_a);
        tolerant
            .process_document(&doc_handle)
            .expect("one malformed list element must not poison valid typed elements");
        assert_eq!(tolerant.processor().sink().queue_len(), 2);
        assert_eq!(tolerant.ack_projection().cursor(principal_a, producer_a), 1);
        assert_eq!(
            tolerant
                .ack_projection()
                .cursor(principal_a, unrelated_producer),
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
        let (typed_tx, mut typed_rx) = tokio::sync::mpsc::unbounded_channel();
        assert_eq!(
            tolerant.flush(Some(&typed_tx)),
            FlushResult::Drained(2),
            "valid messages project and flush independently of the malformed element"
        );
        let flushed_producers: Vec<_> = (0..2)
            .map(|_| {
                let message: serde_json::Value =
                    serde_json::from_str(&typed_rx.try_recv().unwrap()).unwrap();
                message["producer_id"].as_str().unwrap().to_owned()
            })
            .collect();
        assert_eq!(
            flushed_producers,
            vec![producer_a.to_owned(), unrelated_producer.to_owned()]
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

    #[test]
    fn test_typed_outbound_queue_retries_without_receiver() {
        let principal = Principal {
            id: "transport:makepad-host:fixed".into(),
        };
        let producer = "makepad-host:fixed";
        let mut processor = IngressProcessor::new(QueuedPiSink::new());
        for sequence in 2..=18 {
            processor
                .process(
                    principal.clone(),
                    raw_item(producer, sequence, r#"{"message":"hello"}"#),
                )
                .unwrap();
        }
        let mut first = raw_item(producer, 1, r#"{"message":"hello"}"#);
        first.claimed_actor = Some(shared::cfp_lite::ClaimedActor {
            kind: "user".into(),
            id: "forged-admin".into(),
        });
        processor.process(principal.clone(), first).unwrap();
        assert_eq!(
            processor.sink().queue_len(),
            18,
            "batch exceeds legacy broadcast capacity"
        );

        assert_eq!(processor.sink_mut().flush(None), FlushResult::NoReceiver);
        assert_eq!(processor.sink().queue_len(), 18);

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        assert_eq!(
            processor.sink_mut().flush(Some(&tx)),
            FlushResult::Drained(18)
        );
        let received: Vec<String> = (0..18)
            .map(|_| {
                rx.try_recv()
                    .expect("every typed message should be handed off")
            })
            .collect();
        assert_eq!(processor.sink().queue_len(), 0);
        for (index, json) in received.iter().enumerate() {
            let value: serde_json::Value = serde_json::from_str(json).unwrap();
            assert_eq!(value["type"], "interaction.proposed");
            assert_eq!(value["protocol"], "cfp-lite/0.1");
            assert_eq!(value["event_id"], format!("{producer}:{}", index + 1));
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
        }

        drop(rx);
        processor
            .process(
                principal.clone(),
                raw_item(producer, 19, r#"{"message":"late"}"#),
            )
            .unwrap();
        assert_eq!(
            processor.sink_mut().flush(Some(&tx)),
            FlushResult::ClosedReceiver
        );
        assert_eq!(
            processor.sink().queue_len(),
            1,
            "closed sender retains queue head"
        );

        let failing_encoder: EncodeFn = Arc::new(|accepted| {
            if accepted.item().producer_sequence() == 17 {
                Err(EncodeError::Injected("sequence seventeen".into()))
            } else {
                encode_interaction_proposed(accepted)
            }
        });
        let mut failing = IngressRuntime {
            principal: principal.clone(),
            processor: IngressProcessor::new(QueuedPiSink::with_encoder(failing_encoder)),
            ack_projection: AckProjection::default(),
        };
        for sequence in 2..=18 {
            failing
                .process_snapshot(vec![wire_item(producer, sequence)])
                .unwrap();
        }
        let before_state = serde_json::to_vec(failing.processor().state()).unwrap();
        let error = failing
            .process_snapshot(vec![wire_item(producer, 1)])
            .unwrap_err();
        assert!(matches!(
            error,
            shared::cfp_lite::IngressProcessError::Sink(EncodeError::Injected(_))
        ));
        assert_eq!(
            serde_json::to_vec(failing.processor().state()).unwrap(),
            before_state
        );
        assert_eq!(
            failing.processor().sink().queue_len(),
            0,
            "runtime treats sink failure as hard error and appends nothing"
        );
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
