use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use automerge::{Automerge, ObjType, ROOT, ReadDoc, Value};
use makepad_widgets::SplashAction;
use samod::DocHandle;
use shared::NotifyInboxItem;

const CFP_LITE_PROTOCOL: &str = "cfp-lite/0.1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostIngressError {
    MissingIngressDocument,
    MissingNotifyItems,
    NotifyItemsIsNotAList,
    DocumentRead(String),
    Reconcile(String),
    SequenceExhausted,
}

impl fmt::Display for HostIngressError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingIngressDocument => write!(f, "ingress document is not ready"),
            Self::MissingNotifyItems => write!(f, "ingress document has no notify_items field"),
            Self::NotifyItemsIsNotAList => {
                write!(f, "ingress document notify_items field is not a list")
            }
            Self::DocumentRead(message) => write!(f, "failed to read ingress document: {message}"),
            Self::Reconcile(message) => write!(f, "failed to append ingress item: {message}"),
            Self::SequenceExhausted => write!(f, "host ingress sequence is exhausted"),
        }
    }
}

impl std::error::Error for HostIngressError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostIngressSequencer {
    producer_id: String,
    next_sequence: u64,
}

impl HostIngressSequencer {
    pub fn new(producer_id: impl Into<String>) -> Self {
        Self {
            producer_id: producer_id.into(),
            next_sequence: 1,
        }
    }

    pub fn next_sequence(&self) -> u64 {
        self.next_sequence
    }

    pub fn consume_action_with<F>(
        &mut self,
        action: &SplashAction,
        app_id: &str,
        created_at: &str,
        append: F,
    ) -> Result<Option<NotifyInboxItem>, HostIngressError>
    where
        F: FnOnce(&NotifyInboxItem) -> Result<(), HostIngressError>,
    {
        let SplashAction::Notify { event_id, payload } = action else {
            return Ok(None);
        };
        let sequence = self.next_sequence();
        let following_sequence = sequence
            .checked_add(1)
            .ok_or(HostIngressError::SequenceExhausted)?;
        let ingress_id = format!("{}:{sequence}", self.producer_id);
        let item = NotifyInboxItem {
            protocol: CFP_LITE_PROTOCOL.to_owned(),
            producer_id: self.producer_id.clone(),
            producer_sequence: sequence,
            ingress_id: ingress_id.clone(),
            request_id: ingress_id,
            app_id: app_id.to_owned(),
            claimed_actor: None,
            action: event_id.clone(),
            payload_json: payload.clone(),
            created_at: created_at.to_owned(),
        };

        append(&item)?;
        self.next_sequence = following_sequence;
        Ok(Some(item))
    }
}

impl Default for HostIngressSequencer {
    fn default() -> Self {
        Self::new(String::new())
    }
}

pub fn append_notify_item(
    document: &mut Automerge,
    item: &NotifyInboxItem,
) -> Result<(), HostIngressError> {
    let Some((value, notify_items)) = document
        .get(&ROOT, "notify_items")
        .map_err(|error| HostIngressError::DocumentRead(error.to_string()))?
    else {
        return Err(HostIngressError::MissingNotifyItems);
    };
    if !matches!(value, Value::Object(ObjType::List)) {
        return Err(HostIngressError::NotifyItemsIsNotAList);
    }

    let insert_at = document.length(&notify_items);
    let mut tx = document.transaction();
    autosurgeon::reconcile_insert(&mut tx, notify_items, insert_at, item.clone())
        .map_err(|error| HostIngressError::Reconcile(error.to_string()))?;
    tx.commit();
    Ok(())
}

pub fn consume_host_action(
    sequencer: &mut HostIngressSequencer,
    document: Option<&DocHandle>,
    action: &SplashAction,
    app_id: &str,
    created_at: &str,
) -> Result<Option<NotifyInboxItem>, HostIngressError> {
    sequencer.consume_action_with(action, app_id, created_at, |item| {
        let document = document.ok_or(HostIngressError::MissingIngressDocument)?;
        document.with_document(|document| append_notify_item(document, item))
    })
}

#[allow(dead_code)]
pub fn unix_epoch_millis() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .to_string()
}
