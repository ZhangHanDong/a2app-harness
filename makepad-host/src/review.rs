use std::collections::BTreeMap;
use std::fmt;

use automerge::{Automerge, ObjType, ROOT, ReadDoc, Value};
use samod::DocHandle;
use shared::{ReviewResponseInboxItem, ReviewView};

const CFP_LITE_PROTOCOL: &str = "cfp-lite/0.1";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReviewDecision {
    Approve,
    Reject,
    Defer,
}

impl ReviewDecision {
    fn action(self) -> &'static str {
        match self {
            Self::Approve => "review.approve",
            Self::Reject => "review.reject",
            Self::Defer => "review.defer",
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ReviewCardState {
    pub visible: bool,
    pub actions_visible: bool,
    pub action: String,
    pub app_id: String,
    pub status: String,
    pub expires_at_ms: u64,
    pub review_id: String,
    pub intent_hash: String,
    pub manifest_hash: String,
    pub active_view: Option<ReviewView>,
}

impl ReviewCardState {
    pub fn from_views(views: &[ReviewView]) -> Self {
        let Some(view) = views
            .iter()
            .rev()
            .find(|view| matches!(view.status.as_str(), "pending" | "deferred"))
        else {
            return Self::default();
        };

        Self {
            visible: true,
            actions_visible: true,
            action: view.action.clone(),
            app_id: view.app_id.clone(),
            status: view.status.clone(),
            expires_at_ms: view.expires_at_ms,
            review_id: shorten(&view.review_id, 17),
            intent_hash: shorten(&view.intent_hash, 12),
            manifest_hash: shorten(&view.manifest_hash, 12),
            active_view: Some(view.clone()),
        }
    }
}

fn shorten(value: &str, characters: usize) -> String {
    if value.chars().count() <= characters {
        return value.to_owned();
    }
    let mut shortened = value.chars().take(characters).collect::<String>();
    shortened.push('…');
    shortened
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HostReviewSequencer {
    producer_id: String,
    next_sequence: u64,
}

impl HostReviewSequencer {
    pub fn new(producer_id: impl Into<String>) -> Self {
        Self {
            producer_id: producer_id.into(),
            next_sequence: 1,
        }
    }

    pub fn next_sequence(&self) -> u64 {
        self.next_sequence
    }

    pub fn append_with<F>(
        &mut self,
        decision: ReviewDecision,
        view: &ReviewView,
        created_at: &str,
        append: F,
    ) -> Result<ReviewResponseInboxItem, HostReviewError>
    where
        F: FnOnce(&ReviewResponseInboxItem) -> Result<(), HostReviewError>,
    {
        if !matches!(view.status.as_str(), "pending" | "deferred") {
            return Err(HostReviewError::InactiveReview);
        }

        let sequence = self.next_sequence();
        let following_sequence = sequence
            .checked_add(1)
            .ok_or(HostReviewError::SequenceExhausted)?;
        let response_id = format!("{}:{sequence}", self.producer_id);
        let payload_json = canonical_review_payload(view)?;
        let item = ReviewResponseInboxItem {
            protocol: CFP_LITE_PROTOCOL.to_owned(),
            producer_id: self.producer_id.clone(),
            producer_sequence: sequence,
            response_id,
            app_id: view.app_id.clone(),
            claimed_reviewer: None,
            action: decision.action().to_owned(),
            payload_json,
            created_at: created_at.to_owned(),
        };

        append(&item)?;
        self.next_sequence = following_sequence;
        Ok(item)
    }

    pub fn append(
        &mut self,
        decision: ReviewDecision,
        view: &ReviewView,
        document: Option<&DocHandle>,
        created_at: &str,
    ) -> Result<ReviewResponseInboxItem, HostReviewError> {
        self.append_with(decision, view, created_at, |item| {
            let document = document.ok_or(HostReviewError::MissingReviewDocument)?;
            document.with_document(|document| append_review_response(document, item))
        })
    }
}

impl Default for HostReviewSequencer {
    fn default() -> Self {
        Self::new(String::new())
    }
}

pub fn append_review_decision(
    sequencer: &mut HostReviewSequencer,
    document: Option<&DocHandle>,
    decision: ReviewDecision,
    view: &ReviewView,
    created_at: &str,
) -> Result<ReviewResponseInboxItem, HostReviewError> {
    sequencer.append(decision, view, document, created_at)
}

fn canonical_review_payload(view: &ReviewView) -> Result<String, HostReviewError> {
    let payload = BTreeMap::from([
        ("intent_hash", view.intent_hash.as_str()),
        ("manifest_hash", view.manifest_hash.as_str()),
        ("review_id", view.review_id.as_str()),
    ]);
    serde_json::to_string(&payload).map_err(|error| HostReviewError::Serialize(error.to_string()))
}

pub fn append_review_response(
    document: &mut Automerge,
    item: &ReviewResponseInboxItem,
) -> Result<(), HostReviewError> {
    let Some((value, response_items)) = document
        .get(&ROOT, "response_items")
        .map_err(|error| HostReviewError::DocumentRead(error.to_string()))?
    else {
        return Err(HostReviewError::MissingResponseItems);
    };
    if !matches!(value, Value::Object(ObjType::List)) {
        return Err(HostReviewError::ResponseItemsIsNotAList);
    }

    let insert_at = document.length(&response_items);
    let mut tx = document.transaction();
    autosurgeon::reconcile_insert(&mut tx, response_items, insert_at, item.clone())
        .map_err(|error| HostReviewError::Reconcile(error.to_string()))?;
    tx.commit();
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HostReviewError {
    MissingReviewDocument,
    MissingResponseItems,
    ResponseItemsIsNotAList,
    InactiveReview,
    SequenceExhausted,
    DocumentRead(String),
    Serialize(String),
    Reconcile(String),
}

impl fmt::Display for HostReviewError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingReviewDocument => write!(formatter, "review document is not ready"),
            Self::MissingResponseItems => {
                write!(formatter, "review document has no response_items")
            }
            Self::ResponseItemsIsNotAList => {
                write!(formatter, "review response_items is not a list")
            }
            Self::InactiveReview => write!(formatter, "review is not pending or deferred"),
            Self::SequenceExhausted => write!(formatter, "review response sequence is exhausted"),
            Self::DocumentRead(message) => {
                write!(formatter, "failed to read review document: {message}")
            }
            Self::Serialize(message) => {
                write!(formatter, "failed to serialize review response: {message}")
            }
            Self::Reconcile(message) => {
                write!(formatter, "failed to append review response: {message}")
            }
        }
    }
}

impl std::error::Error for HostReviewError {}
