use serde::Serialize;

use crate::{
    ExecutionIntent, ParkDecision, Principal, ProtocolError, ProtocolErrorCode, Scope,
    canonical_json,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum ReviewStatus {
    Pending,
    Approved,
    Rejected,
    Deferred,
    Withdrawn,
    Expired,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ReviewRecord {
    proposal_seq: u64,
    review_id: String,
    intent_hash: String,
    principal: Principal,
    scope: Scope,
    intent: ExecutionIntent,
    status: ReviewStatus,
}

impl ReviewRecord {
    pub fn proposal_seq(&self) -> u64 {
        self.proposal_seq
    }

    pub fn review_id(&self) -> &str {
        &self.review_id
    }

    pub fn intent_hash(&self) -> &str {
        &self.intent_hash
    }

    pub fn principal(&self) -> &Principal {
        &self.principal
    }

    pub fn scope(&self) -> &Scope {
        &self.scope
    }

    pub fn intent(&self) -> &ExecutionIntent {
        &self.intent
    }

    pub fn status(&self) -> ReviewStatus {
        self.status
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ReviewChain {
    records: Vec<ReviewRecord>,
    active_review_id: Option<String>,
    next_proposal_seq: u64,
}

impl Default for ReviewChain {
    fn default() -> Self {
        Self::new()
    }
}

impl ReviewChain {
    pub fn new() -> Self {
        Self {
            records: Vec::new(),
            active_review_id: None,
            next_proposal_seq: 1,
        }
    }

    pub fn records(&self) -> &[ReviewRecord] {
        &self.records
    }

    pub fn active_review_id(&self) -> Option<&str> {
        self.active_review_id.as_deref()
    }

    pub fn next_proposal_seq(&self) -> u64 {
        self.next_proposal_seq
    }

    pub fn apply(&self, event: ReviewEvent) -> Result<(ReviewChain, ReviewOutcome), ProtocolError> {
        match event {
            ReviewEvent::Propose { park } => self.propose(park),
            ReviewEvent::Approve {
                review_id,
                intent_hash,
            } => self.transition(review_id, intent_hash, Transition::Approve),
            ReviewEvent::Reject {
                review_id,
                intent_hash,
            } => self.transition(review_id, intent_hash, Transition::Reject),
            ReviewEvent::Defer {
                review_id,
                intent_hash,
            } => self.transition(review_id, intent_hash, Transition::Defer),
            ReviewEvent::Withdraw {
                review_id,
                intent_hash,
            } => self.transition(review_id, intent_hash, Transition::Withdraw),
            ReviewEvent::Expire {
                review_id,
                intent_hash,
            } => self.transition(review_id, intent_hash, Transition::Expire),
        }
    }

    fn propose(&self, park: ParkDecision) -> Result<(ReviewChain, ReviewOutcome), ProtocolError> {
        park.intent.validate_integrity()?;

        let proposal_seq = self.next_proposal_seq;
        let next_proposal_seq = proposal_seq.checked_add(1).ok_or_else(|| ProtocolError {
            code: ProtocolErrorCode::InvalidField,
            field: Some("next_proposal_seq".into()),
            detail: Some("proposal sequence exhausted".into()),
        })?;
        let review_id = review_id(&park, proposal_seq);
        let intent_hash = park.intent.intent_hash().to_owned();
        let mut next = self.clone();

        let replaced_review_id = if let Some(active_review_id) = &self.active_review_id {
            let active = next
                .records
                .iter_mut()
                .find(|record| record.review_id == *active_review_id)
                .ok_or_else(|| review_not_found(active_review_id))?;
            if !matches!(
                active.status,
                ReviewStatus::Pending | ReviewStatus::Deferred
            ) {
                return Err(invalid_transition(active_review_id, active.status));
            }
            active.status = ReviewStatus::Withdrawn;
            Some(active_review_id.clone())
        } else {
            None
        };

        next.records.push(ReviewRecord {
            proposal_seq,
            review_id: review_id.clone(),
            intent_hash,
            principal: park.principal,
            scope: park.scope,
            intent: park.intent,
            status: ReviewStatus::Pending,
        });
        next.active_review_id = Some(review_id.clone());
        next.next_proposal_seq = next_proposal_seq;

        Ok((
            next,
            ReviewOutcome::Proposed {
                review_id,
                replaced_review_id,
            },
        ))
    }

    fn transition(
        &self,
        review_id: String,
        intent_hash: String,
        transition: Transition,
    ) -> Result<(ReviewChain, ReviewOutcome), ProtocolError> {
        let record_index = self
            .records
            .iter()
            .position(|record| record.review_id == review_id)
            .ok_or_else(|| review_not_found(&review_id))?;
        let record = &self.records[record_index];

        if record.intent_hash != intent_hash {
            return Err(ProtocolError {
                code: ProtocolErrorCode::ReviewBindingMismatch,
                field: Some("intent_hash".into()),
                detail: Some("review ID and intent hash do not identify the same proposal".into()),
            });
        }

        let next_status = transition
            .next_status(record.status)
            .ok_or_else(|| invalid_transition(&review_id, record.status))?;
        let outcome = match transition {
            Transition::Approve => ReviewOutcome::Approved {
                review_id: review_id.clone(),
                intent: record.intent.clone(),
            },
            Transition::Reject => ReviewOutcome::Rejected {
                review_id: review_id.clone(),
            },
            Transition::Defer => ReviewOutcome::Deferred {
                review_id: review_id.clone(),
            },
            Transition::Withdraw => ReviewOutcome::Withdrawn {
                review_id: review_id.clone(),
            },
            Transition::Expire => ReviewOutcome::Expired {
                review_id: review_id.clone(),
            },
        };
        let mut next = self.clone();
        next.records[record_index].status = next_status;
        if next_status != ReviewStatus::Deferred {
            next.active_review_id = None;
        }

        Ok((next, outcome))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum ReviewEvent {
    Propose {
        park: ParkDecision,
    },
    Approve {
        review_id: String,
        intent_hash: String,
    },
    Reject {
        review_id: String,
        intent_hash: String,
    },
    Defer {
        review_id: String,
        intent_hash: String,
    },
    Withdraw {
        review_id: String,
        intent_hash: String,
    },
    Expire {
        review_id: String,
        intent_hash: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum ReviewOutcome {
    Proposed {
        review_id: String,
        replaced_review_id: Option<String>,
    },
    Approved {
        review_id: String,
        intent: ExecutionIntent,
    },
    Rejected {
        review_id: String,
    },
    Deferred {
        review_id: String,
    },
    Withdrawn {
        review_id: String,
    },
    Expired {
        review_id: String,
    },
}

#[derive(Clone, Copy)]
enum Transition {
    Approve,
    Reject,
    Defer,
    Withdraw,
    Expire,
}

impl Transition {
    fn next_status(self, status: ReviewStatus) -> Option<ReviewStatus> {
        match (status, self) {
            (ReviewStatus::Pending | ReviewStatus::Deferred, Self::Approve) => {
                Some(ReviewStatus::Approved)
            }
            (ReviewStatus::Pending | ReviewStatus::Deferred, Self::Reject) => {
                Some(ReviewStatus::Rejected)
            }
            (ReviewStatus::Pending, Self::Defer) => Some(ReviewStatus::Deferred),
            (ReviewStatus::Pending | ReviewStatus::Deferred, Self::Withdraw) => {
                Some(ReviewStatus::Withdrawn)
            }
            (ReviewStatus::Pending | ReviewStatus::Deferred, Self::Expire) => {
                Some(ReviewStatus::Expired)
            }
            _ => None,
        }
    }
}

fn review_id(park: &ParkDecision, proposal_seq: u64) -> String {
    let subject = serde_json::json!({
        "intent_hash": park.intent.intent_hash(),
        "principal_id": park.principal.id,
        "scope_app_id": park.scope.app_id,
        "proposal_seq": proposal_seq,
    });
    format!(
        "review:{}",
        blake3::hash(canonical_json(&subject).as_bytes()).to_hex()
    )
}

fn review_not_found(review_id: &str) -> ProtocolError {
    ProtocolError {
        code: ProtocolErrorCode::ReviewNotFound,
        field: Some("review_id".into()),
        detail: Some(format!("review not found: {review_id}")),
    }
}

fn invalid_transition(review_id: &str, status: ReviewStatus) -> ProtocolError {
    ProtocolError {
        code: ProtocolErrorCode::InvalidReviewTransition,
        field: Some("review_id".into()),
        detail: Some(format!(
            "review {review_id} cannot transition from {status:?}"
        )),
    }
}
