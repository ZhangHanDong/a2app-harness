use serde::{Deserialize, Serialize};

use crate::{
    EffectiveDecision, ExecutionError, ExecutionIntent, GateBindingSnapshotV1, GateBindingV1,
    ParkDecision, PermissionLevel, PolicyDecision, Principal, ProtocolError, ProtocolErrorCode,
    Scope, canonical_json,
};

pub const PERSISTENT_REVIEW_SCHEMA_VERSION: u32 = 1;
pub const REVIEW_LIFETIME_MS: u64 = 86_400_000;

const PERSISTENT_REVIEW_ID_DOMAIN: &str = "cfp-lite/persistent-review-id/v1";
const REVIEW_ID_PREFIX: &str = "review:";
const REVIEW_STRING_LIMIT: usize = 128;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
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

/// A validated, expiry-bound capability subject for persistent human review.
///
/// This type is deliberately opaque. Persistence must pass through the
/// versioned snapshot constructor so a forged CRDT or WAL value cannot become
/// an authoritative binding by deserialization alone.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BoundReviewProposalV1 {
    binding: GateBindingV1,
    expected_reviewer: Principal,
    proposed_at_ms: u64,
    expires_at_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BoundReviewProposalSnapshotV1 {
    pub schema_version: u32,
    pub binding: GateBindingSnapshotV1,
    pub expected_reviewer_id: String,
    pub proposed_at_ms: u64,
    pub expires_at_ms: u64,
}

impl BoundReviewProposalV1 {
    pub fn try_new(
        binding: GateBindingV1,
        expected_reviewer: Principal,
        proposed_at_ms: u64,
        expires_at_ms: u64,
    ) -> Result<Self, ProtocolError> {
        // Re-run the public binding validator so this constructor remains a
        // complete trust boundary even if its caller restored persistence.
        let binding = GateBindingV1::try_from_snapshot(binding.to_snapshot())
            .map_err(execution_error_as_protocol)?;
        if binding.policy_decision() != PolicyDecision::Park
            || binding.effective_decision() != EffectiveDecision::Park
            || binding.permission() != Some(PermissionLevel::RequiresConfirmation)
            || !binding.enforced()
        {
            return Err(invalid_persistent_field(
                "binding",
                "persistent review requires an enforced Park binding",
            ));
        }
        validate_review_string("expected_reviewer_id", &expected_reviewer.id)?;
        let expected_expiry = proposed_at_ms
            .checked_add(REVIEW_LIFETIME_MS)
            .ok_or_else(|| {
                invalid_persistent_field("proposed_at_ms", "review lifetime overflows u64")
            })?;
        if expires_at_ms != expected_expiry {
            return Err(invalid_persistent_field(
                "expires_at_ms",
                "review expiry must equal proposal time plus the fixed lifetime",
            ));
        }
        Ok(Self {
            binding,
            expected_reviewer,
            proposed_at_ms,
            expires_at_ms,
        })
    }

    pub fn binding(&self) -> &GateBindingV1 {
        &self.binding
    }

    pub fn expected_reviewer(&self) -> &Principal {
        &self.expected_reviewer
    }

    pub fn proposed_at_ms(&self) -> u64 {
        self.proposed_at_ms
    }

    pub fn expires_at_ms(&self) -> u64 {
        self.expires_at_ms
    }

    pub fn to_snapshot(&self) -> BoundReviewProposalSnapshotV1 {
        BoundReviewProposalSnapshotV1 {
            schema_version: PERSISTENT_REVIEW_SCHEMA_VERSION,
            binding: self.binding.to_snapshot(),
            expected_reviewer_id: self.expected_reviewer.id.clone(),
            proposed_at_ms: self.proposed_at_ms,
            expires_at_ms: self.expires_at_ms,
        }
    }

    pub fn try_from_snapshot(
        snapshot: BoundReviewProposalSnapshotV1,
    ) -> Result<Self, ProtocolError> {
        validate_persistent_schema(snapshot.schema_version)?;
        let binding = GateBindingV1::try_from_snapshot(snapshot.binding)
            .map_err(execution_error_as_protocol)?;
        Self::try_new(
            binding,
            Principal {
                id: snapshot.expected_reviewer_id,
            },
            snapshot.proposed_at_ms,
            snapshot.expires_at_ms,
        )
    }
}

/// A reviewer decision after the Harness has replaced wire claims with its
/// transport-bound principal and authoritative observation time.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct BoundReviewDecisionV1 {
    review_id: String,
    intent_hash: String,
    manifest_hash: String,
    reviewer: Principal,
    scope: Scope,
    observed_at_ms: u64,
}

impl BoundReviewDecisionV1 {
    pub fn try_new(
        review_id: impl Into<String>,
        intent_hash: impl Into<String>,
        manifest_hash: impl Into<String>,
        reviewer: Principal,
        scope: Scope,
        observed_at_ms: u64,
    ) -> Result<Self, ProtocolError> {
        let decision = Self {
            review_id: review_id.into(),
            intent_hash: intent_hash.into(),
            manifest_hash: manifest_hash.into(),
            reviewer,
            scope,
            observed_at_ms,
        };
        validate_review_id("review_id", &decision.review_id)?;
        validate_review_hash("intent_hash", &decision.intent_hash)?;
        validate_review_hash("manifest_hash", &decision.manifest_hash)?;
        validate_review_string("reviewer_principal_id", &decision.reviewer.id)?;
        validate_review_string("scope_app_id", &decision.scope.app_id)?;
        Ok(decision)
    }

    pub fn review_id(&self) -> &str {
        &self.review_id
    }

    pub fn intent_hash(&self) -> &str {
        &self.intent_hash
    }

    pub fn manifest_hash(&self) -> &str {
        &self.manifest_hash
    }

    pub fn reviewer(&self) -> &Principal {
        &self.reviewer
    }

    pub fn scope(&self) -> &Scope {
        &self.scope
    }

    pub fn observed_at_ms(&self) -> u64 {
        self.observed_at_ms
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PersistentReviewRecord {
    proposal: BoundReviewProposalV1,
    review_id: String,
    inner_review_id: String,
    status: ReviewStatus,
}

impl PersistentReviewRecord {
    pub fn proposal(&self) -> &BoundReviewProposalV1 {
        &self.proposal
    }

    pub fn review_id(&self) -> &str {
        &self.review_id
    }

    pub fn status(&self) -> ReviewStatus {
        self.status
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PersistentReviewRecordSnapshotV1 {
    pub proposal: BoundReviewProposalSnapshotV1,
    pub review_id: String,
    pub status: ReviewStatus,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PersistentReviewChainSnapshotV1 {
    pub schema_version: u32,
    pub records: Vec<PersistentReviewRecordSnapshotV1>,
    pub active_review_id: Option<String>,
    pub next_proposal_seq: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PersistentReviewChain {
    inner: ReviewChain,
    records: Vec<PersistentReviewRecord>,
}

impl Default for PersistentReviewChain {
    fn default() -> Self {
        Self::new()
    }
}

impl PersistentReviewChain {
    pub fn new() -> Self {
        Self {
            inner: ReviewChain::new(),
            records: Vec::new(),
        }
    }

    pub fn records(&self) -> &[PersistentReviewRecord] {
        &self.records
    }

    pub fn active_review_id(&self) -> Option<&str> {
        let inner_id = self.inner.active_review_id()?;
        self.records
            .iter()
            .find(|record| record.inner_review_id == inner_id)
            .map(|record| record.review_id.as_str())
    }

    pub fn next_proposal_seq(&self) -> u64 {
        self.inner.next_proposal_seq()
    }

    pub fn apply(
        &self,
        event: PersistentReviewEvent,
    ) -> Result<(Self, PersistentReviewOutcome), ProtocolError> {
        match event {
            PersistentReviewEvent::Propose { proposal } => self.propose(proposal),
            PersistentReviewEvent::Approve { decision } => {
                self.apply_decision(decision, PersistentTransition::Approve)
            }
            PersistentReviewEvent::Reject { decision } => {
                self.apply_decision(decision, PersistentTransition::Reject)
            }
            PersistentReviewEvent::Defer { decision } => {
                self.apply_decision(decision, PersistentTransition::Defer)
            }
            PersistentReviewEvent::Withdraw {
                review_id,
                intent_hash,
                manifest_hash,
                observed_at_ms,
            } => self.apply_system_transition(
                review_id,
                intent_hash,
                manifest_hash,
                observed_at_ms,
                PersistentTransition::Withdraw,
            ),
            PersistentReviewEvent::Expire {
                review_id,
                intent_hash,
                manifest_hash,
                observed_at_ms,
            } => self.apply_system_transition(
                review_id,
                intent_hash,
                manifest_hash,
                observed_at_ms,
                PersistentTransition::Expire,
            ),
        }
    }

    pub fn to_snapshot(&self) -> PersistentReviewChainSnapshotV1 {
        PersistentReviewChainSnapshotV1 {
            schema_version: PERSISTENT_REVIEW_SCHEMA_VERSION,
            records: self
                .records
                .iter()
                .map(|record| PersistentReviewRecordSnapshotV1 {
                    proposal: record.proposal.to_snapshot(),
                    review_id: record.review_id.clone(),
                    status: record.status,
                })
                .collect(),
            active_review_id: self.active_review_id().map(|value| value.to_owned()),
            next_proposal_seq: self.next_proposal_seq(),
        }
    }

    pub fn try_from_snapshot(
        snapshot: PersistentReviewChainSnapshotV1,
    ) -> Result<Self, ProtocolError> {
        validate_persistent_schema(snapshot.schema_version)?;
        let mut restored = Self::new();
        for persisted in &snapshot.records {
            let proposal = BoundReviewProposalV1::try_from_snapshot(persisted.proposal.clone())?;
            let (proposed, outcome) =
                restored.apply(PersistentReviewEvent::Propose { proposal })?;
            let PersistentReviewOutcome::Proposed { review_id, .. } = outcome else {
                return Err(invalid_persistent_field(
                    "records",
                    "proposal did not produce a proposal outcome",
                ));
            };
            if review_id != persisted.review_id {
                return Err(review_binding_mismatch(
                    "review_id",
                    "persisted review ID does not match its bound proposal",
                ));
            }
            restored = proposed;
            restored = restored.restore_status(persisted.status, &review_id)?;
        }

        if restored.active_review_id() != snapshot.active_review_id.as_deref() {
            return Err(invalid_persistent_field(
                "active_review_id",
                "active slot does not match reconstructed review state",
            ));
        }
        if restored.next_proposal_seq() != snapshot.next_proposal_seq {
            return Err(invalid_persistent_field(
                "next_proposal_seq",
                "proposal sequence does not match reconstructed review state",
            ));
        }
        if restored
            .records
            .iter()
            .map(|record| record.status)
            .ne(snapshot.records.iter().map(|record| record.status))
        {
            return Err(invalid_persistent_field(
                "records.status",
                "record status does not match reconstructed review state",
            ));
        }
        Ok(restored)
    }

    fn propose(
        &self,
        proposal: BoundReviewProposalV1,
    ) -> Result<(Self, PersistentReviewOutcome), ProtocolError> {
        let proposal = BoundReviewProposalV1::try_from_snapshot(proposal.to_snapshot())?;
        let proposal_seq = self.inner.next_proposal_seq();
        let review_id = persistent_review_id(&proposal, proposal_seq);
        let replaced_review_id = self.active_review_id().map(|value| value.to_owned());
        let park = ParkDecision {
            intent: proposal.binding.intent().clone(),
            principal: proposal.binding.principal().clone(),
            scope: proposal.binding.scope().clone(),
        };
        let (inner, outcome) = self.inner.apply(ReviewEvent::Propose { park })?;
        let ReviewOutcome::Proposed {
            review_id: inner_review_id,
            ..
        } = outcome
        else {
            return Err(invalid_persistent_field(
                "inner_review",
                "core proposal did not produce a proposal outcome",
            ));
        };
        let mut records = self.records.clone();
        if let Some(replaced) = &replaced_review_id {
            let record = records
                .iter_mut()
                .find(|record| record.review_id == *replaced)
                .ok_or_else(|| review_not_found(replaced))?;
            record.status = ReviewStatus::Withdrawn;
        }
        records.push(PersistentReviewRecord {
            proposal,
            review_id: review_id.clone(),
            inner_review_id,
            status: ReviewStatus::Pending,
        });
        Ok((
            Self { inner, records },
            PersistentReviewOutcome::Proposed {
                review_id,
                replaced_review_id,
            },
        ))
    }

    fn apply_decision(
        &self,
        decision: BoundReviewDecisionV1,
        transition: PersistentTransition,
    ) -> Result<(Self, PersistentReviewOutcome), ProtocolError> {
        let index = self.record_index(&decision.review_id)?;
        let record = &self.records[index];
        validate_decision_binding(record, &decision)?;
        if decision.observed_at_ms >= record.proposal.expires_at_ms {
            return Err(ProtocolError {
                code: ProtocolErrorCode::InvalidReviewTransition,
                field: Some("observed_at_ms".into()),
                detail: Some("review decision is not valid at or after expiry".into()),
            });
        }
        self.apply_inner_transition(index, transition)
    }

    fn apply_system_transition(
        &self,
        review_id: String,
        intent_hash: String,
        manifest_hash: String,
        observed_at_ms: u64,
        transition: PersistentTransition,
    ) -> Result<(Self, PersistentReviewOutcome), ProtocolError> {
        validate_review_id("review_id", &review_id)?;
        validate_review_hash("intent_hash", &intent_hash)?;
        validate_review_hash("manifest_hash", &manifest_hash)?;
        let index = self.record_index(&review_id)?;
        let record = &self.records[index];
        validate_record_hashes(record, &intent_hash, &manifest_hash)?;
        if observed_at_ms < record.proposal.proposed_at_ms {
            return Err(invalid_persistent_field(
                "observed_at_ms",
                "system transition predates the proposal",
            ));
        }
        if transition == PersistentTransition::Expire
            && observed_at_ms < record.proposal.expires_at_ms
        {
            return Err(ProtocolError {
                code: ProtocolErrorCode::InvalidReviewTransition,
                field: Some("observed_at_ms".into()),
                detail: Some("review cannot expire before its bound expiry".into()),
            });
        }
        self.apply_inner_transition(index, transition)
    }

    fn apply_inner_transition(
        &self,
        index: usize,
        transition: PersistentTransition,
    ) -> Result<(Self, PersistentReviewOutcome), ProtocolError> {
        let record = &self.records[index];
        let event = transition.inner_event(record);
        let (inner, _) = self.inner.apply(event)?;
        let mut records = self.records.clone();
        records[index].status = transition.status();
        let outcome = transition.outcome(record);
        Ok((Self { inner, records }, outcome))
    }

    fn restore_status(self, status: ReviewStatus, review_id: &str) -> Result<Self, ProtocolError> {
        if status == ReviewStatus::Pending {
            return Ok(self);
        }
        let index = self.record_index(review_id)?;
        let record = &self.records[index];
        let (restored, _) = match status {
            ReviewStatus::Pending => return Ok(self),
            ReviewStatus::Approved => {
                self.apply_inner_transition(index, PersistentTransition::Approve)
            }
            ReviewStatus::Rejected => {
                self.apply_inner_transition(index, PersistentTransition::Reject)
            }
            ReviewStatus::Deferred => {
                self.apply_inner_transition(index, PersistentTransition::Defer)
            }
            ReviewStatus::Withdrawn => {
                self.apply_inner_transition(index, PersistentTransition::Withdraw)
            }
            ReviewStatus::Expired => {
                self.apply_inner_transition(index, PersistentTransition::Expire)
            }
        }
        .map_err(|_| {
            invalid_persistent_field(
                "records.status",
                format!(
                    "cannot reconstruct {status:?} review state for {}",
                    record.review_id
                ),
            )
        })?;
        Ok(restored)
    }

    fn record_index(&self, review_id: &str) -> Result<usize, ProtocolError> {
        self.records
            .iter()
            .position(|record| record.review_id == review_id)
            .ok_or_else(|| review_not_found(review_id))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PersistentReviewEvent {
    Propose {
        proposal: BoundReviewProposalV1,
    },
    Approve {
        decision: BoundReviewDecisionV1,
    },
    Reject {
        decision: BoundReviewDecisionV1,
    },
    Defer {
        decision: BoundReviewDecisionV1,
    },
    Withdraw {
        review_id: String,
        intent_hash: String,
        manifest_hash: String,
        observed_at_ms: u64,
    },
    Expire {
        review_id: String,
        intent_hash: String,
        manifest_hash: String,
        observed_at_ms: u64,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PersistentReviewOutcome {
    Proposed {
        review_id: String,
        replaced_review_id: Option<String>,
    },
    Approved {
        review_id: String,
        binding: GateBindingV1,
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PersistentTransition {
    Approve,
    Reject,
    Defer,
    Withdraw,
    Expire,
}

impl PersistentTransition {
    fn status(self) -> ReviewStatus {
        match self {
            Self::Approve => ReviewStatus::Approved,
            Self::Reject => ReviewStatus::Rejected,
            Self::Defer => ReviewStatus::Deferred,
            Self::Withdraw => ReviewStatus::Withdrawn,
            Self::Expire => ReviewStatus::Expired,
        }
    }

    fn inner_event(self, record: &PersistentReviewRecord) -> ReviewEvent {
        let review_id = record.inner_review_id.clone();
        let intent_hash = record.proposal.binding.intent_hash().to_owned();
        match self {
            Self::Approve => ReviewEvent::Approve {
                review_id,
                intent_hash,
            },
            Self::Reject => ReviewEvent::Reject {
                review_id,
                intent_hash,
            },
            Self::Defer => ReviewEvent::Defer {
                review_id,
                intent_hash,
            },
            Self::Withdraw => ReviewEvent::Withdraw {
                review_id,
                intent_hash,
            },
            Self::Expire => ReviewEvent::Expire {
                review_id,
                intent_hash,
            },
        }
    }

    fn outcome(self, record: &PersistentReviewRecord) -> PersistentReviewOutcome {
        let review_id = record.review_id.clone();
        match self {
            Self::Approve => PersistentReviewOutcome::Approved {
                review_id,
                binding: record.proposal.binding.clone(),
            },
            Self::Reject => PersistentReviewOutcome::Rejected { review_id },
            Self::Defer => PersistentReviewOutcome::Deferred { review_id },
            Self::Withdraw => PersistentReviewOutcome::Withdrawn { review_id },
            Self::Expire => PersistentReviewOutcome::Expired { review_id },
        }
    }
}

fn validate_decision_binding(
    record: &PersistentReviewRecord,
    decision: &BoundReviewDecisionV1,
) -> Result<(), ProtocolError> {
    validate_record_hashes(record, &decision.intent_hash, &decision.manifest_hash)?;
    if decision.reviewer != record.proposal.expected_reviewer {
        return Err(review_binding_mismatch(
            "reviewer_principal_id",
            "reviewer principal does not match the proposal transport binding",
        ));
    }
    if decision.scope != *record.proposal.binding.scope() {
        return Err(review_binding_mismatch(
            "scope_app_id",
            "review scope does not match the proposal binding",
        ));
    }
    Ok(())
}

fn validate_record_hashes(
    record: &PersistentReviewRecord,
    intent_hash: &str,
    manifest_hash: &str,
) -> Result<(), ProtocolError> {
    if intent_hash != record.proposal.binding.intent_hash() {
        return Err(review_binding_mismatch(
            "intent_hash",
            "intent hash does not match the proposal binding",
        ));
    }
    if manifest_hash != record.proposal.binding.manifest_hash() {
        return Err(review_binding_mismatch(
            "manifest_hash",
            "manifest hash does not match the proposal binding",
        ));
    }
    Ok(())
}

fn persistent_review_id(proposal: &BoundReviewProposalV1, proposal_seq: u64) -> String {
    let subject = serde_json::json!({
        "binding": proposal.binding.to_snapshot(),
        "domain": PERSISTENT_REVIEW_ID_DOMAIN,
        "expected_reviewer_id": proposal.expected_reviewer.id,
        "expires_at_ms": proposal.expires_at_ms,
        "proposal_seq": proposal_seq,
        "proposed_at_ms": proposal.proposed_at_ms,
    });
    format!(
        "{REVIEW_ID_PREFIX}{}",
        blake3::hash(canonical_json(&subject).as_bytes()).to_hex()
    )
}

fn validate_persistent_schema(schema_version: u32) -> Result<(), ProtocolError> {
    if schema_version != PERSISTENT_REVIEW_SCHEMA_VERSION {
        return Err(ProtocolError {
            code: ProtocolErrorCode::UnsupportedProtocolVersion,
            field: Some("schema_version".into()),
            detail: Some(format!(
                "unsupported persistent review schema: {schema_version}"
            )),
        });
    }
    Ok(())
}

fn validate_review_id(field: &str, value: &str) -> Result<(), ProtocolError> {
    let Some(hash) = value.strip_prefix(REVIEW_ID_PREFIX) else {
        return Err(invalid_persistent_field(
            field,
            "review ID must have the review: prefix",
        ));
    };
    validate_review_hash(field, hash)
}

fn validate_review_hash(field: &str, value: &str) -> Result<(), ProtocolError> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
    {
        return Err(invalid_persistent_field(
            field,
            "hash must be 64 lowercase hex bytes",
        ));
    }
    Ok(())
}

fn validate_review_string(field: &str, value: &str) -> Result<(), ProtocolError> {
    if value.is_empty() || value.len() > REVIEW_STRING_LIMIT {
        return Err(invalid_persistent_field(
            field,
            "required string must be non-empty and within the size limit",
        ));
    }
    Ok(())
}

fn execution_error_as_protocol(error: ExecutionError) -> ProtocolError {
    error.protocol_error().clone()
}

fn invalid_persistent_field(field: &str, detail: impl Into<String>) -> ProtocolError {
    ProtocolError {
        code: ProtocolErrorCode::InvalidField,
        field: Some(field.into()),
        detail: Some(detail.into()),
    }
}

fn review_binding_mismatch(field: &str, detail: impl Into<String>) -> ProtocolError {
    ProtocolError {
        code: ProtocolErrorCode::ReviewBindingMismatch,
        field: Some(field.into()),
        detail: Some(detail.into()),
    }
}
