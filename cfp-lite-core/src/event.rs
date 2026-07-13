use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::{
    AcceptedIngress, BoundReviewDecisionV1, EffectiveDecision, ExecutionBook, ExecutionOutcome,
    ExecutionState, GateBindingV1, GateProfile, PermissionLevel, PersistentReviewRecord,
    PolicyDecision, ProtocolErrorCode, REVIEW_LIFETIME_MS, RejectedIngressFact, RetryClass,
    ReviewStatus, canonical_json, envelope::valid_action_grammar, stable_execution_id,
    validate_execution_state_transition, validate_redacted_error_ref, validate_redacted_result_ref,
};

pub const RUNTIME_EVENT_SCHEMA_VERSION: u32 = 3;
pub const RUNTIME_PROJECTION_SCHEMA_VERSION: u32 = 3;
pub const RUNTIME_REDUCER_VERSION: u32 = 3;

const ID_LIMIT: usize = 128;
const ACTION_LIMIT: usize = 128;
const CREATED_AT_LIMIT: usize = 64;
const INTERACTION_PROPOSED: &str = "interaction.proposed";
const INTERACTION_REJECTED: &str = "interaction.rejected";
const COMMAND_RECEIVED: &str = "command.received";
const CAPABILITY_EVALUATED: &str = "capability.evaluated";
const EXECUTION_REQUESTED: &str = "execution.requested";
const EXECUTION_DISPATCH_STARTED: &str = "execution.dispatch_started";
const EXECUTION_RESULT_OBSERVED: &str = "execution.result_observed";
const EXECUTION_FAILED: &str = "execution.failed";
const EXECUTION_RECONCILE_REQUIRED: &str = "execution.reconcile_required";
const REVIEW_PROPOSED: &str = "review.proposed";
const REVIEW_APPROVED: &str = "review.approved";
const REVIEW_REJECTED: &str = "review.rejected";
const REVIEW_DEFERRED: &str = "review.deferred";
const REVIEW_WITHDRAWN: &str = "review.withdrawn";
const REVIEW_EXPIRED: &str = "review.expired";
const REVIEW_DECISION_IGNORED: &str = "review.decision_ignored";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RuntimeEventErrorCode {
    UnsupportedSchemaVersion,
    InvalidField,
    InvalidLogSequence,
    DuplicateEventId,
    InvalidParent,
    InvalidSourceBinding,
    InvalidExecutionBinding,
    InvalidStateTransition,
    CursorOutOfRange,
    InvalidProjection,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RuntimeEventError {
    pub code: RuntimeEventErrorCode,
    pub field: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct InteractionProposedV1 {
    pub request_id: String,
    pub app_id: String,
    pub principal_id: String,
    pub producer_id: String,
    pub producer_sequence: u64,
    pub action: String,
    pub created_at: String,
    pub claimed_actor_hash: Option<String>,
    pub payload_hash: String,
    pub intent_hash: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct InteractionRejectedV1 {
    pub request_id: Option<String>,
    pub app_id: Option<String>,
    pub principal_id: String,
    pub producer_id: String,
    pub producer_sequence: u64,
    pub action: Option<String>,
    pub created_at: Option<String>,
    pub fingerprint: String,
    pub code: ProtocolErrorCode,
    pub field: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CommandReceivedV1 {
    pub source_event_id: String,
    pub action: String,
    pub payload_hash: String,
    pub intent_hash: String,
    pub principal_id: String,
    pub scope_app_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CapabilityEvaluatedV1 {
    pub source_event_id: String,
    pub action: String,
    pub intent_hash: String,
    pub principal_id: String,
    pub scope_app_id: String,
    pub manifest_hash: String,
    pub profile: GateProfile,
    pub permission: Option<PermissionLevel>,
    pub policy_decision: PolicyDecision,
    pub effective_decision: EffectiveDecision,
    pub enforced: bool,
    pub compatibility_override: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionFactV1 {
    pub execution_id: String,
    pub source_event_id: String,
    pub intent_hash: String,
    pub state: ExecutionState,
    pub retry_class: RetryClass,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionResultFactV1 {
    pub execution_id: String,
    pub source_event_id: String,
    pub intent_hash: String,
    pub state: ExecutionState,
    pub retry_class: RetryClass,
    pub result_ref: Option<String>,
    pub code: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReviewFactV1 {
    pub review_id: String,
    pub source_event_id: String,
    pub response_id: Option<String>,
    pub action: String,
    pub intent_hash: String,
    pub principal_id: String,
    pub scope_app_id: String,
    pub manifest_hash: String,
    pub proposed_at_ms: u64,
    pub expires_at_ms: u64,
    pub observed_at_ms: Option<u64>,
    pub status: ReviewStatus,
    pub execution_id: Option<String>,
    pub code: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "fact")]
pub enum RuntimeEventBodyV2 {
    InteractionProposed(InteractionProposedV1),
    InteractionRejected(InteractionRejectedV1),
    CommandReceived(CommandReceivedV1),
    CapabilityEvaluated(CapabilityEvaluatedV1),
    ExecutionRequested(ExecutionFactV1),
    ExecutionDispatchStarted(ExecutionFactV1),
    ExecutionResultObserved(ExecutionResultFactV1),
    ExecutionFailed(ExecutionResultFactV1),
    ExecutionReconcileRequired(ExecutionResultFactV1),
    ReviewProposed(ReviewFactV1),
    ReviewApproved(ReviewFactV1),
    ReviewRejected(ReviewFactV1),
    ReviewDeferred(ReviewFactV1),
    ReviewWithdrawn(ReviewFactV1),
    ReviewExpired(ReviewFactV1),
    ReviewDecisionIgnored(ReviewFactV1),
}

/// Current schema name. The V2 alias remains the persisted API spelling used
/// by S4d consumers while they move to the schema-v3 variants.
pub type RuntimeEventBodyV3 = RuntimeEventBodyV2;

/// Versioned persistence representation for one authoritative runtime fact.
///
/// Public fields are untrusted persistence bytes until `validate` or a
/// `RuntimeProjection` reducer accepts the complete event.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RuntimeEvent {
    pub schema_version: u32,
    pub log_seq: u64,
    pub event_id: String,
    pub parent_event_id: Option<String>,
    pub event_type: String,
    pub body: RuntimeEventBodyV2,
}

impl RuntimeEvent {
    pub fn interaction_proposed(
        log_seq: u64,
        accepted: &AcceptedIngress,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        let claimed_actor_hash = accepted.item().claimed_actor().map(|actor| {
            hash_canonical(
                &serde_json::to_value(actor).expect("claimed actor serialization cannot fail"),
            )
        });
        let event = Self {
            schema_version: RUNTIME_EVENT_SCHEMA_VERSION,
            log_seq,
            event_id: accepted.item().ingress_id().to_owned(),
            parent_event_id,
            event_type: INTERACTION_PROPOSED.to_owned(),
            body: RuntimeEventBodyV2::InteractionProposed(InteractionProposedV1 {
                request_id: accepted.item().request_id().to_owned(),
                app_id: accepted.item().app_id().to_owned(),
                principal_id: accepted.principal().id.clone(),
                producer_id: accepted.item().producer_id().to_owned(),
                producer_sequence: accepted.item().producer_sequence(),
                action: accepted.item().action().to_owned(),
                created_at: accepted.item().created_at().to_owned(),
                claimed_actor_hash,
                payload_hash: accepted.intent().payload_hash().to_owned(),
                intent_hash: accepted.intent().intent_hash().to_owned(),
            }),
        };
        event.validate()?;
        Ok(event)
    }

    pub fn interaction_rejected(
        log_seq: u64,
        rejected: &RejectedIngressFact,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        let event = Self {
            schema_version: RUNTIME_EVENT_SCHEMA_VERSION,
            log_seq,
            event_id: rejected.ingress_id.clone(),
            parent_event_id,
            event_type: INTERACTION_REJECTED.to_owned(),
            body: RuntimeEventBodyV2::InteractionRejected(InteractionRejectedV1 {
                request_id: rejected.request_id.clone(),
                app_id: rejected.app_id.clone(),
                principal_id: rejected.stream_key.principal_id.clone(),
                producer_id: rejected.stream_key.producer_id.clone(),
                producer_sequence: rejected.producer_sequence,
                action: rejected.action.clone(),
                created_at: rejected.created_at.clone(),
                fingerprint: rejected.fingerprint.clone(),
                code: rejected.code,
                field: rejected.field.clone(),
            }),
        };
        event.validate()?;
        Ok(event)
    }

    pub fn command_received(
        log_seq: u64,
        binding: &GateBindingV1,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        let event = Self {
            schema_version: RUNTIME_EVENT_SCHEMA_VERSION,
            log_seq,
            event_id: binding.source_event_id().to_owned(),
            parent_event_id,
            event_type: COMMAND_RECEIVED.to_owned(),
            body: RuntimeEventBodyV2::CommandReceived(CommandReceivedV1 {
                source_event_id: binding.source_event_id().to_owned(),
                action: binding.intent().action().to_owned(),
                payload_hash: binding.intent().payload_hash().to_owned(),
                intent_hash: binding.intent_hash().to_owned(),
                principal_id: binding.principal().id.clone(),
                scope_app_id: binding.scope().app_id.clone(),
            }),
        };
        event.validate()?;
        Ok(event)
    }

    pub fn capability_evaluated(
        log_seq: u64,
        event_id: impl Into<String>,
        binding: &GateBindingV1,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        let event = Self {
            schema_version: RUNTIME_EVENT_SCHEMA_VERSION,
            log_seq,
            event_id: event_id.into(),
            parent_event_id,
            event_type: CAPABILITY_EVALUATED.to_owned(),
            body: RuntimeEventBodyV2::CapabilityEvaluated(CapabilityEvaluatedV1 {
                source_event_id: binding.source_event_id().to_owned(),
                action: binding.intent().action().to_owned(),
                intent_hash: binding.intent_hash().to_owned(),
                principal_id: binding.principal().id.clone(),
                scope_app_id: binding.scope().app_id.clone(),
                manifest_hash: binding.manifest_hash().to_owned(),
                profile: binding.profile(),
                permission: binding.permission(),
                policy_decision: binding.policy_decision(),
                effective_decision: binding.effective_decision(),
                enforced: binding.enforced(),
                compatibility_override: binding.compatibility_override(),
            }),
        };
        event.validate()?;
        Ok(event)
    }

    pub fn review_proposed(
        log_seq: u64,
        event_id: impl Into<String>,
        record: &PersistentReviewRecord,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        Self::review_fact_event(
            log_seq,
            event_id.into(),
            REVIEW_PROPOSED,
            record,
            None,
            None,
            None,
            None,
            None,
            parent_event_id,
        )
    }

    pub fn review_approved(
        log_seq: u64,
        event_id: impl Into<String>,
        response_id: impl Into<String>,
        record: &PersistentReviewRecord,
        decision: &BoundReviewDecisionV1,
        execution_id: &str,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        require_review_decision_binding(record, decision)?;
        Self::review_fact_event(
            log_seq,
            event_id.into(),
            REVIEW_APPROVED,
            record,
            Some(response_id.into()),
            Some(decision),
            Some(decision.observed_at_ms()),
            Some(execution_id.to_owned()),
            None,
            parent_event_id,
        )
    }

    pub fn review_rejected(
        log_seq: u64,
        event_id: impl Into<String>,
        response_id: impl Into<String>,
        record: &PersistentReviewRecord,
        decision: &BoundReviewDecisionV1,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        require_review_decision_binding(record, decision)?;
        Self::review_fact_event(
            log_seq,
            event_id.into(),
            REVIEW_REJECTED,
            record,
            Some(response_id.into()),
            Some(decision),
            Some(decision.observed_at_ms()),
            None,
            None,
            parent_event_id,
        )
    }

    pub fn review_deferred(
        log_seq: u64,
        event_id: impl Into<String>,
        response_id: impl Into<String>,
        record: &PersistentReviewRecord,
        decision: &BoundReviewDecisionV1,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        require_review_decision_binding(record, decision)?;
        Self::review_fact_event(
            log_seq,
            event_id.into(),
            REVIEW_DEFERRED,
            record,
            Some(response_id.into()),
            Some(decision),
            Some(decision.observed_at_ms()),
            None,
            None,
            parent_event_id,
        )
    }

    pub fn review_withdrawn(
        log_seq: u64,
        event_id: impl Into<String>,
        record: &PersistentReviewRecord,
        observed_at_ms: u64,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        Self::review_fact_event(
            log_seq,
            event_id.into(),
            REVIEW_WITHDRAWN,
            record,
            None,
            None,
            Some(observed_at_ms),
            None,
            None,
            parent_event_id,
        )
    }

    pub fn review_expired(
        log_seq: u64,
        event_id: impl Into<String>,
        record: &PersistentReviewRecord,
        observed_at_ms: u64,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        Self::review_fact_event(
            log_seq,
            event_id.into(),
            REVIEW_EXPIRED,
            record,
            None,
            None,
            Some(observed_at_ms),
            None,
            None,
            parent_event_id,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn review_decision_ignored(
        log_seq: u64,
        event_id: impl Into<String>,
        response_id: impl Into<String>,
        record: &PersistentReviewRecord,
        decision: &BoundReviewDecisionV1,
        code: impl Into<String>,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        Self::review_fact_event(
            log_seq,
            event_id.into(),
            REVIEW_DECISION_IGNORED,
            record,
            Some(response_id.into()),
            Some(decision),
            Some(decision.observed_at_ms()),
            None,
            Some(code.into()),
            parent_event_id,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn review_fact_event(
        log_seq: u64,
        event_id: String,
        event_type: &str,
        record: &PersistentReviewRecord,
        response_id: Option<String>,
        decision: Option<&BoundReviewDecisionV1>,
        observed_at_ms: Option<u64>,
        execution_id: Option<String>,
        code: Option<String>,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        let proposal = record.proposal();
        let binding = proposal.binding();
        let fact = ReviewFactV1 {
            review_id: record.review_id().to_owned(),
            source_event_id: binding.source_event_id().to_owned(),
            response_id,
            action: binding.intent().action().to_owned(),
            intent_hash: binding.intent_hash().to_owned(),
            principal_id: decision
                .map(|decision| decision.reviewer().id.clone())
                .unwrap_or_else(|| proposal.expected_reviewer().id.clone()),
            scope_app_id: binding.scope().app_id.clone(),
            manifest_hash: binding.manifest_hash().to_owned(),
            proposed_at_ms: proposal.proposed_at_ms(),
            expires_at_ms: proposal.expires_at_ms(),
            observed_at_ms,
            status: record.status(),
            execution_id,
            code,
        };
        let body = match event_type {
            REVIEW_PROPOSED => RuntimeEventBodyV2::ReviewProposed(fact),
            REVIEW_APPROVED => RuntimeEventBodyV2::ReviewApproved(fact),
            REVIEW_REJECTED => RuntimeEventBodyV2::ReviewRejected(fact),
            REVIEW_DEFERRED => RuntimeEventBodyV2::ReviewDeferred(fact),
            REVIEW_WITHDRAWN => RuntimeEventBodyV2::ReviewWithdrawn(fact),
            REVIEW_EXPIRED => RuntimeEventBodyV2::ReviewExpired(fact),
            REVIEW_DECISION_IGNORED => RuntimeEventBodyV2::ReviewDecisionIgnored(fact),
            _ => {
                return Err(event_error(
                    RuntimeEventErrorCode::InvalidField,
                    "event_type",
                ));
            }
        };
        let event = Self {
            schema_version: RUNTIME_EVENT_SCHEMA_VERSION,
            log_seq,
            event_id,
            parent_event_id,
            event_type: event_type.to_owned(),
            body,
        };
        event.validate()?;
        Ok(event)
    }

    pub fn execution_requested(
        log_seq: u64,
        event_id: impl Into<String>,
        book: &ExecutionBook,
        outcome: &ExecutionOutcome,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        Self::execution_fact_event(
            log_seq,
            event_id.into(),
            book,
            outcome,
            ExecutionState::Requested,
            EXECUTION_REQUESTED,
            parent_event_id,
        )
    }

    pub fn execution_dispatch_started(
        log_seq: u64,
        event_id: impl Into<String>,
        book: &ExecutionBook,
        outcome: &ExecutionOutcome,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        Self::execution_fact_event(
            log_seq,
            event_id.into(),
            book,
            outcome,
            ExecutionState::DispatchStarted,
            EXECUTION_DISPATCH_STARTED,
            parent_event_id,
        )
    }

    pub fn execution_result_observed(
        log_seq: u64,
        event_id: impl Into<String>,
        book: &ExecutionBook,
        outcome: &ExecutionOutcome,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        Self::execution_result_event(
            log_seq,
            event_id.into(),
            book,
            outcome,
            ExecutionState::ResultObserved,
            EXECUTION_RESULT_OBSERVED,
            parent_event_id,
        )
    }

    pub fn execution_failed(
        log_seq: u64,
        event_id: impl Into<String>,
        book: &ExecutionBook,
        outcome: &ExecutionOutcome,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        Self::execution_result_event(
            log_seq,
            event_id.into(),
            book,
            outcome,
            ExecutionState::Failed,
            EXECUTION_FAILED,
            parent_event_id,
        )
    }

    pub fn execution_reconcile_required(
        log_seq: u64,
        event_id: impl Into<String>,
        book: &ExecutionBook,
        outcome: &ExecutionOutcome,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        Self::execution_result_event(
            log_seq,
            event_id.into(),
            book,
            outcome,
            ExecutionState::ReconcileRequired,
            EXECUTION_RECONCILE_REQUIRED,
            parent_event_id,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn execution_fact_event(
        log_seq: u64,
        event_id: String,
        book: &ExecutionBook,
        outcome: &ExecutionOutcome,
        expected_state: ExecutionState,
        event_type: &str,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        let facts = execution_outcome_facts(book, outcome, expected_state)?;
        let body = ExecutionFactV1 {
            execution_id: facts.execution_id,
            source_event_id: facts.source_event_id,
            intent_hash: facts.intent_hash,
            state: facts.state,
            retry_class: facts.retry_class,
        };
        let body = match expected_state {
            ExecutionState::Requested => RuntimeEventBodyV2::ExecutionRequested(body),
            ExecutionState::DispatchStarted => RuntimeEventBodyV2::ExecutionDispatchStarted(body),
            _ => {
                return Err(event_error(
                    RuntimeEventErrorCode::InvalidStateTransition,
                    "body.state",
                ));
            }
        };
        let event = Self {
            schema_version: RUNTIME_EVENT_SCHEMA_VERSION,
            log_seq,
            event_id,
            parent_event_id,
            event_type: event_type.to_owned(),
            body,
        };
        event.validate()?;
        Ok(event)
    }

    #[allow(clippy::too_many_arguments)]
    fn execution_result_event(
        log_seq: u64,
        event_id: String,
        book: &ExecutionBook,
        outcome: &ExecutionOutcome,
        expected_state: ExecutionState,
        event_type: &str,
        parent_event_id: Option<String>,
    ) -> Result<Self, RuntimeEventError> {
        let facts = execution_outcome_facts(book, outcome, expected_state)?;
        let body = ExecutionResultFactV1 {
            execution_id: facts.execution_id,
            source_event_id: facts.source_event_id,
            intent_hash: facts.intent_hash,
            state: facts.state,
            retry_class: facts.retry_class,
            result_ref: facts.result_ref,
            code: facts.code,
        };
        let body = match expected_state {
            ExecutionState::ResultObserved => RuntimeEventBodyV2::ExecutionResultObserved(body),
            ExecutionState::Failed => RuntimeEventBodyV2::ExecutionFailed(body),
            ExecutionState::ReconcileRequired => {
                RuntimeEventBodyV2::ExecutionReconcileRequired(body)
            }
            _ => {
                return Err(event_error(
                    RuntimeEventErrorCode::InvalidStateTransition,
                    "body.state",
                ));
            }
        };
        let event = Self {
            schema_version: RUNTIME_EVENT_SCHEMA_VERSION,
            log_seq,
            event_id,
            parent_event_id,
            event_type: event_type.to_owned(),
            body,
        };
        event.validate()?;
        Ok(event)
    }

    pub fn validate(&self) -> Result<(), RuntimeEventError> {
        if self.schema_version != RUNTIME_EVENT_SCHEMA_VERSION {
            return Err(event_error(
                RuntimeEventErrorCode::UnsupportedSchemaVersion,
                "schema_version",
            ));
        }
        if self.log_seq == 0 {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidLogSequence,
                "log_seq",
            ));
        }
        validate_bounded("event_id", &self.event_id, ID_LIMIT)?;
        if let Some(parent) = &self.parent_event_id {
            validate_bounded("parent_event_id", parent, ID_LIMIT)?;
        }

        match &self.body {
            RuntimeEventBodyV2::InteractionProposed(body) => {
                require_event_type(&self.event_type, INTERACTION_PROPOSED)?;
                validate_proposed(body)?;
            }
            RuntimeEventBodyV2::InteractionRejected(body) => {
                require_event_type(&self.event_type, INTERACTION_REJECTED)?;
                validate_rejected(body)?;
            }
            RuntimeEventBodyV2::CommandReceived(body) => {
                require_event_type(&self.event_type, COMMAND_RECEIVED)?;
                validate_command(body)?;
                if self.event_id != body.source_event_id {
                    return Err(event_error(
                        RuntimeEventErrorCode::InvalidSourceBinding,
                        "event_id",
                    ));
                }
            }
            RuntimeEventBodyV2::CapabilityEvaluated(body) => {
                require_event_type(&self.event_type, CAPABILITY_EVALUATED)?;
                validate_capability(body)?;
            }
            RuntimeEventBodyV2::ExecutionRequested(body) => {
                require_event_type(&self.event_type, EXECUTION_REQUESTED)?;
                validate_execution_fact(body, ExecutionState::Requested)?;
            }
            RuntimeEventBodyV2::ExecutionDispatchStarted(body) => {
                require_event_type(&self.event_type, EXECUTION_DISPATCH_STARTED)?;
                validate_execution_fact(body, ExecutionState::DispatchStarted)?;
            }
            RuntimeEventBodyV2::ExecutionResultObserved(body) => {
                require_event_type(&self.event_type, EXECUTION_RESULT_OBSERVED)?;
                validate_execution_result_fact(body, ExecutionState::ResultObserved)?;
            }
            RuntimeEventBodyV2::ExecutionFailed(body) => {
                require_event_type(&self.event_type, EXECUTION_FAILED)?;
                validate_execution_result_fact(body, ExecutionState::Failed)?;
            }
            RuntimeEventBodyV2::ExecutionReconcileRequired(body) => {
                require_event_type(&self.event_type, EXECUTION_RECONCILE_REQUIRED)?;
                validate_execution_result_fact(body, ExecutionState::ReconcileRequired)?;
            }
            RuntimeEventBodyV2::ReviewProposed(body) => {
                require_event_type(&self.event_type, REVIEW_PROPOSED)?;
                validate_review_fact(body, ReviewFactKind::Proposed)?;
            }
            RuntimeEventBodyV2::ReviewApproved(body) => {
                require_event_type(&self.event_type, REVIEW_APPROVED)?;
                validate_review_fact(body, ReviewFactKind::Approved)?;
            }
            RuntimeEventBodyV2::ReviewRejected(body) => {
                require_event_type(&self.event_type, REVIEW_REJECTED)?;
                validate_review_fact(body, ReviewFactKind::Rejected)?;
            }
            RuntimeEventBodyV2::ReviewDeferred(body) => {
                require_event_type(&self.event_type, REVIEW_DEFERRED)?;
                validate_review_fact(body, ReviewFactKind::Deferred)?;
            }
            RuntimeEventBodyV2::ReviewWithdrawn(body) => {
                require_event_type(&self.event_type, REVIEW_WITHDRAWN)?;
                validate_review_fact(body, ReviewFactKind::Withdrawn)?;
            }
            RuntimeEventBodyV2::ReviewExpired(body) => {
                require_event_type(&self.event_type, REVIEW_EXPIRED)?;
                validate_review_fact(body, ReviewFactKind::Expired)?;
            }
            RuntimeEventBodyV2::ReviewDecisionIgnored(body) => {
                require_event_type(&self.event_type, REVIEW_DECISION_IGNORED)?;
                validate_review_fact(body, ReviewFactKind::DecisionIgnored)?;
            }
        }
        Ok(())
    }

    fn interaction_routing(
        &self,
    ) -> Option<(Option<&str>, Option<&str>, ProjectedInteractionState)> {
        match &self.body {
            RuntimeEventBodyV2::InteractionProposed(body) => Some((
                Some(&body.app_id),
                Some(&body.request_id),
                ProjectedInteractionState::Proposed,
            )),
            RuntimeEventBodyV2::InteractionRejected(body) => Some((
                body.app_id.as_deref(),
                body.request_id.as_deref(),
                ProjectedInteractionState::Rejected,
            )),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
struct ExecutionOutcomeFacts {
    execution_id: String,
    source_event_id: String,
    intent_hash: String,
    state: ExecutionState,
    retry_class: RetryClass,
    result_ref: Option<String>,
    code: Option<String>,
}

fn execution_outcome_facts(
    book: &ExecutionBook,
    outcome: &ExecutionOutcome,
    expected_state: ExecutionState,
) -> Result<ExecutionOutcomeFacts, RuntimeEventError> {
    let (outcome_execution_id, outcome_state, outcome_result_ref, outcome_code) = match outcome {
        ExecutionOutcome::Requested { execution_id } => {
            (execution_id, ExecutionState::Requested, None, None)
        }
        ExecutionOutcome::DispatchStarted { execution_id } => {
            (execution_id, ExecutionState::DispatchStarted, None, None)
        }
        ExecutionOutcome::ResultObserved {
            execution_id,
            result_ref,
        } => (
            execution_id,
            ExecutionState::ResultObserved,
            result_ref.as_deref(),
            None,
        ),
        ExecutionOutcome::Failed { execution_id, code } => (
            execution_id,
            ExecutionState::Failed,
            None,
            Some(code.as_str()),
        ),
        ExecutionOutcome::ReconcileRequired { execution_id, code } => (
            execution_id,
            ExecutionState::ReconcileRequired,
            None,
            Some(code.as_str()),
        ),
    };
    if outcome_state != expected_state {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidStateTransition,
            "body.state",
        ));
    }
    let snapshot = book.to_snapshot();
    let entry = snapshot
        .ledger
        .iter()
        .find(|entry| entry.execution_id == *outcome_execution_id)
        .ok_or_else(|| {
            event_error(
                RuntimeEventErrorCode::InvalidExecutionBinding,
                "body.execution_id",
            )
        })?;
    if entry.state != outcome_state
        || entry.result_ref.as_deref() != outcome_result_ref
        || entry.code.as_deref() != outcome_code
    {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidExecutionBinding,
            "body.execution_id",
        ));
    }
    Ok(ExecutionOutcomeFacts {
        execution_id: entry.execution_id.clone(),
        source_event_id: entry.source_event_id.clone(),
        intent_hash: entry.intent_hash.clone(),
        state: entry.state,
        retry_class: entry.retry_class,
        result_ref: entry.result_ref.clone(),
        code: entry.code.clone(),
    })
}

fn require_event_type(actual: &str, expected: &str) -> Result<(), RuntimeEventError> {
    if actual != expected {
        return Err(event_error(RuntimeEventErrorCode::InvalidField, "type"));
    }
    Ok(())
}

fn validate_proposed(body: &InteractionProposedV1) -> Result<(), RuntimeEventError> {
    validate_bounded("body.request_id", &body.request_id, ID_LIMIT)?;
    validate_bounded("body.app_id", &body.app_id, ID_LIMIT)?;
    validate_bounded("body.principal_id", &body.principal_id, ID_LIMIT)?;
    validate_bounded("body.producer_id", &body.producer_id, ID_LIMIT)?;
    validate_action("body.action", &body.action)?;
    validate_bounded("body.created_at", &body.created_at, CREATED_AT_LIMIT)?;
    if body.producer_sequence == 0 {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.producer_sequence",
        ));
    }
    if body
        .claimed_actor_hash
        .as_deref()
        .is_some_and(|hash| !valid_hash(hash))
    {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.claimed_actor_hash",
        ));
    }
    validate_hash("body.payload_hash", &body.payload_hash)?;
    validate_hash("body.intent_hash", &body.intent_hash)?;
    if body.intent_hash != intent_hash(&body.action, &body.payload_hash) {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.intent_hash",
        ));
    }
    Ok(())
}

fn validate_rejected(body: &InteractionRejectedV1) -> Result<(), RuntimeEventError> {
    validate_optional_bounded("body.request_id", body.request_id.as_deref(), ID_LIMIT)?;
    validate_optional_bounded("body.app_id", body.app_id.as_deref(), ID_LIMIT)?;
    validate_bounded("body.principal_id", &body.principal_id, ID_LIMIT)?;
    validate_bounded("body.producer_id", &body.producer_id, ID_LIMIT)?;
    validate_optional_bounded("body.action", body.action.as_deref(), ACTION_LIMIT)?;
    if body
        .action
        .as_deref()
        .is_some_and(|action| !valid_action_grammar(action))
    {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.action",
        ));
    }
    validate_optional_bounded(
        "body.created_at",
        body.created_at.as_deref(),
        CREATED_AT_LIMIT,
    )?;
    if body.producer_sequence == 0 {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.producer_sequence",
        ));
    }
    validate_hash("body.fingerprint", &body.fingerprint)?;
    let valid_rejection = match body.code {
        ProtocolErrorCode::UnsupportedProtocolVersion => body.field.as_deref() == Some("protocol"),
        ProtocolErrorCode::InvalidField => body.field.as_deref().is_some_and(|field| {
            matches!(
                field,
                "request_id"
                    | "app_id"
                    | "claimed_actor.kind"
                    | "claimed_actor.id"
                    | "action"
                    | "payload"
                    | "created_at"
            )
        }),
        _ => false,
    };
    if !valid_rejection {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.code",
        ));
    }
    let impossible_safe_field = match body.field.as_deref() {
        Some("request_id") if body.request_id.is_some() => Some("body.request_id"),
        Some("app_id") if body.app_id.is_some() => Some("body.app_id"),
        Some("action") if body.action.is_some() => Some("body.action"),
        Some("created_at") if body.created_at.is_some() => Some("body.created_at"),
        _ => None,
    };
    if let Some(field) = impossible_safe_field {
        return Err(event_error(RuntimeEventErrorCode::InvalidField, field));
    }
    Ok(())
}

fn validate_command(body: &CommandReceivedV1) -> Result<(), RuntimeEventError> {
    validate_bounded("body.source_event_id", &body.source_event_id, ID_LIMIT)?;
    validate_action("body.action", &body.action)?;
    validate_hash("body.payload_hash", &body.payload_hash)?;
    validate_hash("body.intent_hash", &body.intent_hash)?;
    validate_bounded("body.principal_id", &body.principal_id, ID_LIMIT)?;
    validate_bounded("body.scope_app_id", &body.scope_app_id, ID_LIMIT)?;
    if body.intent_hash != intent_hash(&body.action, &body.payload_hash) {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidSourceBinding,
            "body.intent_hash",
        ));
    }
    Ok(())
}

fn validate_capability(body: &CapabilityEvaluatedV1) -> Result<(), RuntimeEventError> {
    validate_bounded("body.source_event_id", &body.source_event_id, ID_LIMIT)?;
    validate_action("body.action", &body.action)?;
    validate_hash("body.intent_hash", &body.intent_hash)?;
    validate_bounded("body.principal_id", &body.principal_id, ID_LIMIT)?;
    validate_bounded("body.scope_app_id", &body.scope_app_id, ID_LIMIT)?;
    validate_hash("body.manifest_hash", &body.manifest_hash)?;
    validate_gate_decision(
        body.profile,
        body.permission,
        body.policy_decision,
        body.effective_decision,
        body.enforced,
        body.compatibility_override,
    )
}

fn validate_gate_decision(
    profile: GateProfile,
    permission: Option<PermissionLevel>,
    policy_decision: PolicyDecision,
    effective_decision: EffectiveDecision,
    enforced: bool,
    compatibility_override: bool,
) -> Result<(), RuntimeEventError> {
    let expected_permission = match policy_decision {
        PolicyDecision::ReadOnly => Some(PermissionLevel::ReadOnly),
        PolicyDecision::AutoExecutable => Some(PermissionLevel::AutoExecutable),
        PolicyDecision::Park => Some(PermissionLevel::RequiresConfirmation),
        PolicyDecision::RefuseUnknown => None,
        PolicyDecision::RefuseForbidden => Some(PermissionLevel::Forbidden),
    };
    if permission != expected_permission {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.permission",
        ));
    }
    if enforced != (profile == GateProfile::Enforce) {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.enforced",
        ));
    }
    let expected_effective = match (policy_decision, enforced) {
        (PolicyDecision::ReadOnly, _) => EffectiveDecision::Query,
        (PolicyDecision::AutoExecutable, _) => EffectiveDecision::Dispatch,
        (PolicyDecision::Park, true) => EffectiveDecision::Park,
        (PolicyDecision::RefuseUnknown | PolicyDecision::RefuseForbidden, true) => {
            EffectiveDecision::Refuse
        }
        (
            PolicyDecision::Park | PolicyDecision::RefuseUnknown | PolicyDecision::RefuseForbidden,
            false,
        ) => EffectiveDecision::CompatibilityDispatch,
    };
    if effective_decision != expected_effective {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.effective_decision",
        ));
    }
    if compatibility_override != (effective_decision == EffectiveDecision::CompatibilityDispatch) {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.compatibility_override",
        ));
    }
    Ok(())
}

fn validate_execution_fact(
    body: &ExecutionFactV1,
    expected_state: ExecutionState,
) -> Result<(), RuntimeEventError> {
    validate_execution_identity(&body.execution_id, &body.source_event_id, &body.intent_hash)?;
    if body.state != expected_state {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidStateTransition,
            "body.state",
        ));
    }
    Ok(())
}

fn validate_execution_result_fact(
    body: &ExecutionResultFactV1,
    expected_state: ExecutionState,
) -> Result<(), RuntimeEventError> {
    validate_execution_identity(&body.execution_id, &body.source_event_id, &body.intent_hash)?;
    if body.state != expected_state {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidStateTransition,
            "body.state",
        ));
    }
    if let Some(result_ref) = body.result_ref.as_deref() {
        validate_redacted_result_ref(result_ref)
            .map_err(|_| event_error(RuntimeEventErrorCode::InvalidField, "body.result_ref"))?;
    }
    if let Some(code) = body.code.as_deref() {
        validate_redacted_error_ref(code)
            .map_err(|_| event_error(RuntimeEventErrorCode::InvalidField, "body.code"))?;
    }
    match body.state {
        ExecutionState::ResultObserved if body.code.is_none() => Ok(()),
        ExecutionState::Failed if body.result_ref.is_none() && body.code.is_some() => Ok(()),
        ExecutionState::ReconcileRequired
            if body.retry_class == RetryClass::AmbiguousExternalEffect
                && body.result_ref.is_none()
                && body.code.is_some() =>
        {
            Ok(())
        }
        _ => Err(event_error(
            RuntimeEventErrorCode::InvalidStateTransition,
            "body.state",
        )),
    }
}

fn validate_execution_identity(
    execution_id: &str,
    source_event_id: &str,
    intent_hash: &str,
) -> Result<(), RuntimeEventError> {
    validate_bounded("body.execution_id", execution_id, ID_LIMIT)?;
    validate_bounded("body.source_event_id", source_event_id, ID_LIMIT)?;
    validate_hash("body.intent_hash", intent_hash)?;
    let expected = stable_execution_id(source_event_id, intent_hash).map_err(|_| {
        event_error(
            RuntimeEventErrorCode::InvalidExecutionBinding,
            "body.execution_id",
        )
    })?;
    if execution_id != expected {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidExecutionBinding,
            "body.execution_id",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum ReviewFactKind {
    Proposed,
    Approved,
    Rejected,
    Deferred,
    Withdrawn,
    Expired,
    DecisionIgnored,
}

fn validate_review_fact(
    body: &ReviewFactV1,
    kind: ReviewFactKind,
) -> Result<(), RuntimeEventError> {
    validate_review_id("body.review_id", &body.review_id)?;
    validate_bounded("body.source_event_id", &body.source_event_id, ID_LIMIT)?;
    validate_optional_bounded("body.response_id", body.response_id.as_deref(), ID_LIMIT)?;
    validate_action("body.action", &body.action)?;
    validate_hash("body.intent_hash", &body.intent_hash)?;
    validate_bounded("body.principal_id", &body.principal_id, ID_LIMIT)?;
    validate_bounded("body.scope_app_id", &body.scope_app_id, ID_LIMIT)?;
    validate_hash("body.manifest_hash", &body.manifest_hash)?;
    if body.proposed_at_ms.checked_add(REVIEW_LIFETIME_MS) != Some(body.expires_at_ms) {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidField,
            "body.expires_at_ms",
        ));
    }
    if let Some(code) = body.code.as_deref() {
        validate_action("body.code", code)?;
    }

    let shape_is_valid = match kind {
        ReviewFactKind::Proposed => {
            body.status == ReviewStatus::Pending
                && body.response_id.is_none()
                && body.observed_at_ms.is_none()
                && body.execution_id.is_none()
                && body.code.is_none()
        }
        ReviewFactKind::Approved => {
            body.status == ReviewStatus::Approved
                && body.response_id.is_some()
                && body
                    .observed_at_ms
                    .is_some_and(|time| time < body.expires_at_ms)
                && body.execution_id.is_some()
                && body.code.is_none()
        }
        ReviewFactKind::Rejected => {
            body.status == ReviewStatus::Rejected
                && body.response_id.is_some()
                && body
                    .observed_at_ms
                    .is_some_and(|time| time < body.expires_at_ms)
                && body.execution_id.is_none()
                && body.code.is_none()
        }
        ReviewFactKind::Deferred => {
            body.status == ReviewStatus::Deferred
                && body.response_id.is_some()
                && body
                    .observed_at_ms
                    .is_some_and(|time| time < body.expires_at_ms)
                && body.execution_id.is_none()
                && body.code.is_none()
        }
        ReviewFactKind::Withdrawn => {
            body.status == ReviewStatus::Withdrawn
                && body.response_id.is_none()
                && body
                    .observed_at_ms
                    .is_some_and(|time| time >= body.proposed_at_ms)
                && body.execution_id.is_none()
                && body.code.is_none()
        }
        ReviewFactKind::Expired => {
            body.status == ReviewStatus::Expired
                && body.response_id.is_none()
                && body
                    .observed_at_ms
                    .is_some_and(|time| time >= body.expires_at_ms)
                && body.execution_id.is_none()
                && body.code.is_none()
        }
        ReviewFactKind::DecisionIgnored => {
            body.response_id.is_some()
                && body.observed_at_ms.is_some()
                && body.execution_id.is_none()
                && body.code.is_some()
        }
    };
    if !shape_is_valid {
        let field = if body.execution_id.is_some() && !matches!(kind, ReviewFactKind::Approved) {
            "body.execution_id"
        } else {
            "body.status"
        };
        return Err(event_error(
            RuntimeEventErrorCode::InvalidExecutionBinding,
            field,
        ));
    }
    if let Some(execution_id) = body.execution_id.as_deref() {
        validate_execution_identity(execution_id, &body.source_event_id, &body.intent_hash)?;
    }
    Ok(())
}

fn validate_review_id(field: &str, value: &str) -> Result<(), RuntimeEventError> {
    let Some(hash) = value.strip_prefix("review:") else {
        return Err(event_error(RuntimeEventErrorCode::InvalidField, field));
    };
    validate_hash(field, hash)
}

fn require_review_decision_binding(
    record: &PersistentReviewRecord,
    decision: &BoundReviewDecisionV1,
) -> Result<(), RuntimeEventError> {
    let proposal = record.proposal();
    let binding = proposal.binding();
    if decision.review_id() != record.review_id()
        || decision.intent_hash() != binding.intent_hash()
        || decision.manifest_hash() != binding.manifest_hash()
        || decision.reviewer() != proposal.expected_reviewer()
        || decision.scope() != binding.scope()
    {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidSourceBinding,
            "body.review_id",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ProjectedInteractionState {
    Proposed,
    Rejected,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RuntimeRequestProjection {
    pub event_ids: Vec<String>,
    pub latest_event_id: String,
    pub state: ProjectedInteractionState,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RuntimeAppProjection {
    pub event_ids: Vec<String>,
    pub request_ids: BTreeSet<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RuntimeCommandProjection {
    pub source_event_id: String,
    pub action: String,
    pub payload_hash: String,
    pub intent_hash: String,
    pub principal_id: String,
    pub scope_app_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RuntimeGateProjection {
    pub source_event_id: String,
    pub action: String,
    pub intent_hash: String,
    pub principal_id: String,
    pub scope_app_id: String,
    pub manifest_hash: String,
    pub profile: GateProfile,
    pub permission: Option<PermissionLevel>,
    pub policy_decision: PolicyDecision,
    pub effective_decision: EffectiveDecision,
    pub enforced: bool,
    pub compatibility_override: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RuntimeExecutionProjection {
    pub execution_id: String,
    pub source_event_id: String,
    pub intent_hash: String,
    pub state: ExecutionState,
    pub retry_class: RetryClass,
    pub result_ref: Option<String>,
    pub code: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RuntimeReviewProjection {
    pub review_id: String,
    pub source_event_id: String,
    pub action: String,
    pub intent_hash: String,
    pub principal_id: String,
    pub scope_app_id: String,
    pub manifest_hash: String,
    pub proposed_at_ms: u64,
    pub expires_at_ms: u64,
    pub status: ReviewStatus,
    pub execution_id: Option<String>,
    pub latest_response_id: Option<String>,
    pub latest_observed_at_ms: Option<u64>,
    pub latest_code: Option<String>,
    pub ignored_decision_count: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct RuntimeProjection {
    schema_version: u32,
    reducer_version: u32,
    head_log_seq: u64,
    event_order: Vec<String>,
    source_event_ids: Vec<String>,
    execution_order: Vec<String>,
    review_order: Vec<String>,
    requests: BTreeMap<String, BTreeMap<String, RuntimeRequestProjection>>,
    apps: BTreeMap<String, RuntimeAppProjection>,
    commands: BTreeMap<String, RuntimeCommandProjection>,
    gates: BTreeMap<String, RuntimeGateProjection>,
    executions: BTreeMap<String, RuntimeExecutionProjection>,
    reviews: BTreeMap<String, RuntimeReviewProjection>,
    projection_hash: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RuntimeProjectionSnapshotV2 {
    pub schema_version: u32,
    pub reducer_version: u32,
    pub head_log_seq: u64,
    pub event_order: Vec<String>,
    pub source_event_ids: Vec<String>,
    pub execution_order: Vec<String>,
    pub review_order: Vec<String>,
    pub requests: BTreeMap<String, BTreeMap<String, RuntimeRequestProjection>>,
    pub apps: BTreeMap<String, RuntimeAppProjection>,
    pub commands: BTreeMap<String, RuntimeCommandProjection>,
    pub gates: BTreeMap<String, RuntimeGateProjection>,
    pub executions: BTreeMap<String, RuntimeExecutionProjection>,
    pub reviews: BTreeMap<String, RuntimeReviewProjection>,
    pub projection_hash: String,
}

pub type RuntimeProjectionSnapshotV3 = RuntimeProjectionSnapshotV2;

impl Default for RuntimeProjection {
    fn default() -> Self {
        let mut snapshot = RuntimeProjectionSnapshotV2 {
            schema_version: RUNTIME_PROJECTION_SCHEMA_VERSION,
            reducer_version: RUNTIME_REDUCER_VERSION,
            head_log_seq: 0,
            event_order: Vec::new(),
            source_event_ids: Vec::new(),
            execution_order: Vec::new(),
            review_order: Vec::new(),
            requests: BTreeMap::new(),
            apps: BTreeMap::new(),
            commands: BTreeMap::new(),
            gates: BTreeMap::new(),
            executions: BTreeMap::new(),
            reviews: BTreeMap::new(),
            projection_hash: String::new(),
        };
        snapshot.projection_hash = projection_hash(&snapshot);
        Self::from_validated_snapshot(snapshot)
    }
}

impl RuntimeProjection {
    pub fn rebuild(history: &[RuntimeEvent]) -> Result<Self, RuntimeEventError> {
        Self::default().apply(history)
    }

    pub fn apply(&self, batch: &[RuntimeEvent]) -> Result<Self, RuntimeEventError> {
        validate_projection_snapshot(&self.to_snapshot())?;
        let mut next = self.clone();
        let mut known_ids = next.event_order.iter().cloned().collect::<BTreeSet<_>>();
        let mut expected_review_execution: Option<(String, String, String)> = None;

        for event in batch {
            event.validate()?;
            if let Some((execution_id, source_event_id, intent_hash)) =
                expected_review_execution.take()
            {
                let RuntimeEventBodyV2::ExecutionRequested(fact) = &event.body else {
                    return Err(event_error(
                        RuntimeEventErrorCode::InvalidExecutionBinding,
                        "review.execution_id",
                    ));
                };
                if fact.execution_id != execution_id
                    || fact.source_event_id != source_event_id
                    || fact.intent_hash != intent_hash
                {
                    return Err(event_error(
                        RuntimeEventErrorCode::InvalidExecutionBinding,
                        "review.execution_id",
                    ));
                }
            }
            let expected = next
                .head_log_seq
                .checked_add(1)
                .ok_or_else(|| event_error(RuntimeEventErrorCode::InvalidLogSequence, "log_seq"))?;
            if event.log_seq != expected {
                return Err(event_error(
                    RuntimeEventErrorCode::InvalidLogSequence,
                    "log_seq",
                ));
            }
            if known_ids.contains(&event.event_id) {
                return Err(event_error(
                    RuntimeEventErrorCode::DuplicateEventId,
                    "event_id",
                ));
            }
            if event
                .parent_event_id
                .as_ref()
                .is_some_and(|parent| !known_ids.contains(parent))
            {
                return Err(event_error(
                    RuntimeEventErrorCode::InvalidParent,
                    "parent_event_id",
                ));
            }

            next.apply_event(event)?;
            if let RuntimeEventBodyV2::ReviewApproved(fact) = &event.body {
                expected_review_execution = Some((
                    fact.execution_id.clone().ok_or_else(|| {
                        event_error(
                            RuntimeEventErrorCode::InvalidExecutionBinding,
                            "review.execution_id",
                        )
                    })?,
                    fact.source_event_id.clone(),
                    fact.intent_hash.clone(),
                ));
            }
            next.head_log_seq = event.log_seq;
            next.event_order.push(event.event_id.clone());
            known_ids.insert(event.event_id.clone());
        }
        if expected_review_execution.is_some() {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidExecutionBinding,
                "review.execution_id",
            ));
        }
        let snapshot = next.to_snapshot();
        next.projection_hash = projection_hash(&snapshot);
        Ok(next)
    }

    fn apply_event(&mut self, event: &RuntimeEvent) -> Result<(), RuntimeEventError> {
        if let Some((app_id, request_id, state)) = event.interaction_routing()
            && let Some(app_id) = app_id
        {
            let app = self
                .apps
                .entry(app_id.to_owned())
                .or_insert_with(|| RuntimeAppProjection {
                    event_ids: Vec::new(),
                    request_ids: BTreeSet::new(),
                });
            app.event_ids.push(event.event_id.clone());
            if let Some(request_id) = request_id {
                app.request_ids.insert(request_id.to_owned());
                let request = self
                    .requests
                    .entry(app_id.to_owned())
                    .or_default()
                    .entry(request_id.to_owned())
                    .or_insert_with(|| RuntimeRequestProjection {
                        event_ids: Vec::new(),
                        latest_event_id: event.event_id.clone(),
                        state,
                    });
                request.event_ids.push(event.event_id.clone());
                request.latest_event_id = event.event_id.clone();
                request.state = state;
            }
        }

        match &event.body {
            RuntimeEventBodyV2::CommandReceived(body) => self.apply_command(body),
            RuntimeEventBodyV2::CapabilityEvaluated(body) => self.apply_capability(body),
            RuntimeEventBodyV2::ExecutionRequested(body) => self.apply_execution_requested(body),
            RuntimeEventBodyV2::ExecutionDispatchStarted(body) => {
                self.apply_execution_dispatch_started(body)
            }
            RuntimeEventBodyV2::ExecutionResultObserved(body)
            | RuntimeEventBodyV2::ExecutionFailed(body)
            | RuntimeEventBodyV2::ExecutionReconcileRequired(body) => {
                self.apply_execution_result(body)
            }
            RuntimeEventBodyV2::ReviewProposed(body) => self.apply_review_proposed(body),
            RuntimeEventBodyV2::ReviewApproved(body)
            | RuntimeEventBodyV2::ReviewRejected(body)
            | RuntimeEventBodyV2::ReviewDeferred(body)
            | RuntimeEventBodyV2::ReviewWithdrawn(body)
            | RuntimeEventBodyV2::ReviewExpired(body) => self.apply_review_transition(body),
            RuntimeEventBodyV2::ReviewDecisionIgnored(body) => self.apply_review_ignored(body),
            RuntimeEventBodyV2::InteractionProposed(_)
            | RuntimeEventBodyV2::InteractionRejected(_) => Ok(()),
        }
    }

    fn apply_command(&mut self, body: &CommandReceivedV1) -> Result<(), RuntimeEventError> {
        if self.commands.contains_key(&body.source_event_id) {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.source_event_id",
            ));
        }
        self.source_event_ids.push(body.source_event_id.clone());
        self.commands.insert(
            body.source_event_id.clone(),
            RuntimeCommandProjection {
                source_event_id: body.source_event_id.clone(),
                action: body.action.clone(),
                payload_hash: body.payload_hash.clone(),
                intent_hash: body.intent_hash.clone(),
                principal_id: body.principal_id.clone(),
                scope_app_id: body.scope_app_id.clone(),
            },
        );
        Ok(())
    }

    fn apply_capability(&mut self, body: &CapabilityEvaluatedV1) -> Result<(), RuntimeEventError> {
        let command = self.commands.get(&body.source_event_id).ok_or_else(|| {
            event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.source_event_id",
            )
        })?;
        if body.action != command.action {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.action",
            ));
        }
        if body.intent_hash != command.intent_hash {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.intent_hash",
            ));
        }
        if body.principal_id != command.principal_id {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.principal_id",
            ));
        }
        if body.scope_app_id != command.scope_app_id {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.scope_app_id",
            ));
        }
        if let Some(existing) = self.gates.get(&body.source_event_id)
            && (existing.effective_decision != EffectiveDecision::Park
                || existing.manifest_hash == body.manifest_hash
                || existing.profile != body.profile)
        {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.source_event_id",
            ));
        }
        self.gates.insert(
            body.source_event_id.clone(),
            RuntimeGateProjection {
                source_event_id: body.source_event_id.clone(),
                action: body.action.clone(),
                intent_hash: body.intent_hash.clone(),
                principal_id: body.principal_id.clone(),
                scope_app_id: body.scope_app_id.clone(),
                manifest_hash: body.manifest_hash.clone(),
                profile: body.profile,
                permission: body.permission,
                policy_decision: body.policy_decision,
                effective_decision: body.effective_decision,
                enforced: body.enforced,
                compatibility_override: body.compatibility_override,
            },
        );
        Ok(())
    }

    fn apply_review_proposed(&mut self, body: &ReviewFactV1) -> Result<(), RuntimeEventError> {
        if self.reviews.contains_key(&body.review_id) {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.review_id",
            ));
        }
        let command = self.commands.get(&body.source_event_id).ok_or_else(|| {
            event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.source_event_id",
            )
        })?;
        let gate = self.gates.get(&body.source_event_id).ok_or_else(|| {
            event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.source_event_id",
            )
        })?;
        if body.action != command.action
            || body.action != gate.action
            || body.intent_hash != command.intent_hash
            || body.intent_hash != gate.intent_hash
            || body.scope_app_id != command.scope_app_id
            || body.scope_app_id != gate.scope_app_id
            || body.manifest_hash != gate.manifest_hash
            || gate.effective_decision != EffectiveDecision::Park
            || !gate.enforced
        {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.source_event_id",
            ));
        }
        self.review_order.push(body.review_id.clone());
        self.reviews.insert(
            body.review_id.clone(),
            RuntimeReviewProjection {
                review_id: body.review_id.clone(),
                source_event_id: body.source_event_id.clone(),
                action: body.action.clone(),
                intent_hash: body.intent_hash.clone(),
                principal_id: body.principal_id.clone(),
                scope_app_id: body.scope_app_id.clone(),
                manifest_hash: body.manifest_hash.clone(),
                proposed_at_ms: body.proposed_at_ms,
                expires_at_ms: body.expires_at_ms,
                status: ReviewStatus::Pending,
                execution_id: None,
                latest_response_id: None,
                latest_observed_at_ms: None,
                latest_code: None,
                ignored_decision_count: 0,
            },
        );
        Ok(())
    }

    fn apply_review_transition(&mut self, body: &ReviewFactV1) -> Result<(), RuntimeEventError> {
        let review = self.reviews.get_mut(&body.review_id).ok_or_else(|| {
            event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.review_id",
            )
        })?;
        require_projected_review_identity(review, body)?;
        let legal = match (review.status, body.status) {
            (ReviewStatus::Pending, ReviewStatus::Deferred)
            | (
                ReviewStatus::Pending | ReviewStatus::Deferred,
                ReviewStatus::Approved
                | ReviewStatus::Rejected
                | ReviewStatus::Withdrawn
                | ReviewStatus::Expired,
            ) => true,
            _ => false,
        };
        if !legal {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidStateTransition,
                "body.status",
            ));
        }
        review.status = body.status;
        review.execution_id = body.execution_id.clone();
        review.latest_response_id = body.response_id.clone();
        review.latest_observed_at_ms = body.observed_at_ms;
        review.latest_code = None;
        Ok(())
    }

    fn apply_review_ignored(&mut self, body: &ReviewFactV1) -> Result<(), RuntimeEventError> {
        let review = self.reviews.get_mut(&body.review_id).ok_or_else(|| {
            event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.review_id",
            )
        })?;
        require_projected_review_identity(review, body)?;
        if review.status != body.status {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidStateTransition,
                "body.status",
            ));
        }
        review.latest_response_id = body.response_id.clone();
        review.latest_observed_at_ms = body.observed_at_ms;
        review.latest_code = body.code.clone();
        review.ignored_decision_count =
            review
                .ignored_decision_count
                .checked_add(1)
                .ok_or_else(|| {
                    event_error(
                        RuntimeEventErrorCode::InvalidProjection,
                        "review.ignored_decision_count",
                    )
                })?;
        Ok(())
    }

    fn apply_execution_requested(
        &mut self,
        body: &ExecutionFactV1,
    ) -> Result<(), RuntimeEventError> {
        self.validate_execution_source(
            &body.source_event_id,
            &body.intent_hash,
            &body.execution_id,
            body.retry_class,
        )?;
        if self.executions.contains_key(&body.execution_id) {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidExecutionBinding,
                "body.execution_id",
            ));
        }
        self.execution_order.push(body.execution_id.clone());
        self.executions.insert(
            body.execution_id.clone(),
            RuntimeExecutionProjection {
                execution_id: body.execution_id.clone(),
                source_event_id: body.source_event_id.clone(),
                intent_hash: body.intent_hash.clone(),
                state: body.state,
                retry_class: body.retry_class,
                result_ref: None,
                code: None,
            },
        );
        Ok(())
    }

    fn apply_execution_dispatch_started(
        &mut self,
        body: &ExecutionFactV1,
    ) -> Result<(), RuntimeEventError> {
        self.validate_execution_source(
            &body.source_event_id,
            &body.intent_hash,
            &body.execution_id,
            body.retry_class,
        )?;
        self.require_fifo_head(&body.execution_id)?;
        let execution = self
            .executions
            .get_mut(&body.execution_id)
            .ok_or_else(invalid_state)?;
        require_projected_execution_identity(execution, body)?;
        validate_execution_state_transition(execution.state, body.state, execution.retry_class)
            .map_err(runtime_transition_error)?;
        execution.state = ExecutionState::DispatchStarted;
        Ok(())
    }

    fn apply_execution_result(
        &mut self,
        body: &ExecutionResultFactV1,
    ) -> Result<(), RuntimeEventError> {
        self.validate_execution_source(
            &body.source_event_id,
            &body.intent_hash,
            &body.execution_id,
            body.retry_class,
        )?;
        self.require_fifo_head(&body.execution_id)?;
        let execution = self
            .executions
            .get_mut(&body.execution_id)
            .ok_or_else(invalid_state)?;
        require_projected_execution_result_identity(execution, body)?;
        validate_execution_state_transition(execution.state, body.state, execution.retry_class)
            .map_err(runtime_transition_error)?;
        execution.state = body.state;
        execution.result_ref = body.result_ref.clone();
        execution.code = body.code.clone();
        Ok(())
    }

    fn validate_execution_source(
        &self,
        source_event_id: &str,
        intent_hash: &str,
        execution_id: &str,
        retry_class: RetryClass,
    ) -> Result<(), RuntimeEventError> {
        let command = self.commands.get(source_event_id).ok_or_else(|| {
            event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.source_event_id",
            )
        })?;
        let gate = self.gates.get(source_event_id).ok_or_else(|| {
            event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.source_event_id",
            )
        })?;
        if command.intent_hash != intent_hash || gate.intent_hash != intent_hash {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.intent_hash",
            ));
        }
        let review_authorized = self.reviews.values().any(|review| {
            review.source_event_id == source_event_id
                && review.intent_hash == intent_hash
                && review.status == ReviewStatus::Approved
                && review.execution_id.as_deref() == Some(execution_id)
        });
        if !is_executable(gate.effective_decision) && !review_authorized {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidSourceBinding,
                "body.source_event_id",
            ));
        }
        if gate.effective_decision == EffectiveDecision::Query
            && retry_class != RetryClass::ReplaySafe
        {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidExecutionBinding,
                "body.retry_class",
            ));
        }
        let expected = stable_execution_id(source_event_id, intent_hash).map_err(|_| {
            event_error(
                RuntimeEventErrorCode::InvalidExecutionBinding,
                "body.execution_id",
            )
        })?;
        if expected != execution_id {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidExecutionBinding,
                "body.execution_id",
            ));
        }
        Ok(())
    }

    fn require_fifo_head(&self, execution_id: &str) -> Result<(), RuntimeEventError> {
        let first_active = self.execution_order.iter().find(|candidate| {
            self.executions.get(*candidate).is_some_and(|execution| {
                matches!(
                    execution.state,
                    ExecutionState::Requested | ExecutionState::DispatchStarted
                )
            })
        });
        if first_active.map(String::as_str) != Some(execution_id) {
            return Err(invalid_state());
        }
        Ok(())
    }

    /// Verifies untrusted projection bytes against the complete validated event history.
    ///
    /// A projection hash is only a deterministic checksum. Authoritative state is
    /// always replayed from the V3 log and compared field-for-field.
    pub fn verify_snapshot(
        history: &[RuntimeEvent],
        snapshot: &RuntimeProjectionSnapshotV2,
    ) -> Result<Self, RuntimeEventError> {
        validate_projection_snapshot(snapshot)?;
        let rebuilt = Self::rebuild(history)?;
        if rebuilt.to_snapshot() != *snapshot {
            return Err(event_error(
                RuntimeEventErrorCode::InvalidProjection,
                "projection",
            ));
        }
        Ok(rebuilt)
    }

    pub fn to_snapshot(&self) -> RuntimeProjectionSnapshotV2 {
        RuntimeProjectionSnapshotV2 {
            schema_version: self.schema_version,
            reducer_version: self.reducer_version,
            head_log_seq: self.head_log_seq,
            event_order: self.event_order.clone(),
            source_event_ids: self.source_event_ids.clone(),
            execution_order: self.execution_order.clone(),
            review_order: self.review_order.clone(),
            requests: self.requests.clone(),
            apps: self.apps.clone(),
            commands: self.commands.clone(),
            gates: self.gates.clone(),
            executions: self.executions.clone(),
            reviews: self.reviews.clone(),
            projection_hash: self.projection_hash.clone(),
        }
    }

    pub fn head_log_seq(&self) -> u64 {
        self.head_log_seq
    }

    pub fn event_order(&self) -> &[String] {
        &self.event_order
    }

    pub fn source_event_ids(&self) -> &[String] {
        &self.source_event_ids
    }

    pub fn review_order(&self) -> &[String] {
        &self.review_order
    }

    pub fn requests(&self) -> &BTreeMap<String, BTreeMap<String, RuntimeRequestProjection>> {
        &self.requests
    }

    pub fn apps(&self) -> &BTreeMap<String, RuntimeAppProjection> {
        &self.apps
    }

    pub fn gates(&self) -> &BTreeMap<String, RuntimeGateProjection> {
        &self.gates
    }

    pub fn executions(&self) -> &BTreeMap<String, RuntimeExecutionProjection> {
        &self.executions
    }

    pub fn reviews(&self) -> &BTreeMap<String, RuntimeReviewProjection> {
        &self.reviews
    }

    pub fn projection_hash(&self) -> &str {
        &self.projection_hash
    }

    fn from_validated_snapshot(snapshot: RuntimeProjectionSnapshotV2) -> Self {
        Self {
            schema_version: snapshot.schema_version,
            reducer_version: snapshot.reducer_version,
            head_log_seq: snapshot.head_log_seq,
            event_order: snapshot.event_order,
            source_event_ids: snapshot.source_event_ids,
            execution_order: snapshot.execution_order,
            review_order: snapshot.review_order,
            requests: snapshot.requests,
            apps: snapshot.apps,
            commands: snapshot.commands,
            gates: snapshot.gates,
            executions: snapshot.executions,
            reviews: snapshot.reviews,
            projection_hash: snapshot.projection_hash,
        }
    }
}

fn require_projected_execution_identity(
    projection: &RuntimeExecutionProjection,
    fact: &ExecutionFactV1,
) -> Result<(), RuntimeEventError> {
    if projection.execution_id != fact.execution_id
        || projection.source_event_id != fact.source_event_id
        || projection.intent_hash != fact.intent_hash
        || projection.retry_class != fact.retry_class
    {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidExecutionBinding,
            "body.execution_id",
        ));
    }
    Ok(())
}

fn require_projected_review_identity(
    projection: &RuntimeReviewProjection,
    fact: &ReviewFactV1,
) -> Result<(), RuntimeEventError> {
    if projection.review_id != fact.review_id
        || projection.source_event_id != fact.source_event_id
        || projection.action != fact.action
        || projection.intent_hash != fact.intent_hash
        || projection.principal_id != fact.principal_id
        || projection.scope_app_id != fact.scope_app_id
        || projection.manifest_hash != fact.manifest_hash
        || projection.proposed_at_ms != fact.proposed_at_ms
        || projection.expires_at_ms != fact.expires_at_ms
    {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidSourceBinding,
            "body.review_id",
        ));
    }
    Ok(())
}

fn require_projected_execution_result_identity(
    projection: &RuntimeExecutionProjection,
    fact: &ExecutionResultFactV1,
) -> Result<(), RuntimeEventError> {
    if projection.execution_id != fact.execution_id
        || projection.source_event_id != fact.source_event_id
        || projection.intent_hash != fact.intent_hash
        || projection.retry_class != fact.retry_class
    {
        return Err(event_error(
            RuntimeEventErrorCode::InvalidExecutionBinding,
            "body.execution_id",
        ));
    }
    Ok(())
}

fn validate_projection_snapshot(
    snapshot: &RuntimeProjectionSnapshotV2,
) -> Result<(), RuntimeEventError> {
    if snapshot.schema_version != RUNTIME_PROJECTION_SCHEMA_VERSION {
        return Err(event_error(
            RuntimeEventErrorCode::UnsupportedSchemaVersion,
            "projection.schema_version",
        ));
    }
    if snapshot.reducer_version != RUNTIME_REDUCER_VERSION {
        return Err(event_error(
            RuntimeEventErrorCode::UnsupportedSchemaVersion,
            "projection.reducer_version",
        ));
    }
    if snapshot.head_log_seq != snapshot.event_order.len() as u64 {
        return Err(event_error(
            RuntimeEventErrorCode::CursorOutOfRange,
            "projection.head_log_seq",
        ));
    }
    let known_ids = snapshot
        .event_order
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    if known_ids.len() != snapshot.event_order.len() {
        return Err(invalid_projection("projection.event_order"));
    }
    for event_id in &snapshot.event_order {
        validate_bounded("projection.event_order", event_id, ID_LIMIT)?;
    }

    validate_interaction_projection(snapshot, &known_ids)?;
    validate_source_projection(snapshot, &known_ids)?;
    validate_review_projection(snapshot)?;
    validate_execution_projection(snapshot)?;

    if snapshot.projection_hash != projection_hash(snapshot) {
        return Err(invalid_projection("projection.projection_hash"));
    }
    Ok(())
}

fn validate_interaction_projection(
    snapshot: &RuntimeProjectionSnapshotV2,
    known_ids: &BTreeSet<String>,
) -> Result<(), RuntimeEventError> {
    for (app_id, app) in &snapshot.apps {
        validate_bounded("projection.apps.app_id", app_id, ID_LIMIT)?;
        if app.event_ids.iter().any(|event| !known_ids.contains(event)) {
            return Err(invalid_projection("projection.apps.event_ids"));
        }
        let request_ids = snapshot
            .requests
            .get(app_id)
            .map(|requests| requests.keys().cloned().collect::<BTreeSet<_>>())
            .unwrap_or_default();
        if app.request_ids != request_ids {
            return Err(invalid_projection("projection.apps.request_ids"));
        }
    }
    if snapshot
        .requests
        .keys()
        .any(|app_id| !snapshot.apps.contains_key(app_id))
    {
        return Err(invalid_projection("projection.requests.app_id"));
    }
    for requests in snapshot.requests.values() {
        for (request_id, request) in requests {
            validate_bounded("projection.requests.request_id", request_id, ID_LIMIT)?;
            if request.event_ids.is_empty()
                || request
                    .event_ids
                    .iter()
                    .any(|event| !known_ids.contains(event))
                || request.event_ids.last() != Some(&request.latest_event_id)
            {
                return Err(invalid_projection("projection.requests.event_ids"));
            }
        }
    }
    Ok(())
}

fn validate_source_projection(
    snapshot: &RuntimeProjectionSnapshotV2,
    known_ids: &BTreeSet<String>,
) -> Result<(), RuntimeEventError> {
    let source_ids = snapshot
        .source_event_ids
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    if source_ids.len() != snapshot.source_event_ids.len()
        || source_ids != snapshot.commands.keys().cloned().collect()
        || snapshot
            .source_event_ids
            .iter()
            .any(|source| !known_ids.contains(source))
    {
        return Err(invalid_projection("projection.source_event_ids"));
    }
    let ordered_sources = snapshot
        .event_order
        .iter()
        .filter(|event_id| source_ids.contains(*event_id))
        .cloned()
        .collect::<Vec<_>>();
    if ordered_sources != snapshot.source_event_ids {
        return Err(invalid_projection("projection.source_event_ids"));
    }
    for (source_id, command) in &snapshot.commands {
        if source_id != &command.source_event_id || validate_command_projection(command).is_err() {
            return Err(invalid_projection("projection.commands"));
        }
    }
    for (source_id, gate) in &snapshot.gates {
        let Some(command) = snapshot.commands.get(source_id) else {
            return Err(invalid_projection("projection.gates"));
        };
        if source_id != &gate.source_event_id
            || validate_gate_projection(gate).is_err()
            || gate.action != command.action
            || gate.intent_hash != command.intent_hash
            || gate.principal_id != command.principal_id
            || gate.scope_app_id != command.scope_app_id
        {
            return Err(invalid_projection("projection.gates"));
        }
    }
    Ok(())
}

fn validate_execution_projection(
    snapshot: &RuntimeProjectionSnapshotV2,
) -> Result<(), RuntimeEventError> {
    let execution_ids = snapshot
        .execution_order
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    if execution_ids.len() != snapshot.execution_order.len()
        || execution_ids != snapshot.executions.keys().cloned().collect()
    {
        return Err(invalid_projection("projection.execution_order"));
    }
    let mut dispatch_started = 0usize;
    for (execution_id, execution) in &snapshot.executions {
        let Some(command) = snapshot.commands.get(&execution.source_event_id) else {
            return Err(invalid_projection("projection.executions"));
        };
        let Some(gate) = snapshot.gates.get(&execution.source_event_id) else {
            return Err(invalid_projection("projection.executions"));
        };
        let review_authorized = snapshot.reviews.values().any(|review| {
            review.source_event_id == execution.source_event_id
                && review.intent_hash == execution.intent_hash
                && review.status == ReviewStatus::Approved
                && review.execution_id.as_deref() == Some(execution_id.as_str())
        });
        if execution_id != &execution.execution_id
            || execution.intent_hash != command.intent_hash
            || execution.intent_hash != gate.intent_hash
            || (!is_executable(gate.effective_decision) && !review_authorized)
            || (gate.effective_decision == EffectiveDecision::Query
                && execution.retry_class != RetryClass::ReplaySafe)
            || validate_runtime_execution_projection(execution).is_err()
        {
            return Err(invalid_projection("projection.executions"));
        }
        if execution.state == ExecutionState::DispatchStarted {
            dispatch_started += 1;
        }
    }
    if dispatch_started > 1 {
        return Err(invalid_projection("projection.executions"));
    }
    if let Some(started) = snapshot.execution_order.iter().find(|execution_id| {
        snapshot.executions[*execution_id].state == ExecutionState::DispatchStarted
    }) && snapshot.execution_order.iter().find(|execution_id| {
        matches!(
            snapshot.executions[*execution_id].state,
            ExecutionState::Requested | ExecutionState::DispatchStarted
        )
    }) != Some(started)
    {
        return Err(invalid_projection("projection.execution_order"));
    }
    Ok(())
}

fn validate_review_projection(
    snapshot: &RuntimeProjectionSnapshotV2,
) -> Result<(), RuntimeEventError> {
    let review_ids = snapshot
        .review_order
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    if review_ids.len() != snapshot.review_order.len()
        || review_ids != snapshot.reviews.keys().cloned().collect()
    {
        return Err(invalid_projection("projection.review_order"));
    }
    for (review_id, review) in &snapshot.reviews {
        let Some(command) = snapshot.commands.get(&review.source_event_id) else {
            return Err(invalid_projection("projection.reviews"));
        };
        let Some(gate) = snapshot.gates.get(&review.source_event_id) else {
            return Err(invalid_projection("projection.reviews"));
        };
        if review_id != &review.review_id
            || validate_review_id("projection.reviews.review_id", review_id).is_err()
            || review.action != command.action
            || review.intent_hash != command.intent_hash
            || review.scope_app_id != command.scope_app_id
            || review.proposed_at_ms.checked_add(REVIEW_LIFETIME_MS) != Some(review.expires_at_ms)
            || (matches!(
                review.status,
                ReviewStatus::Pending | ReviewStatus::Deferred
            ) && (gate.effective_decision != EffectiveDecision::Park
                || review.manifest_hash != gate.manifest_hash))
        {
            return Err(invalid_projection("projection.reviews"));
        }
        validate_bounded(
            "projection.reviews.principal_id",
            &review.principal_id,
            ID_LIMIT,
        )?;
        validate_optional_bounded(
            "projection.reviews.response_id",
            review.latest_response_id.as_deref(),
            ID_LIMIT,
        )?;
        if let Some(code) = review.latest_code.as_deref() {
            validate_action("projection.reviews.code", code)?;
        }
        match review.status {
            ReviewStatus::Approved => {
                let Some(execution_id) = review.execution_id.as_deref() else {
                    return Err(invalid_projection("projection.reviews.execution_id"));
                };
                let Some(execution) = snapshot.executions.get(execution_id) else {
                    return Err(invalid_projection("projection.reviews.execution_id"));
                };
                if execution.source_event_id != review.source_event_id
                    || execution.intent_hash != review.intent_hash
                {
                    return Err(invalid_projection("projection.reviews.execution_id"));
                }
            }
            _ if review.execution_id.is_some() => {
                return Err(invalid_projection("projection.reviews.execution_id"));
            }
            _ => {}
        }
    }
    Ok(())
}

fn validate_command_projection(
    projection: &RuntimeCommandProjection,
) -> Result<(), RuntimeEventError> {
    validate_command(&CommandReceivedV1 {
        source_event_id: projection.source_event_id.clone(),
        action: projection.action.clone(),
        payload_hash: projection.payload_hash.clone(),
        intent_hash: projection.intent_hash.clone(),
        principal_id: projection.principal_id.clone(),
        scope_app_id: projection.scope_app_id.clone(),
    })
}

fn validate_gate_projection(projection: &RuntimeGateProjection) -> Result<(), RuntimeEventError> {
    validate_capability(&CapabilityEvaluatedV1 {
        source_event_id: projection.source_event_id.clone(),
        action: projection.action.clone(),
        intent_hash: projection.intent_hash.clone(),
        principal_id: projection.principal_id.clone(),
        scope_app_id: projection.scope_app_id.clone(),
        manifest_hash: projection.manifest_hash.clone(),
        profile: projection.profile,
        permission: projection.permission,
        policy_decision: projection.policy_decision,
        effective_decision: projection.effective_decision,
        enforced: projection.enforced,
        compatibility_override: projection.compatibility_override,
    })
}

fn validate_runtime_execution_projection(
    projection: &RuntimeExecutionProjection,
) -> Result<(), RuntimeEventError> {
    validate_execution_identity(
        &projection.execution_id,
        &projection.source_event_id,
        &projection.intent_hash,
    )?;
    if let Some(result_ref) = projection.result_ref.as_deref() {
        validate_redacted_result_ref(result_ref)
            .map_err(|_| invalid_projection("projection.executions.result_ref"))?;
    }
    if let Some(code) = projection.code.as_deref() {
        validate_redacted_error_ref(code)
            .map_err(|_| invalid_projection("projection.executions.code"))?;
    }
    match projection.state {
        ExecutionState::Requested | ExecutionState::DispatchStarted
            if projection.result_ref.is_none() && projection.code.is_none() =>
        {
            Ok(())
        }
        ExecutionState::ResultObserved if projection.code.is_none() => Ok(()),
        ExecutionState::Failed if projection.result_ref.is_none() && projection.code.is_some() => {
            Ok(())
        }
        ExecutionState::ReconcileRequired
            if projection.retry_class == RetryClass::AmbiguousExternalEffect
                && projection.result_ref.is_none()
                && projection.code.is_some() =>
        {
            Ok(())
        }
        _ => Err(invalid_projection("projection.executions.state")),
    }
}

fn projection_hash(snapshot: &RuntimeProjectionSnapshotV2) -> String {
    let mut value =
        serde_json::to_value(snapshot).expect("runtime projection serialization cannot fail");
    value
        .as_object_mut()
        .expect("runtime projection must serialize as an object")
        .remove("projection_hash");
    hash_canonical(&value)
}

fn is_executable(decision: EffectiveDecision) -> bool {
    matches!(
        decision,
        EffectiveDecision::Query
            | EffectiveDecision::Dispatch
            | EffectiveDecision::CompatibilityDispatch
            | EffectiveDecision::ReviewedDispatch
    )
}

fn validate_action(field: &str, action: &str) -> Result<(), RuntimeEventError> {
    validate_bounded(field, action, ACTION_LIMIT)?;
    if !valid_action_grammar(action) {
        return Err(event_error(RuntimeEventErrorCode::InvalidField, field));
    }
    Ok(())
}

fn validate_hash(field: &str, value: &str) -> Result<(), RuntimeEventError> {
    if !valid_hash(value) {
        return Err(event_error(RuntimeEventErrorCode::InvalidField, field));
    }
    Ok(())
}

fn validate_bounded(field: &str, value: &str, limit: usize) -> Result<(), RuntimeEventError> {
    if value.is_empty() || value.len() > limit {
        return Err(event_error(RuntimeEventErrorCode::InvalidField, field));
    }
    Ok(())
}

fn validate_optional_bounded(
    field: &str,
    value: Option<&str>,
    limit: usize,
) -> Result<(), RuntimeEventError> {
    if let Some(value) = value {
        validate_bounded(field, value, limit)?;
    }
    Ok(())
}

fn valid_hash(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

fn intent_hash(action: &str, payload_hash: &str) -> String {
    hash_canonical(&serde_json::json!({
        "action": action,
        "payload_hash": payload_hash,
    }))
}

fn hash_canonical(value: &serde_json::Value) -> String {
    blake3::hash(canonical_json(value).as_bytes())
        .to_hex()
        .to_string()
}

fn invalid_state() -> RuntimeEventError {
    event_error(RuntimeEventErrorCode::InvalidStateTransition, "body.state")
}

fn runtime_transition_error(error: crate::ExecutionError) -> RuntimeEventError {
    if error.field() == Some("retry_class") {
        event_error(
            RuntimeEventErrorCode::InvalidStateTransition,
            "body.retry_class",
        )
    } else {
        invalid_state()
    }
}

fn invalid_projection(field: &str) -> RuntimeEventError {
    event_error(RuntimeEventErrorCode::InvalidProjection, field)
}

fn event_error(code: RuntimeEventErrorCode, field: &str) -> RuntimeEventError {
    RuntimeEventError {
        code,
        field: Some(field.to_owned()),
    }
}
