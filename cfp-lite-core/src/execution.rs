use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::{
    ExecutionIntent, ExecutionIntentSnapshotV1, PermissionLevel, Principal, ProtocolError,
    ProtocolErrorCode, Scope, canonical_json,
};

pub const EXECUTION_SCHEMA_VERSION: u32 = 2;

const STRING_LIMIT: usize = 128;
const EXECUTION_ID_PREFIX: &str = "execution:";
const RESULT_REF_PREFIX: &str = "result:";
const ERROR_REF_PREFIX: &str = "error:";
const REDACTED_RESULT_REF_DOMAIN: &str = "cfp-lite/redacted-result-ref/v1";
const REDACTED_ERROR_REF_DOMAIN: &str = "cfp-lite/redacted-error-ref/v1";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum GateProfile {
    Observe,
    Shadow,
    Enforce,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum PolicyDecision {
    ReadOnly,
    AutoExecutable,
    Park,
    RefuseUnknown,
    RefuseForbidden,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum EffectiveDecision {
    Query,
    Dispatch,
    CompatibilityDispatch,
    ReviewedDispatch,
    Park,
    Refuse,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RetryClass {
    ReplaySafe,
    AmbiguousExternalEffect,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ExecutorKind {
    RuntimeQuery,
    RuntimeMutation,
    PiAgent,
    InteractiveDebug,
    Control,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ExecutionState {
    Requested,
    DispatchStarted,
    ResultObserved,
    Failed,
    ReconcileRequired,
}

pub fn validate_execution_state_transition(
    current: ExecutionState,
    next: ExecutionState,
    retry_class: RetryClass,
) -> Result<(), ExecutionError> {
    match (current, next) {
        (ExecutionState::Requested, ExecutionState::DispatchStarted)
        | (
            ExecutionState::DispatchStarted,
            ExecutionState::ResultObserved | ExecutionState::Failed,
        ) => Ok(()),
        (ExecutionState::DispatchStarted, ExecutionState::ReconcileRequired) => {
            if retry_class == RetryClass::AmbiguousExternalEffect {
                Ok(())
            } else {
                Err(invalid(
                    "retry_class",
                    "only ambiguous external effects require reconciliation",
                ))
            }
        }
        _ => Err(invalid("state", "invalid execution state transition")),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionError {
    protocol: ProtocolError,
}

impl ExecutionError {
    pub fn code(&self) -> ProtocolErrorCode {
        self.protocol.code
    }

    pub fn field(&self) -> Option<&str> {
        self.protocol.field.as_deref()
    }

    pub fn detail(&self) -> Option<&str> {
        self.protocol.detail.as_deref()
    }

    pub fn protocol_error(&self) -> &ProtocolError {
        &self.protocol
    }
}

impl From<ProtocolError> for ExecutionError {
    fn from(protocol: ProtocolError) -> Self {
        Self { protocol }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GateBindingV1 {
    source_event_id: String,
    intent: ExecutionIntent,
    principal: Principal,
    scope: Scope,
    manifest_hash: String,
    profile: GateProfile,
    permission: Option<PermissionLevel>,
    policy_decision: PolicyDecision,
    effective_decision: EffectiveDecision,
    enforced: bool,
    compatibility_override: bool,
    executor_kind: Option<ExecutorKind>,
    retry_class: Option<RetryClass>,
    review_authorization_id: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GateBindingSnapshotV1 {
    pub schema_version: u32,
    pub source_event_id: String,
    pub intent: ExecutionIntentSnapshotV1,
    pub principal_id: String,
    pub scope_app_id: String,
    pub manifest_hash: String,
    pub profile: GateProfile,
    pub permission: Option<PermissionLevel>,
    pub policy_decision: PolicyDecision,
    pub effective_decision: EffectiveDecision,
    pub enforced: bool,
    pub compatibility_override: bool,
    pub executor_kind: Option<ExecutorKind>,
    pub retry_class: Option<RetryClass>,
    pub review_authorization_id: Option<String>,
}

impl GateBindingV1 {
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        source_event_id: impl Into<String>,
        intent: ExecutionIntent,
        principal: Principal,
        scope: Scope,
        manifest_hash: impl Into<String>,
        profile: GateProfile,
        permission: Option<PermissionLevel>,
        policy_decision: PolicyDecision,
        effective_decision: EffectiveDecision,
        enforced: bool,
        compatibility_override: bool,
        executor_kind: Option<ExecutorKind>,
        retry_class: Option<RetryClass>,
    ) -> Result<Self, ExecutionError> {
        let binding = Self {
            source_event_id: source_event_id.into(),
            intent,
            principal,
            scope,
            manifest_hash: manifest_hash.into(),
            profile,
            permission,
            policy_decision,
            effective_decision,
            enforced,
            compatibility_override,
            executor_kind,
            retry_class,
            review_authorization_id: None,
        };
        binding.validate()?;
        Ok(binding)
    }

    pub fn source_event_id(&self) -> &str {
        &self.source_event_id
    }

    pub fn intent(&self) -> &ExecutionIntent {
        &self.intent
    }

    pub fn intent_hash(&self) -> &str {
        self.intent.intent_hash()
    }

    pub fn principal(&self) -> &Principal {
        &self.principal
    }

    pub fn scope(&self) -> &Scope {
        &self.scope
    }

    pub fn manifest_hash(&self) -> &str {
        &self.manifest_hash
    }

    pub fn profile(&self) -> GateProfile {
        self.profile
    }

    pub fn permission(&self) -> Option<PermissionLevel> {
        self.permission
    }

    pub fn policy_decision(&self) -> PolicyDecision {
        self.policy_decision
    }

    pub fn effective_decision(&self) -> EffectiveDecision {
        self.effective_decision
    }

    pub fn enforced(&self) -> bool {
        self.enforced
    }

    pub fn compatibility_override(&self) -> bool {
        self.compatibility_override
    }

    pub fn executor_kind(&self) -> Option<ExecutorKind> {
        self.executor_kind
    }

    pub fn retry_class(&self) -> Option<RetryClass> {
        self.retry_class
    }

    pub fn review_authorization_id(&self) -> Option<&str> {
        self.review_authorization_id.as_deref()
    }

    pub fn authorize_review(&self, review_id: &str) -> Result<Self, ExecutionError> {
        self.validate()?;
        if self.effective_decision != EffectiveDecision::Park {
            return Err(invalid(
                "effective_decision",
                "only an enforced Park binding can be review-authorized",
            ));
        }
        validate_review_authorization_id(review_id)?;
        let mut reviewed = self.clone();
        reviewed.effective_decision = EffectiveDecision::ReviewedDispatch;
        reviewed.review_authorization_id = Some(review_id.to_owned());
        reviewed.validate()?;
        Ok(reviewed)
    }

    pub fn to_snapshot(&self) -> GateBindingSnapshotV1 {
        GateBindingSnapshotV1 {
            schema_version: EXECUTION_SCHEMA_VERSION,
            source_event_id: self.source_event_id.clone(),
            intent: self.intent.to_snapshot(),
            principal_id: self.principal.id.clone(),
            scope_app_id: self.scope.app_id.clone(),
            manifest_hash: self.manifest_hash.clone(),
            profile: self.profile,
            permission: self.permission,
            policy_decision: self.policy_decision,
            effective_decision: self.effective_decision,
            enforced: self.enforced,
            compatibility_override: self.compatibility_override,
            executor_kind: self.executor_kind,
            retry_class: self.retry_class,
            review_authorization_id: self.review_authorization_id.clone(),
        }
    }

    pub fn try_from_snapshot(snapshot: GateBindingSnapshotV1) -> Result<Self, ExecutionError> {
        validate_schema(snapshot.schema_version)?;
        let persisted_effective_decision = snapshot.effective_decision;
        let constructor_effective_decision =
            if persisted_effective_decision == EffectiveDecision::ReviewedDispatch {
                EffectiveDecision::Park
            } else {
                persisted_effective_decision
            };
        let intent = ExecutionIntent::try_from_snapshot(snapshot.intent)?;
        let mut binding = Self::try_new(
            snapshot.source_event_id,
            intent,
            Principal {
                id: snapshot.principal_id,
            },
            Scope {
                app_id: snapshot.scope_app_id,
            },
            snapshot.manifest_hash,
            snapshot.profile,
            snapshot.permission,
            snapshot.policy_decision,
            constructor_effective_decision,
            snapshot.enforced,
            snapshot.compatibility_override,
            snapshot.executor_kind,
            snapshot.retry_class,
        )?;
        if let Some(review_id) = snapshot.review_authorization_id {
            if persisted_effective_decision != EffectiveDecision::ReviewedDispatch {
                return Err(invalid(
                    "effective_decision",
                    "review authorization requires ReviewedDispatch",
                ));
            }
            // try_new intentionally rejects direct construction of the
            // authorization state, so restore it only after validating the ID.
            binding.effective_decision = EffectiveDecision::ReviewedDispatch;
            validate_review_authorization_id(&review_id)?;
            binding.review_authorization_id = Some(review_id);
            binding.validate()?;
        } else if persisted_effective_decision == EffectiveDecision::ReviewedDispatch {
            return Err(invalid(
                "review_authorization_id",
                "ReviewedDispatch requires a review authorization ID",
            ));
        }
        Ok(binding)
    }

    fn validate(&self) -> Result<(), ExecutionError> {
        validate_bounded("source_event_id", &self.source_event_id, STRING_LIMIT)?;
        self.intent.validate_integrity()?;
        validate_bounded("principal_id", &self.principal.id, STRING_LIMIT)?;
        validate_bounded("scope_app_id", &self.scope.app_id, STRING_LIMIT)?;
        validate_hash("manifest_hash", &self.manifest_hash)?;

        let expected_permission = match self.policy_decision {
            PolicyDecision::ReadOnly => Some(PermissionLevel::ReadOnly),
            PolicyDecision::AutoExecutable => Some(PermissionLevel::AutoExecutable),
            PolicyDecision::Park => Some(PermissionLevel::RequiresConfirmation),
            PolicyDecision::RefuseUnknown => None,
            PolicyDecision::RefuseForbidden => Some(PermissionLevel::Forbidden),
        };
        if self.permission != expected_permission {
            return Err(invalid(
                "permission",
                "permission does not match policy decision",
            ));
        }

        let expected_enforced = self.profile == GateProfile::Enforce;
        if self.enforced != expected_enforced {
            return Err(invalid("enforced", "enforced does not match gate profile"));
        }

        match (&self.review_authorization_id, self.effective_decision) {
            (Some(review_id), EffectiveDecision::ReviewedDispatch) => {
                validate_review_authorization_id(review_id)?;
            }
            (Some(_), _) => {
                return Err(invalid(
                    "effective_decision",
                    "review authorization requires ReviewedDispatch",
                ));
            }
            (None, EffectiveDecision::ReviewedDispatch) => {
                return Err(invalid(
                    "review_authorization_id",
                    "ReviewedDispatch requires a review authorization ID",
                ));
            }
            (None, _) => {}
        }

        let expected_effective = match (
            self.policy_decision,
            self.enforced,
            self.review_authorization_id.is_some(),
        ) {
            (PolicyDecision::ReadOnly, _, _) => EffectiveDecision::Query,
            (PolicyDecision::AutoExecutable, _, _) => EffectiveDecision::Dispatch,
            (PolicyDecision::Park, true, true) => EffectiveDecision::ReviewedDispatch,
            (PolicyDecision::Park, true, false) => EffectiveDecision::Park,
            (PolicyDecision::RefuseUnknown | PolicyDecision::RefuseForbidden, true, _) => {
                EffectiveDecision::Refuse
            }
            (
                PolicyDecision::Park
                | PolicyDecision::RefuseUnknown
                | PolicyDecision::RefuseForbidden,
                false,
                _,
            ) => EffectiveDecision::CompatibilityDispatch,
        };
        if self.effective_decision != expected_effective {
            return Err(invalid(
                "effective_decision",
                "effective decision does not match policy and profile",
            ));
        }

        let expected_override = self.effective_decision == EffectiveDecision::CompatibilityDispatch;
        if self.compatibility_override != expected_override {
            return Err(invalid(
                "compatibility_override",
                "compatibility override does not match effective decision",
            ));
        }

        validate_executor_pair(
            self.effective_decision,
            self.executor_kind,
            self.retry_class,
        )
    }
}

pub fn stable_execution_id(
    source_event_id: &str,
    intent_hash: &str,
) -> Result<String, ExecutionError> {
    validate_bounded("source_event_id", source_event_id, STRING_LIMIT)?;
    validate_hash("intent_hash", intent_hash)?;
    let preimage = serde_json::json!({
        "domain": "cfp-lite/execution-id/v1",
        "intent_hash": intent_hash,
        "source_event_id": source_event_id,
    });
    let hash = blake3::hash(canonical_json(&preimage).as_bytes())
        .to_hex()
        .to_string();
    Ok(format!("{EXECUTION_ID_PREFIX}{hash}"))
}

/// Validates a persisted result reference without accepting raw result material.
pub fn validate_redacted_result_ref(value: &str) -> Result<(), ExecutionError> {
    validate_prefixed_hash(
        "result_ref",
        value,
        RESULT_REF_PREFIX,
        "result reference must use result: followed by 64 lowercase hex bytes",
    )
}

/// Validates a persisted error reference without accepting raw error material.
pub fn validate_redacted_error_ref(value: &str) -> Result<(), ExecutionError> {
    validate_prefixed_hash(
        "code",
        value,
        ERROR_REF_PREFIX,
        "error reference must use error: followed by 64 lowercase hex bytes",
    )
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionLedgerEntry {
    execution_id: String,
    source_event_id: String,
    intent_hash: String,
    state: ExecutionState,
    executor_kind: ExecutorKind,
    retry_class: RetryClass,
    result_ref: Option<String>,
    code: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionLedgerEntrySnapshotV1 {
    pub schema_version: u32,
    pub execution_id: String,
    pub source_event_id: String,
    pub intent_hash: String,
    pub state: ExecutionState,
    pub executor_kind: ExecutorKind,
    pub retry_class: RetryClass,
    pub result_ref: Option<String>,
    pub code: Option<String>,
}

impl ExecutionLedgerEntry {
    fn to_snapshot(&self) -> ExecutionLedgerEntrySnapshotV1 {
        ExecutionLedgerEntrySnapshotV1 {
            schema_version: EXECUTION_SCHEMA_VERSION,
            execution_id: self.execution_id.clone(),
            source_event_id: self.source_event_id.clone(),
            intent_hash: self.intent_hash.clone(),
            state: self.state,
            executor_kind: self.executor_kind,
            retry_class: self.retry_class,
            result_ref: self.result_ref.clone(),
            code: self.code.clone(),
        }
    }

    fn try_from_snapshot(snapshot: ExecutionLedgerEntrySnapshotV1) -> Result<Self, ExecutionError> {
        validate_schema(snapshot.schema_version)?;
        let entry = Self {
            execution_id: snapshot.execution_id,
            source_event_id: snapshot.source_event_id,
            intent_hash: snapshot.intent_hash,
            state: snapshot.state,
            executor_kind: snapshot.executor_kind,
            retry_class: snapshot.retry_class,
            result_ref: snapshot.result_ref,
            code: snapshot.code,
        };
        entry.validate()?;
        Ok(entry)
    }

    fn validate(&self) -> Result<(), ExecutionError> {
        validate_execution_id("execution_id", &self.execution_id)?;
        validate_bounded("source_event_id", &self.source_event_id, STRING_LIMIT)?;
        validate_hash("intent_hash", &self.intent_hash)?;
        if stable_execution_id(&self.source_event_id, &self.intent_hash)? != self.execution_id {
            return Err(invalid(
                "execution_id",
                "execution id does not match source event and intent",
            ));
        }
        validate_ledger_executor(self.executor_kind, self.retry_class)?;
        if let Some(result_ref) = self.result_ref.as_deref() {
            validate_redacted_result_ref(result_ref)?;
        }
        if let Some(code) = self.code.as_deref() {
            validate_redacted_error_ref(code)?;
        }
        match self.state {
            ExecutionState::Requested | ExecutionState::DispatchStarted => {
                if self.result_ref.is_some() {
                    return Err(invalid(
                        "result_ref",
                        "non-terminal entry cannot have result",
                    ));
                }
                if self.code.is_some() {
                    return Err(invalid("code", "non-terminal entry cannot have code"));
                }
            }
            ExecutionState::ResultObserved => {
                if self.code.is_some() {
                    return Err(invalid("code", "observed result cannot have failure code"));
                }
            }
            ExecutionState::Failed | ExecutionState::ReconcileRequired => {
                if self.state == ExecutionState::ReconcileRequired
                    && self.retry_class != RetryClass::AmbiguousExternalEffect
                {
                    return Err(invalid(
                        "retry_class",
                        "reconciliation requires an ambiguous external effect",
                    ));
                }
                if self.result_ref.is_some() {
                    return Err(invalid("result_ref", "failure entry cannot have result"));
                }
                if self.code.is_none() {
                    return Err(invalid("code", "failure entry requires code"));
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionOutboxItem {
    execution_id: String,
    binding: GateBindingV1,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionOutboxItemSnapshotV1 {
    pub schema_version: u32,
    pub execution_id: String,
    pub binding: GateBindingSnapshotV1,
}

impl ExecutionOutboxItem {
    fn to_snapshot(&self) -> ExecutionOutboxItemSnapshotV1 {
        ExecutionOutboxItemSnapshotV1 {
            schema_version: EXECUTION_SCHEMA_VERSION,
            execution_id: self.execution_id.clone(),
            binding: self.binding.to_snapshot(),
        }
    }

    fn try_from_snapshot(snapshot: ExecutionOutboxItemSnapshotV1) -> Result<Self, ExecutionError> {
        validate_schema(snapshot.schema_version)?;
        let item = Self {
            execution_id: snapshot.execution_id,
            binding: GateBindingV1::try_from_snapshot(snapshot.binding)?,
        };
        item.validate()?;
        Ok(item)
    }

    fn validate(&self) -> Result<(), ExecutionError> {
        validate_execution_id("outbox.execution_id", &self.execution_id)?;
        self.binding.validate()?;
        if !is_executable(self.binding.effective_decision) {
            return Err(invalid(
                "outbox.binding",
                "outbox binding must have an executable decision",
            ));
        }
        let expected =
            stable_execution_id(self.binding.source_event_id(), self.binding.intent_hash())?;
        if self.execution_id != expected {
            return Err(invalid(
                "outbox.execution_id",
                "outbox execution id does not match binding",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionBook {
    ledger: BTreeMap<String, ExecutionLedgerEntry>,
    outbox: Vec<ExecutionOutboxItem>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionBookSnapshotV1 {
    pub schema_version: u32,
    pub ledger: Vec<ExecutionLedgerEntrySnapshotV1>,
    pub outbox: Vec<ExecutionOutboxItemSnapshotV1>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExecutionTransition {
    Request {
        binding: GateBindingV1,
    },
    DispatchStarted {
        execution_id: String,
    },
    ResultObserved {
        execution_id: String,
        result_ref: Option<String>,
    },
    Failed {
        execution_id: String,
        code: String,
    },
    ReconcileRequired {
        execution_id: String,
        code: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExecutionOutcome {
    Requested {
        execution_id: String,
    },
    DispatchStarted {
        execution_id: String,
    },
    ResultObserved {
        execution_id: String,
        result_ref: Option<String>,
    },
    Failed {
        execution_id: String,
        code: String,
    },
    ReconcileRequired {
        execution_id: String,
        code: String,
    },
}

impl Default for ExecutionBook {
    fn default() -> Self {
        Self::new()
    }
}

impl ExecutionBook {
    pub fn new() -> Self {
        Self {
            ledger: BTreeMap::new(),
            outbox: Vec::new(),
        }
    }

    pub fn apply(
        &self,
        transition: ExecutionTransition,
    ) -> Result<(Self, ExecutionOutcome), ExecutionError> {
        self.validate()?;
        let mut next = self.clone();
        let outcome = match transition {
            ExecutionTransition::Request { binding } => next.request(binding)?,
            ExecutionTransition::DispatchStarted { execution_id } => {
                next.dispatch_started(execution_id)?
            }
            ExecutionTransition::ResultObserved {
                execution_id,
                result_ref,
            } => next.result_observed(execution_id, result_ref)?,
            ExecutionTransition::Failed { execution_id, code } => {
                next.failed(execution_id, code)?
            }
            ExecutionTransition::ReconcileRequired { execution_id, code } => {
                next.reconcile_required(execution_id, code)?
            }
        };
        next.validate()?;
        Ok((next, outcome))
    }

    pub fn to_snapshot(&self) -> ExecutionBookSnapshotV1 {
        ExecutionBookSnapshotV1 {
            schema_version: EXECUTION_SCHEMA_VERSION,
            ledger: self
                .ledger
                .values()
                .map(ExecutionLedgerEntry::to_snapshot)
                .collect(),
            outbox: self
                .outbox
                .iter()
                .map(ExecutionOutboxItem::to_snapshot)
                .collect(),
        }
    }

    pub fn try_from_snapshot(snapshot: ExecutionBookSnapshotV1) -> Result<Self, ExecutionError> {
        validate_schema(snapshot.schema_version)?;
        let mut ledger = BTreeMap::new();
        for snapshot_entry in snapshot.ledger {
            let entry = ExecutionLedgerEntry::try_from_snapshot(snapshot_entry)?;
            let execution_id = entry.execution_id.clone();
            if ledger.insert(execution_id, entry).is_some() {
                return Err(invalid("execution_id", "duplicate ledger execution id"));
            }
        }
        let mut outbox = Vec::with_capacity(snapshot.outbox.len());
        let mut outbox_ids = BTreeSet::new();
        for snapshot_item in snapshot.outbox {
            let item = ExecutionOutboxItem::try_from_snapshot(snapshot_item)?;
            if !outbox_ids.insert(item.execution_id.clone()) {
                return Err(invalid(
                    "outbox.execution_id",
                    "duplicate outbox execution id",
                ));
            }
            outbox.push(item);
        }
        let book = Self { ledger, outbox };
        book.validate()?;
        Ok(book)
    }

    fn request(&mut self, binding: GateBindingV1) -> Result<ExecutionOutcome, ExecutionError> {
        binding.validate()?;
        if !is_executable(binding.effective_decision) {
            return Err(invalid(
                "effective_decision",
                "only executable decisions can be requested",
            ));
        }
        let execution_id = stable_execution_id(binding.source_event_id(), binding.intent_hash())?;
        if self.ledger.contains_key(&execution_id) {
            return Err(invalid("execution_id", "execution already exists"));
        }
        let executor_kind = binding
            .executor_kind
            .expect("validated executable binding has executor kind");
        let retry_class = binding
            .retry_class
            .expect("validated executable binding has retry class");
        self.ledger.insert(
            execution_id.clone(),
            ExecutionLedgerEntry {
                execution_id: execution_id.clone(),
                source_event_id: binding.source_event_id.clone(),
                intent_hash: binding.intent.intent_hash().to_owned(),
                state: ExecutionState::Requested,
                executor_kind,
                retry_class,
                result_ref: None,
                code: None,
            },
        );
        self.outbox.push(ExecutionOutboxItem {
            execution_id: execution_id.clone(),
            binding,
        });
        Ok(ExecutionOutcome::Requested { execution_id })
    }

    fn dispatch_started(
        &mut self,
        execution_id: String,
    ) -> Result<ExecutionOutcome, ExecutionError> {
        validate_execution_id("execution_id", &execution_id)?;
        let entry = self.entry(&execution_id)?;
        validate_execution_state_transition(
            entry.state,
            ExecutionState::DispatchStarted,
            entry.retry_class,
        )?;
        if self.outbox.first().map(|item| item.execution_id.as_str()) != Some(execution_id.as_str())
        {
            return Err(invalid(
                "execution_id",
                "dispatch must consume the FIFO outbox head",
            ));
        }
        self.entry_mut(&execution_id)?.state = ExecutionState::DispatchStarted;
        Ok(ExecutionOutcome::DispatchStarted { execution_id })
    }

    fn result_observed(
        &mut self,
        execution_id: String,
        result_ref: Option<String>,
    ) -> Result<ExecutionOutcome, ExecutionError> {
        let result_ref = result_ref.as_deref().map(redact_result_ref).transpose()?;
        let entry = self.entry(&execution_id)?;
        validate_execution_state_transition(
            entry.state,
            ExecutionState::ResultObserved,
            entry.retry_class,
        )?;
        self.require_outbox_head(&execution_id)?;
        let entry = self.entry_mut(&execution_id)?;
        entry.state = ExecutionState::ResultObserved;
        entry.result_ref = result_ref.clone();
        self.outbox.remove(0);
        Ok(ExecutionOutcome::ResultObserved {
            execution_id,
            result_ref,
        })
    }

    fn failed(
        &mut self,
        execution_id: String,
        code: String,
    ) -> Result<ExecutionOutcome, ExecutionError> {
        let code = redact_error_ref(&code)?;
        let entry = self.entry(&execution_id)?;
        validate_execution_state_transition(
            entry.state,
            ExecutionState::Failed,
            entry.retry_class,
        )?;
        self.require_outbox_head(&execution_id)?;
        let entry = self.entry_mut(&execution_id)?;
        entry.state = ExecutionState::Failed;
        entry.code = Some(code.clone());
        self.outbox.remove(0);
        Ok(ExecutionOutcome::Failed { execution_id, code })
    }

    fn reconcile_required(
        &mut self,
        execution_id: String,
        code: String,
    ) -> Result<ExecutionOutcome, ExecutionError> {
        let code = redact_error_ref(&code)?;
        let entry = self.entry(&execution_id)?;
        validate_execution_state_transition(
            entry.state,
            ExecutionState::ReconcileRequired,
            entry.retry_class,
        )?;
        self.require_outbox_head(&execution_id)?;
        let entry = self.entry_mut(&execution_id)?;
        entry.state = ExecutionState::ReconcileRequired;
        entry.code = Some(code.clone());
        self.outbox.remove(0);
        Ok(ExecutionOutcome::ReconcileRequired { execution_id, code })
    }

    fn entry_mut(
        &mut self,
        execution_id: &str,
    ) -> Result<&mut ExecutionLedgerEntry, ExecutionError> {
        validate_execution_id("execution_id", execution_id)?;
        self.ledger
            .get_mut(execution_id)
            .ok_or_else(|| invalid("execution_id", "execution does not exist"))
    }

    fn entry(&self, execution_id: &str) -> Result<&ExecutionLedgerEntry, ExecutionError> {
        validate_execution_id("execution_id", execution_id)?;
        self.ledger
            .get(execution_id)
            .ok_or_else(|| invalid("execution_id", "execution does not exist"))
    }

    fn validate(&self) -> Result<(), ExecutionError> {
        let mut active = BTreeSet::new();
        let mut dispatch_started = None;
        for (execution_id, entry) in &self.ledger {
            if execution_id != &entry.execution_id {
                return Err(invalid(
                    "execution_id",
                    "ledger key does not match execution entry",
                ));
            }
            entry.validate()?;
            if matches!(
                entry.state,
                ExecutionState::Requested | ExecutionState::DispatchStarted
            ) {
                active.insert(execution_id.clone());
            }
            if entry.state == ExecutionState::DispatchStarted
                && dispatch_started.replace(execution_id.clone()).is_some()
            {
                return Err(invalid(
                    "state",
                    "at most one execution may have dispatch started",
                ));
            }
        }

        let mut outbox_ids = BTreeSet::new();
        for item in &self.outbox {
            item.validate()?;
            if !outbox_ids.insert(item.execution_id.clone()) {
                return Err(invalid(
                    "outbox.execution_id",
                    "duplicate outbox execution id",
                ));
            }
            let Some(entry) = self.ledger.get(&item.execution_id) else {
                return Err(invalid(
                    "outbox.execution_id",
                    "outbox item does not reference ledger",
                ));
            };
            if !matches!(
                entry.state,
                ExecutionState::Requested | ExecutionState::DispatchStarted
            ) || entry.source_event_id != item.binding.source_event_id
                || entry.intent_hash != item.binding.intent.intent_hash()
                || entry.executor_kind != item.binding.executor_kind.expect("validated binding")
                || entry.retry_class != item.binding.retry_class.expect("validated binding")
            {
                return Err(invalid(
                    "outbox.binding",
                    "outbox binding does not match active ledger entry",
                ));
            }
        }
        if active != outbox_ids {
            return Err(invalid(
                "outbox.execution_id",
                "active ledger entries and outbox items must match",
            ));
        }
        if let Some(dispatch_started) = dispatch_started
            && self.outbox.first().map(|item| item.execution_id.as_str())
                != Some(dispatch_started.as_str())
        {
            return Err(invalid(
                "outbox.execution_id",
                "dispatch-started execution must remain at the FIFO outbox head",
            ));
        }
        Ok(())
    }

    fn require_outbox_head(&self, execution_id: &str) -> Result<(), ExecutionError> {
        if self.outbox.first().map(|item| item.execution_id.as_str()) != Some(execution_id) {
            return Err(invalid(
                "execution_id",
                "completion must consume the FIFO outbox head",
            ));
        }
        Ok(())
    }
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

fn validate_executor_pair(
    decision: EffectiveDecision,
    executor_kind: Option<ExecutorKind>,
    retry_class: Option<RetryClass>,
) -> Result<(), ExecutionError> {
    match decision {
        EffectiveDecision::Query => {
            if executor_kind != Some(ExecutorKind::RuntimeQuery) {
                return Err(invalid(
                    "executor_kind",
                    "query requires runtime query executor",
                ));
            }
            if retry_class != Some(RetryClass::ReplaySafe) {
                return Err(invalid("retry_class", "query must be replay safe"));
            }
        }
        EffectiveDecision::Dispatch
        | EffectiveDecision::CompatibilityDispatch
        | EffectiveDecision::ReviewedDispatch
        | EffectiveDecision::Park => {
            let Some(executor_kind) = executor_kind else {
                return Err(invalid(
                    "executor_kind",
                    "dispatch or reviewable Park requires executor",
                ));
            };
            if executor_kind == ExecutorKind::RuntimeQuery {
                return Err(invalid(
                    "executor_kind",
                    "dispatch or reviewable Park cannot use runtime query executor",
                ));
            }
            if retry_class.is_none() {
                return Err(invalid(
                    "retry_class",
                    "dispatch or reviewable Park requires retry class",
                ));
            }
        }
        EffectiveDecision::Refuse => {
            if executor_kind.is_some() {
                return Err(invalid(
                    "executor_kind",
                    "non-executable decision cannot have executor",
                ));
            }
            if retry_class.is_some() {
                return Err(invalid(
                    "retry_class",
                    "non-executable decision cannot have retry class",
                ));
            }
        }
    }
    Ok(())
}

fn validate_review_authorization_id(value: &str) -> Result<(), ExecutionError> {
    let Some(hash) = value.strip_prefix("review:") else {
        return Err(invalid(
            "review_authorization_id",
            "review authorization ID must have the review: prefix",
        ));
    };
    validate_hash("review_authorization_id", hash)
}

fn validate_ledger_executor(
    executor_kind: ExecutorKind,
    retry_class: RetryClass,
) -> Result<(), ExecutionError> {
    if executor_kind == ExecutorKind::RuntimeQuery && retry_class != RetryClass::ReplaySafe {
        return Err(invalid("retry_class", "runtime query must be replay safe"));
    }
    Ok(())
}

fn validate_schema(schema_version: u32) -> Result<(), ExecutionError> {
    if schema_version != EXECUTION_SCHEMA_VERSION {
        return Err(invalid(
            "schema_version",
            "unsupported execution snapshot schema",
        ));
    }
    Ok(())
}

fn validate_bounded(field: &str, value: &str, limit: usize) -> Result<(), ExecutionError> {
    if value.is_empty() || value.len() > limit {
        return Err(invalid(
            field,
            format!("field must contain between 1 and {limit} bytes"),
        ));
    }
    Ok(())
}

fn redact_result_ref(raw: &str) -> Result<String, ExecutionError> {
    redact_terminal_value(
        "result_ref",
        raw,
        REDACTED_RESULT_REF_DOMAIN,
        RESULT_REF_PREFIX,
    )
}

fn redact_error_ref(raw: &str) -> Result<String, ExecutionError> {
    redact_terminal_value("code", raw, REDACTED_ERROR_REF_DOMAIN, ERROR_REF_PREFIX)
}

fn redact_terminal_value(
    field: &str,
    raw: &str,
    domain: &str,
    prefix: &str,
) -> Result<String, ExecutionError> {
    validate_bounded(field, raw, STRING_LIMIT)?;
    let preimage = serde_json::json!({
        "domain": domain,
        "value": raw,
    });
    let hash = blake3::hash(canonical_json(&preimage).as_bytes())
        .to_hex()
        .to_string();
    Ok(format!("{prefix}{hash}"))
}

fn validate_prefixed_hash(
    field: &str,
    value: &str,
    prefix: &str,
    detail: &str,
) -> Result<(), ExecutionError> {
    let Some(hash) = value.strip_prefix(prefix) else {
        return Err(invalid(field, detail));
    };
    validate_hash(field, hash).map_err(|_| invalid(field, detail))
}

fn validate_hash(field: &str, value: &str) -> Result<(), ExecutionError> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
    {
        return Err(invalid(field, "hash must be 64 lowercase hex bytes"));
    }
    Ok(())
}

fn validate_execution_id(field: &str, value: &str) -> Result<(), ExecutionError> {
    let Some(hash) = value.strip_prefix(EXECUTION_ID_PREFIX) else {
        return Err(invalid(
            field,
            "execution id must have the execution: prefix",
        ));
    };
    validate_hash(field, hash)
}

fn invalid(field: &str, detail: impl Into<String>) -> ExecutionError {
    ProtocolError {
        code: ProtocolErrorCode::InvalidField,
        field: Some(field.into()),
        detail: Some(detail.into()),
    }
    .into()
}
