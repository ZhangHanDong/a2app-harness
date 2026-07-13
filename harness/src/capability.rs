#![allow(dead_code)] // Production adapters are wired through this module in S4d Task 8.

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fmt;

use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use shared::cfp_lite::{
    ActionRegistry, CapabilityManifest, CapabilityRule, EffectiveDecision, ExecutionIntent,
    ExecutorKind, GateBindingV1, GateDecision, GateProfile, PermissionLevel, PolicyDecision,
    Principal, ProtocolError, ProtocolErrorCode, RetryClass, Scope, canonical_json, evaluate_gate,
};

pub(crate) const BUILTIN_MANIFEST_JSON: &str = include_str!("../capability-manifest-v1.json");
const PROFILE_ENV: &str = "A2APP_CFP_PROFILE";
const MANIFEST_VERSION: &str = "harness-capabilities/1";
const ID_LIMIT: usize = 128;
const AGENT_PAYLOAD_LIMIT: usize = 65_536;
pub(crate) const PI_LOOPBACK_PRINCIPAL: &str = "transport:pi:loopback";

const EXPECTED_ACTIONS: [&str; 17] = [
    "agent.ask",
    "agent.response.completed",
    "agent.response.deliver",
    "agent.session.init",
    "app.clear",
    "app.launch",
    "fs.delete",
    "fs.write",
    "harness.exit",
    "host.debug.click",
    "host.debug.type_text",
    "host.debug.widget_dump",
    "host.debug.widget_query",
    "host.debug.widget_snapshot",
    "process.kill",
    "process.spawn",
    "runtime.get_doc",
];

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
enum PrincipalClass {
    PiLoopback,
    HostChannel,
    LegacyRuntimeDoc,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum ScopeRule {
    App,
    Runtime,
    Harness,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum PayloadValueType {
    String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PayloadSchema {
    fields: BTreeMap<String, PayloadValueType>,
    max_depth: usize,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HarnessActionSpec {
    permission: PermissionLevel,
    payload_schema: PayloadSchema,
    max_payload_bytes: usize,
    principal_classes: Vec<PrincipalClass>,
    scope: ScopeRule,
    executor_kind: ExecutorKind,
    retry_class: RetryClass,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HarnessManifest {
    manifest_version: String,
    actions: BTreeMap<String, HarnessActionSpec>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CapabilityError {
    code: ProtocolErrorCode,
    field: Option<String>,
    detail: &'static str,
}

impl CapabilityError {
    pub(crate) fn code(&self) -> ProtocolErrorCode {
        self.code
    }

    pub(crate) fn field(&self) -> Option<&str> {
        self.field.as_deref()
    }

    fn invalid_manifest(field: &'static str, detail: &'static str) -> Self {
        Self {
            code: ProtocolErrorCode::InvalidManifest,
            field: Some(field.into()),
            detail,
        }
    }

    fn invalid_profile() -> Self {
        Self {
            code: ProtocolErrorCode::InvalidField,
            field: Some("profile".into()),
            detail: "profile must be observe, shadow, or enforce",
        }
    }

    fn from_protocol(error: ProtocolError) -> Self {
        Self {
            code: error.code,
            field: error.field,
            detail: "capability planning failed",
        }
    }
}

impl fmt::Display for CapabilityError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "capability error {:?}", self.code)?;
        if let Some(field) = &self.field {
            write!(formatter, " at {field}")?;
        }
        write!(formatter, ": {}", self.detail)
    }
}

impl std::error::Error for CapabilityError {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GateDisposition {
    Query,
    Dispatch,
    DispatchCompatibility,
    Park,
    Refuse,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CommandIntent {
    pub source_event_id: String,
    pub app_id: String,
    pub principal: Principal,
    pub intent: ExecutionIntent,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum GatePlan {
    ObserveCompatibility {
        binding: GateBindingV1,
    },
    Persist {
        binding: GateBindingV1,
        disposition: GateDisposition,
    },
    RejectBeforeAuthority {
        code: ProtocolErrorCode,
        field: Option<String>,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct CapabilityRuntime {
    profile: GateProfile,
    manifest_hash: String,
    registry: ActionRegistry,
    manifest: CapabilityManifest,
    actions: BTreeMap<String, HarnessActionSpec>,
}

impl CapabilityRuntime {
    pub(crate) fn from_env_and_builtin() -> Result<Self, CapabilityError> {
        let profile = match env::var(PROFILE_ENV) {
            Ok(value) => Some(value),
            Err(env::VarError::NotPresent) => None,
            Err(env::VarError::NotUnicode(_)) => return Err(CapabilityError::invalid_profile()),
        };
        Self::from_optional_parts(profile.as_deref(), BUILTIN_MANIFEST_JSON)
    }

    pub(crate) fn from_parts(profile: &str, manifest_json: &str) -> Result<Self, CapabilityError> {
        Self::from_optional_parts(Some(profile), manifest_json)
    }

    fn from_optional_parts(
        profile: Option<&str>,
        manifest_json: &str,
    ) -> Result<Self, CapabilityError> {
        let profile = parse_profile(profile)?;
        let unique: UniqueJson = serde_json::from_str(manifest_json).map_err(|_| {
            CapabilityError::invalid_manifest("manifest", "manifest JSON is invalid")
        })?;
        let manifest: HarnessManifest = serde_json::from_value(unique.0).map_err(|_| {
            CapabilityError::invalid_manifest("manifest", "manifest schema is invalid")
        })?;
        validate_manifest(&manifest)?;

        let canonical_value = serde_json::to_value(&manifest).map_err(|_| {
            CapabilityError::invalid_manifest("manifest", "manifest cannot be encoded")
        })?;
        let manifest_hash = blake3::hash(canonical_json(&canonical_value).as_bytes())
            .to_hex()
            .to_string();
        let registry = ActionRegistry::new(manifest.actions.keys().cloned());
        let core_manifest = CapabilityManifest {
            manifest_version: manifest.manifest_version.clone(),
            actions: manifest
                .actions
                .iter()
                .map(|(action, spec)| {
                    (
                        action.clone(),
                        CapabilityRule {
                            permission: spec.permission,
                        },
                    )
                })
                .collect(),
        };
        core_manifest
            .validate()
            .map_err(CapabilityError::from_protocol)?;

        Ok(Self {
            profile,
            manifest_hash,
            registry,
            manifest: core_manifest,
            actions: manifest.actions,
        })
    }

    pub(crate) fn profile(&self) -> GateProfile {
        self.profile
    }

    pub(crate) fn manifest_hash(&self) -> &str {
        &self.manifest_hash
    }

    pub(crate) fn plan(&self, command: CommandIntent) -> Result<GatePlan, CapabilityError> {
        if let Err(error) = self.validate_command(&command) {
            return Ok(GatePlan::RejectBeforeAuthority {
                code: error.code,
                field: error.field,
            });
        }

        let action = command.intent.action().to_owned();
        let decision = evaluate_gate(
            command.intent.clone(),
            command.principal.clone(),
            Scope {
                app_id: command.app_id.clone(),
            },
            &self.registry,
            &self.manifest,
        )
        .map_err(CapabilityError::from_protocol)?;
        let spec = self.actions.get(&action);
        let (permission, policy_decision) = match &decision {
            GateDecision::Dispatch { permission, .. } => (
                Some(*permission),
                match permission {
                    PermissionLevel::ReadOnly => PolicyDecision::ReadOnly,
                    PermissionLevel::AutoExecutable => PolicyDecision::AutoExecutable,
                    PermissionLevel::RequiresConfirmation | PermissionLevel::Forbidden => {
                        return Err(CapabilityError::invalid_manifest(
                            "permission",
                            "dispatch permission is inconsistent",
                        ));
                    }
                },
            ),
            GateDecision::Park(_) => (
                Some(PermissionLevel::RequiresConfirmation),
                PolicyDecision::Park,
            ),
            GateDecision::Refuse { code, .. } => match code {
                ProtocolErrorCode::UnknownAction => (None, PolicyDecision::RefuseUnknown),
                ProtocolErrorCode::ActionForbidden => (
                    Some(PermissionLevel::Forbidden),
                    PolicyDecision::RefuseForbidden,
                ),
                _ => {
                    return Err(CapabilityError::invalid_manifest(
                        "decision",
                        "refusal decision is inconsistent",
                    ));
                }
            },
        };

        let enforced = self.profile == GateProfile::Enforce;
        let effective_decision = match (policy_decision, enforced) {
            (PolicyDecision::ReadOnly, _) => EffectiveDecision::Query,
            (PolicyDecision::AutoExecutable, _) => EffectiveDecision::Dispatch,
            (PolicyDecision::Park, true) => EffectiveDecision::Park,
            (PolicyDecision::RefuseUnknown | PolicyDecision::RefuseForbidden, true) => {
                EffectiveDecision::Refuse
            }
            (
                PolicyDecision::Park
                | PolicyDecision::RefuseUnknown
                | PolicyDecision::RefuseForbidden,
                false,
            ) => EffectiveDecision::CompatibilityDispatch,
        };
        let (executor_kind, retry_class) = match effective_decision {
            EffectiveDecision::Query | EffectiveDecision::Dispatch => {
                let spec = spec.ok_or_else(|| {
                    CapabilityError::invalid_manifest(
                        "action",
                        "known execution action is missing metadata",
                    )
                })?;
                (Some(spec.executor_kind), Some(spec.retry_class))
            }
            EffectiveDecision::CompatibilityDispatch => spec
                .map(|spec| (Some(spec.executor_kind), Some(spec.retry_class)))
                .unwrap_or((
                    Some(ExecutorKind::PiAgent),
                    Some(RetryClass::AmbiguousExternalEffect),
                )),
            EffectiveDecision::Park => spec
                .map(|spec| (Some(spec.executor_kind), Some(spec.retry_class)))
                .unwrap_or((
                    Some(ExecutorKind::PiAgent),
                    Some(RetryClass::AmbiguousExternalEffect),
                )),
            EffectiveDecision::Refuse => (None, None),
            EffectiveDecision::ReviewedDispatch => {
                return Err(CapabilityError::invalid_manifest(
                    "effective_decision",
                    "capability planning cannot originate reviewed dispatch",
                ));
            }
        };
        let binding = GateBindingV1::try_new(
            command.source_event_id,
            command.intent,
            command.principal,
            Scope {
                app_id: command.app_id,
            },
            self.manifest_hash.clone(),
            self.profile,
            permission,
            policy_decision,
            effective_decision,
            enforced,
            effective_decision == EffectiveDecision::CompatibilityDispatch,
            executor_kind,
            retry_class,
        )
        .map_err(|error| CapabilityError {
            code: error.code(),
            field: error.field().map(str::to_owned),
            detail: "gate binding is invalid",
        })?;

        Ok(match self.profile {
            GateProfile::Observe => GatePlan::ObserveCompatibility { binding },
            GateProfile::Shadow => GatePlan::Persist {
                binding,
                disposition: match effective_decision {
                    EffectiveDecision::Query => GateDisposition::Query,
                    EffectiveDecision::Dispatch => GateDisposition::Dispatch,
                    EffectiveDecision::CompatibilityDispatch => {
                        GateDisposition::DispatchCompatibility
                    }
                    EffectiveDecision::Park => GateDisposition::Park,
                    EffectiveDecision::Refuse => GateDisposition::Refuse,
                    EffectiveDecision::ReviewedDispatch => {
                        return Err(CapabilityError::invalid_manifest(
                            "effective_decision",
                            "capability planning cannot originate reviewed dispatch",
                        ));
                    }
                },
            },
            GateProfile::Enforce => GatePlan::Persist {
                disposition: match policy_decision {
                    PolicyDecision::ReadOnly => GateDisposition::Query,
                    PolicyDecision::AutoExecutable => GateDisposition::Dispatch,
                    PolicyDecision::Park => GateDisposition::Park,
                    PolicyDecision::RefuseUnknown | PolicyDecision::RefuseForbidden => {
                        GateDisposition::Refuse
                    }
                },
                binding,
            },
        })
    }

    pub(crate) fn replan_binding(
        &self,
        binding: &GateBindingV1,
    ) -> Result<GatePlan, CapabilityError> {
        self.plan(CommandIntent {
            source_event_id: binding.source_event_id().to_owned(),
            app_id: binding.scope().app_id.clone(),
            principal: binding.principal().clone(),
            intent: binding.intent().clone(),
        })
    }

    fn validate_command(&self, command: &CommandIntent) -> Result<(), ProtocolError> {
        validate_bounded("source_event_id", &command.source_event_id)?;
        command.intent.validate_integrity()?;
        validate_bounded("principal.id", &command.principal.id)?;
        let principal_class = principal_class(&command.principal.id)
            .ok_or_else(|| invalid_field("principal.id", "principal class is not recognized"))?;
        validate_bounded("scope.app_id", &command.app_id)?;

        let Some(spec) = self.actions.get(command.intent.action()) else {
            if matches!(command.app_id.as_str(), "runtime" | "harness") {
                return Err(invalid_field(
                    "scope.app_id",
                    "unknown actions require an application scope",
                ));
            }
            if exceeds_json_depth(command.intent.payload(), 32)
                || canonical_json(command.intent.payload()).len() > 1_048_576
            {
                return Err(invalid_field(
                    "payload",
                    "unknown action payload exceeds compatibility bounds",
                ));
            }
            return Ok(());
        };
        if !spec.principal_classes.contains(&principal_class) {
            return Err(invalid_field(
                "principal.id",
                "principal class is not allowed for action",
            ));
        }
        validate_scope(spec.scope, &command.app_id)?;
        validate_payload(command.intent.action(), command.intent.payload(), spec)
    }
}

fn parse_profile(value: Option<&str>) -> Result<GateProfile, CapabilityError> {
    match value {
        None | Some("shadow") => Ok(GateProfile::Shadow),
        Some("observe") => Ok(GateProfile::Observe),
        Some("enforce") => Ok(GateProfile::Enforce),
        Some(_) => Err(CapabilityError::invalid_profile()),
    }
}

fn validate_manifest(manifest: &HarnessManifest) -> Result<(), CapabilityError> {
    if manifest.manifest_version != MANIFEST_VERSION {
        return Err(CapabilityError::invalid_manifest(
            "manifest_version",
            "manifest version is unsupported",
        ));
    }
    let expected = EXPECTED_ACTIONS.into_iter().collect::<BTreeSet<_>>();
    let actual = manifest
        .actions
        .keys()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    if actual != expected {
        return Err(CapabilityError::invalid_manifest(
            "actions",
            "manifest action registry is not the compiled closed world",
        ));
    }
    for (action, spec) in &manifest.actions {
        validate_action_spec(action, spec)?;
    }
    Ok(())
}

fn validate_action_spec(action: &str, spec: &HarnessActionSpec) -> Result<(), CapabilityError> {
    if spec.max_payload_bytes == 0 || spec.max_payload_bytes > 1_048_576 {
        return Err(CapabilityError::invalid_manifest(
            "max_payload_bytes",
            "payload bound is invalid",
        ));
    }
    if spec.payload_schema.max_depth == 0 || spec.payload_schema.max_depth > 32 {
        return Err(CapabilityError::invalid_manifest(
            "payload_schema.max_depth",
            "payload depth bound is invalid",
        ));
    }
    if spec
        .payload_schema
        .fields
        .keys()
        .any(|field| field.is_empty())
    {
        return Err(CapabilityError::invalid_manifest(
            "payload_schema.fields",
            "payload field is invalid",
        ));
    }
    if spec.principal_classes.is_empty()
        || spec
            .principal_classes
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .len()
            != spec.principal_classes.len()
    {
        return Err(CapabilityError::invalid_manifest(
            "principal_classes",
            "principal classes are empty or duplicated",
        ));
    }
    match spec.permission {
        PermissionLevel::ReadOnly if spec.executor_kind != ExecutorKind::RuntimeQuery => {
            return Err(CapabilityError::invalid_manifest(
                "executor_kind",
                "read-only actions must use the query executor",
            ));
        }
        PermissionLevel::ReadOnly if spec.retry_class != RetryClass::ReplaySafe => {
            return Err(CapabilityError::invalid_manifest(
                "retry_class",
                "read-only actions must be replay safe",
            ));
        }
        PermissionLevel::AutoExecutable if spec.retry_class != RetryClass::ReplaySafe => {
            return Err(CapabilityError::invalid_manifest(
                "retry_class",
                "automatic actions must be replay safe",
            ));
        }
        PermissionLevel::RequiresConfirmation | PermissionLevel::Forbidden
            if spec.retry_class != RetryClass::AmbiguousExternalEffect =>
        {
            return Err(CapabilityError::invalid_manifest(
                "retry_class",
                "effectful gated actions must be classified as ambiguous",
            ));
        }
        _ => {}
    }
    if spec.executor_kind == ExecutorKind::RuntimeQuery
        && (spec.permission != PermissionLevel::ReadOnly
            || spec.retry_class != RetryClass::ReplaySafe)
    {
        return Err(CapabilityError::invalid_manifest(
            "executor_kind",
            "runtime query executor metadata is inconsistent",
        ));
    }
    match (action, spec.scope) {
        ("runtime.get_doc", ScopeRule::Runtime) | ("harness.exit", ScopeRule::Harness) => {}
        ("runtime.get_doc" | "harness.exit", _) => {
            return Err(CapabilityError::invalid_manifest(
                "scope",
                "reserved action scope is inconsistent",
            ));
        }
        (_, ScopeRule::App) => {}
        _ => {
            return Err(CapabilityError::invalid_manifest(
                "scope",
                "only reserved actions may use reserved scopes",
            ));
        }
    }
    Ok(())
}

fn validate_scope(scope: ScopeRule, app_id: &str) -> Result<(), ProtocolError> {
    match scope {
        ScopeRule::Runtime if app_id == "runtime" => Ok(()),
        ScopeRule::Harness if app_id == "harness" => Ok(()),
        ScopeRule::App if !matches!(app_id, "runtime" | "harness") => Ok(()),
        _ => Err(invalid_field(
            "scope.app_id",
            "scope does not match action rule",
        )),
    }
}

fn validate_payload(
    action: &str,
    payload: &serde_json::Value,
    spec: &HarnessActionSpec,
) -> Result<(), ProtocolError> {
    if exceeds_json_depth(payload, spec.payload_schema.max_depth) {
        return Err(invalid_field("payload", "payload exceeds JSON depth bound"));
    }
    let object = payload
        .as_object()
        .ok_or_else(|| invalid_field("payload", "payload must be an object"))?;
    let expected = spec.payload_schema.fields.keys().collect::<BTreeSet<_>>();
    let actual = object.keys().collect::<BTreeSet<_>>();
    if actual != expected {
        return Err(invalid_field(
            "payload",
            "payload keys do not match action schema",
        ));
    }
    for (field, value_type) in &spec.payload_schema.fields {
        let value = &object[field];
        match value_type {
            PayloadValueType::String if !value.is_string() => {
                return Err(invalid_field("payload", "payload field has the wrong type"));
            }
            PayloadValueType::String => {}
        }
    }
    if matches!(action, "agent.ask" | "agent.session.init") {
        if canonical_json(payload).len() > spec.max_payload_bytes {
            return Err(invalid_field(
                "payload",
                "canonical agent payload exceeds byte bound",
            ));
        }
    } else if spec.payload_schema.fields.keys().any(|field| {
        object[field]
            .as_str()
            .is_some_and(|value| value.len() > spec.max_payload_bytes)
    }) {
        return Err(invalid_field(
            "payload",
            "payload string exceeds UTF-8 byte bound",
        ));
    } else if spec.payload_schema.fields.is_empty()
        && canonical_json(payload).len() > spec.max_payload_bytes
    {
        return Err(invalid_field("payload", "payload exceeds byte bound"));
    }
    Ok(())
}

fn exceeds_json_depth(value: &serde_json::Value, maximum: usize) -> bool {
    let mut pending = vec![(value, 0usize)];
    while let Some((value, enclosing_depth)) = pending.pop() {
        match value {
            serde_json::Value::Array(values) => {
                let container_depth = enclosing_depth + 1;
                if container_depth > maximum {
                    return true;
                }
                pending.extend(values.iter().map(|value| (value, container_depth)));
            }
            serde_json::Value::Object(values) => {
                let container_depth = enclosing_depth + 1;
                if container_depth > maximum {
                    return true;
                }
                pending.extend(values.values().map(|value| (value, container_depth)));
            }
            _ => {}
        }
    }
    false
}

fn principal_class(principal_id: &str) -> Option<PrincipalClass> {
    if principal_id == PI_LOOPBACK_PRINCIPAL {
        Some(PrincipalClass::PiLoopback)
    } else if principal_id
        .strip_prefix("transport:makepad-host:")
        .is_some_and(|suffix| !suffix.is_empty())
    {
        Some(PrincipalClass::HostChannel)
    } else if principal_id == "transport:legacy-runtime-doc" {
        Some(PrincipalClass::LegacyRuntimeDoc)
    } else {
        None
    }
}

fn validate_bounded(field: &'static str, value: &str) -> Result<(), ProtocolError> {
    if value.is_empty() || value.len() > ID_LIMIT {
        return Err(invalid_field(field, "required identifier is out of bounds"));
    }
    Ok(())
}

fn invalid_field(field: &'static str, detail: &'static str) -> ProtocolError {
    ProtocolError {
        code: ProtocolErrorCode::InvalidField,
        field: Some(field.into()),
        detail: Some(detail.into()),
    }
}

struct UniqueJson(serde_json::Value);

impl<'de> Deserialize<'de> for UniqueJson {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(UniqueJsonVisitor)
    }
}

struct UniqueJsonVisitor;

impl<'de> Visitor<'de> for UniqueJsonVisitor {
    type Value = UniqueJson;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("unique JSON")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
        Ok(UniqueJson(value.into()))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
        Ok(UniqueJson(value.into()))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
        Ok(UniqueJson(value.into()))
    }

    fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        serde_json::Number::from_f64(value)
            .map(serde_json::Value::Number)
            .map(UniqueJson)
            .ok_or_else(|| E::custom("invalid JSON number"))
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        self.visit_string(value.to_owned())
    }

    fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
        Ok(UniqueJson(value.into()))
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(UniqueJson(serde_json::Value::Null))
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(UniqueJson(serde_json::Value::Null))
    }

    fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        UniqueJson::deserialize(deserializer)
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut values = Vec::new();
        while let Some(value) = sequence.next_element::<UniqueJson>()? {
            values.push(value.0);
        }
        Ok(UniqueJson(serde_json::Value::Array(values)))
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut values = serde_json::Map::new();
        while let Some(key) = map.next_key::<String>()? {
            if values.contains_key(&key) {
                return Err(de::Error::custom("duplicate JSON object field"));
            }
            values.insert(key, map.next_value::<UniqueJson>()?.0);
        }
        Ok(UniqueJson(serde_json::Value::Object(values)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct RecordingStartupFactory {
        repo_calls: usize,
        listener_calls: usize,
        host_calls: usize,
    }

    impl RecordingStartupFactory {
        fn start(
            &mut self,
            configured: Result<CapabilityRuntime, CapabilityError>,
        ) -> Result<(), CapabilityError> {
            let _runtime = configured?;
            self.repo_calls += 1;
            self.listener_calls += 1;
            self.host_calls += 1;
            Ok(())
        }

        fn assert_no_calls(&self) {
            assert_eq!(self.repo_calls, 0);
            assert_eq!(self.listener_calls, 0);
            assert_eq!(self.host_calls, 0);
        }
    }

    fn command(
        action: &str,
        payload: serde_json::Value,
        app_id: &str,
        principal_id: &str,
    ) -> CommandIntent {
        CommandIntent {
            source_event_id: format!("source:{action}"),
            app_id: app_id.into(),
            principal: Principal {
                id: principal_id.into(),
            },
            intent: ExecutionIntent::try_new(action, payload).unwrap(),
        }
    }

    fn assert_rejected(plan: GatePlan, field: &str) {
        let GatePlan::RejectBeforeAuthority {
            code: ProtocolErrorCode::InvalidField,
            field: actual,
        } = plan
        else {
            panic!("expected a structural rejection, got {plan:?}");
        };
        assert_eq!(actual.as_deref(), Some(field));
    }

    #[test]
    fn test_builtin_capability_manifest_and_profile_contract() {
        fn startup_positions(source: &str) -> Option<Vec<usize>> {
            let background = source.split_once("async fn background_main")?.1;
            [
                "AuthorityStore::open_from_env",
                "CapabilityRuntime::from_env_and_builtin",
                "activate_policy",
                "ExecutionRuntime::recover",
                "Repo::build_tokio",
                "project_authority_views",
                "TcpListener::bind",
                "spawn_config.command().spawn",
            ]
            .into_iter()
            .map(|marker| background.find(marker))
            .collect()
        }

        let main_source = include_str!("main.rs");
        let startup = startup_positions(main_source)
            .expect("real startup must configure policy/recovery before external visibility");
        assert!(
            startup.windows(2).all(|pair| pair[0] < pair[1]),
            "startup order must be store, capability, activation, recovery, repo, projections, binds, Host"
        );
        let synthetic_bad_order = r#"
            async fn background_main() {
                AuthorityStore::open_from_env();
                TcpListener::bind();
                spawn_config.command().spawn();
                CapabilityRuntime::from_env_and_builtin();
                activate_policy();
                ExecutionRuntime::recover();
                Repo::build_tokio();
                project_authority_views();
            }
        "#;
        assert!(
            startup_positions(synthetic_bad_order)
                .is_some_and(|positions| !positions.windows(2).all(|pair| pair[0] < pair[1])),
            "source audit must reject visibility before policy activation/recovery"
        );

        let runtime = CapabilityRuntime::from_parts("shadow", BUILTIN_MANIFEST_JSON)
            .expect("the compiled manifest and default profile must be valid");
        assert_eq!(runtime.profile(), GateProfile::Shadow);
        assert_eq!(runtime.actions.len(), EXPECTED_ACTIONS.len());
        assert_eq!(
            runtime.manifest_hash(),
            "bfe7017e33a047ceee337dc485f217bb70f3cd4822121daa86f37e0b1a475847"
        );
        assert_eq!(runtime.manifest_hash().len(), 64);
        assert!(
            runtime
                .manifest_hash()
                .bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
        );

        type ExpectedSpec = (
            PermissionLevel,
            Vec<&'static str>,
            usize,
            usize,
            Vec<PrincipalClass>,
            ScopeRule,
            ExecutorKind,
            RetryClass,
        );
        let expected_specs = BTreeMap::<&str, ExpectedSpec>::from([
            (
                "agent.ask",
                (
                    PermissionLevel::RequiresConfirmation,
                    vec!["message"],
                    32,
                    65_536,
                    vec![
                        PrincipalClass::HostChannel,
                        PrincipalClass::LegacyRuntimeDoc,
                    ],
                    ScopeRule::App,
                    ExecutorKind::PiAgent,
                    RetryClass::AmbiguousExternalEffect,
                ),
            ),
            (
                "agent.response.completed",
                (
                    PermissionLevel::AutoExecutable,
                    vec!["final_text"],
                    2,
                    1_048_576,
                    vec![PrincipalClass::PiLoopback],
                    ScopeRule::App,
                    ExecutorKind::RuntimeMutation,
                    RetryClass::ReplaySafe,
                ),
            ),
            (
                "agent.response.deliver",
                (
                    PermissionLevel::AutoExecutable,
                    vec!["data"],
                    2,
                    1_048_576,
                    vec![PrincipalClass::PiLoopback],
                    ScopeRule::App,
                    ExecutorKind::RuntimeMutation,
                    RetryClass::ReplaySafe,
                ),
            ),
            (
                "agent.session.init",
                (
                    PermissionLevel::RequiresConfirmation,
                    vec!["system_prompt"],
                    32,
                    65_536,
                    vec![
                        PrincipalClass::HostChannel,
                        PrincipalClass::LegacyRuntimeDoc,
                    ],
                    ScopeRule::App,
                    ExecutorKind::PiAgent,
                    RetryClass::AmbiguousExternalEffect,
                ),
            ),
            (
                "app.clear",
                (
                    PermissionLevel::AutoExecutable,
                    vec![],
                    1,
                    2,
                    vec![PrincipalClass::PiLoopback],
                    ScopeRule::App,
                    ExecutorKind::RuntimeMutation,
                    RetryClass::ReplaySafe,
                ),
            ),
            (
                "app.launch",
                (
                    PermissionLevel::AutoExecutable,
                    vec!["splash_body"],
                    2,
                    1_048_576,
                    vec![PrincipalClass::PiLoopback],
                    ScopeRule::App,
                    ExecutorKind::RuntimeMutation,
                    RetryClass::ReplaySafe,
                ),
            ),
            (
                "fs.delete",
                (
                    PermissionLevel::Forbidden,
                    vec![],
                    1,
                    2,
                    vec![
                        PrincipalClass::PiLoopback,
                        PrincipalClass::HostChannel,
                        PrincipalClass::LegacyRuntimeDoc,
                    ],
                    ScopeRule::App,
                    ExecutorKind::PiAgent,
                    RetryClass::AmbiguousExternalEffect,
                ),
            ),
            (
                "fs.write",
                (
                    PermissionLevel::Forbidden,
                    vec![],
                    1,
                    2,
                    vec![
                        PrincipalClass::PiLoopback,
                        PrincipalClass::HostChannel,
                        PrincipalClass::LegacyRuntimeDoc,
                    ],
                    ScopeRule::App,
                    ExecutorKind::PiAgent,
                    RetryClass::AmbiguousExternalEffect,
                ),
            ),
            (
                "harness.exit",
                (
                    PermissionLevel::AutoExecutable,
                    vec![],
                    1,
                    2,
                    vec![PrincipalClass::PiLoopback],
                    ScopeRule::Harness,
                    ExecutorKind::Control,
                    RetryClass::ReplaySafe,
                ),
            ),
            (
                "host.debug.click",
                (
                    PermissionLevel::RequiresConfirmation,
                    vec!["params"],
                    2,
                    65_536,
                    vec![PrincipalClass::PiLoopback],
                    ScopeRule::App,
                    ExecutorKind::InteractiveDebug,
                    RetryClass::AmbiguousExternalEffect,
                ),
            ),
            (
                "host.debug.type_text",
                (
                    PermissionLevel::RequiresConfirmation,
                    vec!["params"],
                    2,
                    65_536,
                    vec![PrincipalClass::PiLoopback],
                    ScopeRule::App,
                    ExecutorKind::InteractiveDebug,
                    RetryClass::AmbiguousExternalEffect,
                ),
            ),
            (
                "host.debug.widget_dump",
                (
                    PermissionLevel::ReadOnly,
                    vec!["params"],
                    2,
                    65_536,
                    vec![PrincipalClass::PiLoopback],
                    ScopeRule::App,
                    ExecutorKind::RuntimeQuery,
                    RetryClass::ReplaySafe,
                ),
            ),
            (
                "host.debug.widget_query",
                (
                    PermissionLevel::ReadOnly,
                    vec!["params"],
                    2,
                    65_536,
                    vec![PrincipalClass::PiLoopback],
                    ScopeRule::App,
                    ExecutorKind::RuntimeQuery,
                    RetryClass::ReplaySafe,
                ),
            ),
            (
                "host.debug.widget_snapshot",
                (
                    PermissionLevel::ReadOnly,
                    vec!["params"],
                    2,
                    65_536,
                    vec![PrincipalClass::PiLoopback],
                    ScopeRule::App,
                    ExecutorKind::RuntimeQuery,
                    RetryClass::ReplaySafe,
                ),
            ),
            (
                "process.kill",
                (
                    PermissionLevel::Forbidden,
                    vec![],
                    1,
                    2,
                    vec![
                        PrincipalClass::PiLoopback,
                        PrincipalClass::HostChannel,
                        PrincipalClass::LegacyRuntimeDoc,
                    ],
                    ScopeRule::App,
                    ExecutorKind::PiAgent,
                    RetryClass::AmbiguousExternalEffect,
                ),
            ),
            (
                "process.spawn",
                (
                    PermissionLevel::Forbidden,
                    vec![],
                    1,
                    2,
                    vec![
                        PrincipalClass::PiLoopback,
                        PrincipalClass::HostChannel,
                        PrincipalClass::LegacyRuntimeDoc,
                    ],
                    ScopeRule::App,
                    ExecutorKind::PiAgent,
                    RetryClass::AmbiguousExternalEffect,
                ),
            ),
            (
                "runtime.get_doc",
                (
                    PermissionLevel::ReadOnly,
                    vec![],
                    1,
                    2,
                    vec![PrincipalClass::PiLoopback],
                    ScopeRule::Runtime,
                    ExecutorKind::RuntimeQuery,
                    RetryClass::ReplaySafe,
                ),
            ),
        ]);
        assert_eq!(
            expected_specs.keys().copied().collect::<Vec<_>>(),
            EXPECTED_ACTIONS
        );
        for (action, expected) in expected_specs {
            let actual = &runtime.actions[action];
            assert_eq!(actual.permission, expected.0, "{action} permission");
            assert_eq!(
                actual
                    .payload_schema
                    .fields
                    .keys()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
                expected.1,
                "{action} fields"
            );
            assert_eq!(
                actual.payload_schema.max_depth, expected.2,
                "{action} depth"
            );
            assert_eq!(actual.max_payload_bytes, expected.3, "{action} bytes");
            assert_eq!(actual.principal_classes, expected.4, "{action} principals");
            assert_eq!(actual.scope, expected.5, "{action} scope");
            assert_eq!(actual.executor_kind, expected.6, "{action} executor");
            assert_eq!(actual.retry_class, expected.7, "{action} retry");
        }

        assert_eq!(
            CapabilityRuntime::from_optional_parts(None, BUILTIN_MANIFEST_JSON)
                .unwrap()
                .profile(),
            GateProfile::Shadow
        );
        for (profile, expected) in [
            ("observe", GateProfile::Observe),
            ("shadow", GateProfile::Shadow),
            ("enforce", GateProfile::Enforce),
        ] {
            assert_eq!(
                CapabilityRuntime::from_parts(profile, BUILTIN_MANIFEST_JSON)
                    .unwrap()
                    .profile(),
                expected
            );
        }
        for invalid in ["", "Observe", "shadow ", "unknown"] {
            let error = CapabilityRuntime::from_parts(invalid, BUILTIN_MANIFEST_JSON).unwrap_err();
            assert_eq!(error.code(), ProtocolErrorCode::InvalidField);
            assert_eq!(error.field(), Some("profile"));
        }
        let raw_profile = "raw-secret-profile-value";
        let error = CapabilityRuntime::from_parts(raw_profile, BUILTIN_MANIFEST_JSON).unwrap_err();
        assert!(!error.to_string().contains(raw_profile));

        let launch = &runtime.actions["app.launch"];
        assert_eq!(launch.permission, PermissionLevel::AutoExecutable);
        assert_eq!(launch.max_payload_bytes, 1_048_576);
        assert_eq!(launch.scope, ScopeRule::App);
        assert_eq!(launch.executor_kind, ExecutorKind::RuntimeMutation);
        assert_eq!(launch.retry_class, RetryClass::ReplaySafe);
        assert_eq!(
            launch.payload_schema.fields,
            BTreeMap::from([("splash_body".into(), PayloadValueType::String)])
        );

        let ask = &runtime.actions["agent.ask"];
        assert_eq!(ask.permission, PermissionLevel::RequiresConfirmation);
        assert_eq!(ask.max_payload_bytes, AGENT_PAYLOAD_LIMIT);
        assert_eq!(ask.payload_schema.max_depth, 32);
        assert_eq!(ask.executor_kind, ExecutorKind::PiAgent);
        assert_eq!(ask.retry_class, RetryClass::AmbiguousExternalEffect);
        assert_eq!(
            ask.principal_classes,
            vec![
                PrincipalClass::HostChannel,
                PrincipalClass::LegacyRuntimeDoc
            ]
        );

        let query = &runtime.actions["runtime.get_doc"];
        assert_eq!(query.permission, PermissionLevel::ReadOnly);
        assert_eq!(query.scope, ScopeRule::Runtime);
        assert_eq!(query.executor_kind, ExecutorKind::RuntimeQuery);
        assert_eq!(query.retry_class, RetryClass::ReplaySafe);

        for action in ["fs.write", "fs.delete", "process.spawn", "process.kill"] {
            assert_eq!(
                runtime.actions[action].permission,
                PermissionLevel::Forbidden
            );
        }

        let bad_duplicate = r#"{
            "manifest_version":"harness-capabilities/1",
            "manifest_version":"secret-duplicate-value",
            "actions":{}
        }"#;
        let error = CapabilityRuntime::from_parts("shadow", bad_duplicate).unwrap_err();
        assert_eq!(error.code(), ProtocolErrorCode::InvalidManifest);
        assert!(!error.to_string().contains("secret-duplicate-value"));

        let mut bad_unknown: serde_json::Value =
            serde_json::from_str(BUILTIN_MANIFEST_JSON).unwrap();
        bad_unknown["secret_manifest_field"] = serde_json::json!("secret-raw-value");
        let error = CapabilityRuntime::from_parts("shadow", &bad_unknown.to_string()).unwrap_err();
        assert_eq!(error.code(), ProtocolErrorCode::InvalidManifest);
        assert!(!error.to_string().contains("secret-raw-value"));

        let mut bad_rule: serde_json::Value = serde_json::from_str(BUILTIN_MANIFEST_JSON).unwrap();
        bad_rule["actions"]["app.launch"]["secret_rule_field"] =
            serde_json::json!("secret-rule-value");
        let error = CapabilityRuntime::from_parts("shadow", &bad_rule.to_string()).unwrap_err();
        assert_eq!(error.code(), ProtocolErrorCode::InvalidManifest);
        assert!(!error.to_string().contains("secret-rule-value"));

        let nested_duplicate = BUILTIN_MANIFEST_JSON.replacen(
            "\"max_payload_bytes\": 65536,",
            "\"max_payload_bytes\": 65536, \"max_payload_bytes\": 65536,",
            1,
        );
        assert_eq!(
            CapabilityRuntime::from_parts("shadow", &nested_duplicate)
                .unwrap_err()
                .code(),
            ProtocolErrorCode::InvalidManifest
        );

        let mut bad_enum: serde_json::Value = serde_json::from_str(BUILTIN_MANIFEST_JSON).unwrap();
        let raw_enum = "secret-unknown-permission-value";
        bad_enum["actions"]["app.launch"]["permission"] = serde_json::json!(raw_enum);
        let error = CapabilityRuntime::from_parts("shadow", &bad_enum.to_string()).unwrap_err();
        assert_eq!(error.code(), ProtocolErrorCode::InvalidManifest);
        assert!(!error.to_string().contains(raw_enum));

        let mut missing_action: serde_json::Value =
            serde_json::from_str(BUILTIN_MANIFEST_JSON).unwrap();
        missing_action["actions"]
            .as_object_mut()
            .unwrap()
            .remove("app.launch");
        assert_eq!(
            CapabilityRuntime::from_parts("shadow", &missing_action.to_string())
                .unwrap_err()
                .field(),
            Some("actions")
        );

        let manifest_mutations: Vec<(&str, Box<dyn Fn(&mut serde_json::Value)>)> = vec![
            (
                "manifest_version",
                Box::new(|value| value["manifest_version"] = serde_json::json!("wrong")),
            ),
            (
                "max_payload_bytes",
                Box::new(|value| {
                    value["actions"]["app.launch"]["max_payload_bytes"] = serde_json::json!(0)
                }),
            ),
            (
                "payload_schema.max_depth",
                Box::new(|value| {
                    value["actions"]["agent.ask"]["payload_schema"]["max_depth"] =
                        serde_json::json!(33)
                }),
            ),
            (
                "principal_classes",
                Box::new(|value| {
                    value["actions"]["app.launch"]["principal_classes"] =
                        serde_json::json!(["PiLoopback", "PiLoopback"])
                }),
            ),
            (
                "scope",
                Box::new(|value| {
                    value["actions"]["app.launch"]["scope"] = serde_json::json!("Runtime")
                }),
            ),
            (
                "executor_kind",
                Box::new(|value| {
                    value["actions"]["host.debug.widget_dump"]["executor_kind"] =
                        serde_json::json!("InteractiveDebug")
                }),
            ),
            (
                "retry_class",
                Box::new(|value| {
                    value["actions"]["agent.ask"]["retry_class"] = serde_json::json!("ReplaySafe")
                }),
            ),
        ];
        for (field, mutate) in manifest_mutations {
            let mut value: serde_json::Value = serde_json::from_str(BUILTIN_MANIFEST_JSON).unwrap();
            mutate(&mut value);
            let error = CapabilityRuntime::from_parts("shadow", &value.to_string()).unwrap_err();
            assert_eq!(error.code(), ProtocolErrorCode::InvalidManifest);
            assert_eq!(error.field(), Some(field));
        }

        let mut invalid_profile_factory = RecordingStartupFactory::default();
        assert!(
            invalid_profile_factory
                .start(CapabilityRuntime::from_parts(
                    "invalid",
                    BUILTIN_MANIFEST_JSON,
                ))
                .is_err()
        );
        invalid_profile_factory.assert_no_calls();

        let mut invalid_manifest_factory = RecordingStartupFactory::default();
        assert!(
            invalid_manifest_factory
                .start(CapabilityRuntime::from_parts("shadow", "{}"))
                .is_err()
        );
        invalid_manifest_factory.assert_no_calls();

        let mut valid_factory = RecordingStartupFactory::default();
        valid_factory
            .start(CapabilityRuntime::from_parts(
                "shadow",
                BUILTIN_MANIFEST_JSON,
            ))
            .unwrap();
        assert_eq!(valid_factory.repo_calls, 1);
        assert_eq!(valid_factory.listener_calls, 1);
        assert_eq!(valid_factory.host_calls, 1);
        assert_eq!(PI_LOOPBACK_PRINCIPAL, "transport:pi:loopback");

        assert!(matches!(
            runtime
                .plan(command(
                    "app.clear",
                    serde_json::json!({}),
                    "app:exact-pi-principal",
                    PI_LOOPBACK_PRINCIPAL,
                ))
                .unwrap(),
            GatePlan::Persist { .. }
        ));
        for invalid_principal in [
            "transport:pi-loopback",
            "transport:pi-loopback:connection",
            "transport:pi:loopback:extra",
        ] {
            assert_rejected(
                runtime
                    .plan(command(
                        "app.clear",
                        serde_json::json!({}),
                        "app:invalid-pi-principal",
                        invalid_principal,
                    ))
                    .unwrap(),
                "principal.id",
            );
        }

        let mut depth_32_payload = serde_json::json!("leaf");
        for _ in 0..32 {
            depth_32_payload = serde_json::json!([depth_32_payload]);
        }
        assert!(matches!(
            runtime
                .plan(command(
                    "unknown.depth-boundary",
                    depth_32_payload.clone(),
                    "app:unknown-depth",
                    PI_LOOPBACK_PRINCIPAL,
                ))
                .unwrap(),
            GatePlan::Persist {
                disposition: GateDisposition::DispatchCompatibility,
                ..
            }
        ));
        let depth_33_payload = serde_json::json!([depth_32_payload]);
        assert_rejected(
            runtime
                .plan(command(
                    "unknown.depth-boundary",
                    depth_33_payload,
                    "app:unknown-depth",
                    PI_LOOPBACK_PRINCIPAL,
                ))
                .unwrap(),
            "payload",
        );

        let mut depth_32_empty_container = serde_json::json!([]);
        for _ in 1..32 {
            depth_32_empty_container = serde_json::json!([depth_32_empty_container]);
        }
        assert!(matches!(
            runtime
                .plan(command(
                    "unknown.empty-depth-boundary",
                    depth_32_empty_container.clone(),
                    "app:unknown-empty-depth",
                    PI_LOOPBACK_PRINCIPAL,
                ))
                .unwrap(),
            GatePlan::Persist {
                disposition: GateDisposition::DispatchCompatibility,
                ..
            }
        ));
        let depth_33_empty_container = serde_json::json!([depth_32_empty_container]);
        assert_rejected(
            runtime
                .plan(command(
                    "unknown.empty-depth-boundary",
                    depth_33_empty_container,
                    "app:unknown-empty-depth",
                    PI_LOOPBACK_PRINCIPAL,
                ))
                .unwrap(),
            "payload",
        );

        let valid_utf8 = "é".repeat(524_288);
        assert_eq!(valid_utf8.len(), 1_048_576);
        assert!(matches!(
            runtime
                .plan(command(
                    "app.launch",
                    serde_json::json!({"splash_body": valid_utf8}),
                    "app:launch",
                    PI_LOOPBACK_PRINCIPAL
                ))
                .unwrap(),
            GatePlan::Persist { .. }
        ));
        assert_rejected(
            runtime
                .plan(command(
                    "app.launch",
                    serde_json::json!({"splash_body": format!("{}x", "a".repeat(1_048_576))}),
                    "app:launch",
                    PI_LOOPBACK_PRINCIPAL,
                ))
                .unwrap(),
            "payload",
        );
        for invalid_payload in [
            serde_json::json!({"splash_body": 1}),
            serde_json::json!({"splash_body": "ok", "extra": true}),
            serde_json::json!({}),
        ] {
            assert_rejected(
                runtime
                    .plan(command(
                        "app.launch",
                        invalid_payload,
                        "app:launch",
                        PI_LOOPBACK_PRINCIPAL,
                    ))
                    .unwrap(),
                "payload",
            );
        }

        assert_rejected(
            runtime
                .plan(command(
                    "host.debug.click",
                    serde_json::json!({"params": "a".repeat(65_537)}),
                    "app:debug",
                    PI_LOOPBACK_PRINCIPAL,
                ))
                .unwrap(),
            "payload",
        );
        assert!(matches!(
            runtime
                .plan(command(
                    "host.debug.click",
                    serde_json::json!({"params": "a".repeat(65_536)}),
                    "app:debug",
                    PI_LOOPBACK_PRINCIPAL
                ))
                .unwrap(),
            GatePlan::Persist { .. }
        ));
        let max_agent_message = "a".repeat(65_522);
        assert_eq!(
            canonical_json(&serde_json::json!({"message": max_agent_message})).len(),
            AGENT_PAYLOAD_LIMIT
        );
        assert!(matches!(
            runtime
                .plan(command(
                    "agent.ask",
                    serde_json::json!({"message": "a".repeat(65_522)}),
                    "app:agent",
                    "transport:makepad-host:channel"
                ))
                .unwrap(),
            GatePlan::Persist { .. }
        ));
        assert_rejected(
            runtime
                .plan(command(
                    "agent.ask",
                    serde_json::json!({"message": "a".repeat(65_523)}),
                    "app:agent",
                    "transport:makepad-host:channel",
                ))
                .unwrap(),
            "payload",
        );
        let mut too_deep = serde_json::json!("leaf");
        for _ in 0..32 {
            too_deep = serde_json::json!([too_deep]);
        }
        assert_rejected(
            runtime
                .plan(command(
                    "agent.ask",
                    serde_json::json!({"message": too_deep}),
                    "app:agent",
                    "transport:makepad-host:channel",
                ))
                .unwrap(),
            "payload",
        );

        assert_rejected(
            runtime
                .plan(command(
                    "app.clear",
                    serde_json::json!({}),
                    "app:clear",
                    "transport:makepad-host:channel",
                ))
                .unwrap(),
            "principal.id",
        );
        let mut long_source = command(
            "app.clear",
            serde_json::json!({}),
            "app:clear",
            PI_LOOPBACK_PRINCIPAL,
        );
        long_source.source_event_id = "s".repeat(129);
        assert_rejected(runtime.plan(long_source).unwrap(), "source_event_id");
        assert_rejected(
            runtime
                .plan(command(
                    "app.clear",
                    serde_json::json!({}),
                    &"a".repeat(129),
                    PI_LOOPBACK_PRINCIPAL,
                ))
                .unwrap(),
            "scope.app_id",
        );
        assert_rejected(
            runtime
                .plan(command(
                    "app.clear",
                    serde_json::json!({}),
                    "app:clear",
                    &format!("transport:pi-loopback:{}", "p".repeat(129)),
                ))
                .unwrap(),
            "principal.id",
        );
        assert_rejected(
            runtime
                .plan(command(
                    "runtime.get_doc",
                    serde_json::json!({}),
                    "app:not-runtime",
                    PI_LOOPBACK_PRINCIPAL,
                ))
                .unwrap(),
            "scope.app_id",
        );
        assert_rejected(
            runtime
                .plan(command(
                    "app.clear",
                    serde_json::json!({}),
                    "runtime",
                    PI_LOOPBACK_PRINCIPAL,
                ))
                .unwrap(),
            "scope.app_id",
        );

        let shadow_cases = [
            (
                "read-only",
                command(
                    "runtime.get_doc",
                    serde_json::json!({}),
                    "runtime",
                    PI_LOOPBACK_PRINCIPAL,
                ),
                GateDisposition::Query,
                EffectiveDecision::Query,
            ),
            (
                "auto",
                command(
                    "app.clear",
                    serde_json::json!({}),
                    "app:shadow-auto",
                    PI_LOOPBACK_PRINCIPAL,
                ),
                GateDisposition::Dispatch,
                EffectiveDecision::Dispatch,
            ),
            (
                "park",
                command(
                    "agent.ask",
                    serde_json::json!({"message": "shadow compatibility"}),
                    "app:shadow-park",
                    "transport:makepad-host:channel",
                ),
                GateDisposition::DispatchCompatibility,
                EffectiveDecision::CompatibilityDispatch,
            ),
            (
                "forbidden",
                command(
                    "fs.write",
                    serde_json::json!({}),
                    "app:shadow-forbidden",
                    PI_LOOPBACK_PRINCIPAL,
                ),
                GateDisposition::DispatchCompatibility,
                EffectiveDecision::CompatibilityDispatch,
            ),
            (
                "unknown",
                command(
                    "unknown.action",
                    serde_json::json!({"secret": "not-persisted"}),
                    "app:shadow-unknown",
                    PI_LOOPBACK_PRINCIPAL,
                ),
                GateDisposition::DispatchCompatibility,
                EffectiveDecision::CompatibilityDispatch,
            ),
        ];
        let expected_shadow = shadow_cases
            .iter()
            .map(|(name, _, disposition, effective)| (*name, *disposition, *effective))
            .collect::<Vec<_>>();
        let actual_shadow = shadow_cases
            .into_iter()
            .map(|(name, command, _, _)| {
                let GatePlan::Persist {
                    binding,
                    disposition,
                } = runtime.plan(command).unwrap()
                else {
                    panic!("shadow {name} decision must persist")
                };
                (name, disposition, binding.effective_decision())
            })
            .collect::<Vec<_>>();
        assert_eq!(actual_shadow, expected_shadow);

        let GatePlan::Persist {
            binding,
            disposition: GateDisposition::DispatchCompatibility,
        } = runtime
            .plan(command(
                "agent.ask",
                serde_json::json!({"message": "shadow compatibility"}),
                "app:shadow",
                "transport:makepad-host:channel",
            ))
            .unwrap()
        else {
            panic!("shadow park decision must retain compatibility dispatch");
        };
        assert_eq!(binding.policy_decision(), PolicyDecision::Park);
        assert_eq!(
            binding.effective_decision(),
            EffectiveDecision::CompatibilityDispatch
        );
        assert!(binding.compatibility_override());
        assert_eq!(binding.executor_kind(), Some(ExecutorKind::PiAgent));
        assert_eq!(
            binding.retry_class(),
            Some(RetryClass::AmbiguousExternalEffect)
        );

        let enforce = CapabilityRuntime::from_parts("enforce", BUILTIN_MANIFEST_JSON).unwrap();
        let GatePlan::Persist {
            binding,
            disposition: GateDisposition::Query,
        } = enforce
            .plan(command(
                "runtime.get_doc",
                serde_json::json!({}),
                "runtime",
                PI_LOOPBACK_PRINCIPAL,
            ))
            .unwrap()
        else {
            panic!("read-only enforce action must be a query");
        };
        assert_eq!(binding.effective_decision(), EffectiveDecision::Query);

        let GatePlan::Persist {
            binding,
            disposition: GateDisposition::Query,
        } = enforce
            .plan(command(
                "host.debug.widget_snapshot",
                serde_json::json!({"params": "{}"}),
                "app:debug-query",
                PI_LOOPBACK_PRINCIPAL,
            ))
            .unwrap()
        else {
            panic!("read-only debug action must use the query executor");
        };
        assert_eq!(binding.executor_kind(), Some(ExecutorKind::RuntimeQuery));
        assert_eq!(binding.retry_class(), Some(RetryClass::ReplaySafe));

        let GatePlan::Persist {
            binding,
            disposition: GateDisposition::Dispatch,
        } = enforce
            .plan(command(
                "app.clear",
                serde_json::json!({}),
                "app:auto",
                PI_LOOPBACK_PRINCIPAL,
            ))
            .unwrap()
        else {
            panic!("automatic action must dispatch under enforce");
        };
        assert_eq!(binding.effective_decision(), EffectiveDecision::Dispatch);
        assert_eq!(binding.executor_kind(), Some(ExecutorKind::RuntimeMutation));

        let GatePlan::Persist {
            binding,
            disposition: GateDisposition::Park,
        } = enforce
            .plan(command(
                "agent.ask",
                serde_json::json!({"message": "hello"}),
                "app:agent",
                "transport:legacy-runtime-doc",
            ))
            .unwrap()
        else {
            panic!("confirmation action must park under enforce");
        };
        assert_eq!(binding.effective_decision(), EffectiveDecision::Park);
        assert_eq!(binding.executor_kind(), Some(ExecutorKind::PiAgent));
        assert_eq!(
            binding.retry_class(),
            Some(RetryClass::AmbiguousExternalEffect)
        );

        let GatePlan::Persist {
            binding,
            disposition: GateDisposition::Refuse,
        } = enforce
            .plan(command(
                "fs.write",
                serde_json::json!({}),
                "app:danger",
                PI_LOOPBACK_PRINCIPAL,
            ))
            .unwrap()
        else {
            panic!("forbidden action must refuse under enforce");
        };
        assert_eq!(binding.policy_decision(), PolicyDecision::RefuseForbidden);

        let GatePlan::Persist {
            binding,
            disposition: GateDisposition::Refuse,
        } = enforce
            .plan(command(
                "unknown.action",
                serde_json::json!({"secret": "not-persisted"}),
                "app:unknown",
                PI_LOOPBACK_PRINCIPAL,
            ))
            .unwrap()
        else {
            panic!("unknown action must refuse under enforce");
        };
        assert_eq!(binding.policy_decision(), PolicyDecision::RefuseUnknown);

        let observe = CapabilityRuntime::from_parts("observe", BUILTIN_MANIFEST_JSON).unwrap();
        assert!(matches!(
            observe
                .plan(command(
                    "agent.ask",
                    serde_json::json!({"message": "hello"}),
                    "app:observe",
                    "transport:makepad-host:channel",
                ))
                .unwrap(),
            GatePlan::ObserveCompatibility { .. }
        ));
    }
}
