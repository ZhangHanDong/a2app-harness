use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::path::Path;

use cfp_lite_core::{
    ActionRegistry, CapabilityManifest, CapabilityRule, ExecutionIntent, GateDecision,
    ParkDecision, PermissionLevel, Principal, ReviewChain, ReviewEvent, ReviewOutcome, Scope,
    canonical_json, fixtures,
};
use serde::de::{DeserializeSeed, Error as DeError, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Number, Value, json};

#[derive(Clone, Copy)]
enum ContractStep {
    Notify {
        action: &'static str,
        canonical_payload: &'static str,
    },
    ApproveActive,
    RejectActive,
    AdapterNotify {
        action: &'static str,
        canonical_payload: &'static str,
    },
}

struct ContractCase {
    id: &'static str,
    runner: &'static str,
    profile: &'static str,
    steps: &'static [ContractStep],
}

const CONTRACT_CASES: &[ContractCase] = &[
    ContractCase {
        id: "auto_no_pending",
        runner: "core",
        profile: "aichat",
        steps: &[ContractStep::Notify {
            action: "inc",
            canonical_payload: r#"{"delta":1}"#,
        }],
    },
    ContractCase {
        id: "auto_preserves_pending",
        runner: "core",
        profile: "aichat",
        steps: &[
            ContractStep::Notify {
                action: "ask_ai",
                canonical_payload: r#"{"question":"first"}"#,
            },
            ContractStep::Notify {
                action: "inc",
                canonical_payload: r#"{"delta":1}"#,
            },
        ],
    },
    ContractCase {
        id: "readonly_no_pending",
        runner: "core",
        profile: "synthetic_readonly",
        steps: &[ContractStep::Notify {
            action: "agent.status",
            canonical_payload: r#"{"detail":true}"#,
        }],
    },
    ContractCase {
        id: "forbidden_no_pending",
        runner: "core",
        profile: "aichat",
        steps: &[ContractStep::Notify {
            action: "fs.write",
            canonical_payload: r#"{"path":"/tmp/x"}"#,
        }],
    },
    ContractCase {
        id: "forbidden_preserves_pending",
        runner: "core",
        profile: "aichat",
        steps: &[
            ContractStep::Notify {
                action: "ask_ai",
                canonical_payload: r#"{"question":"first"}"#,
            },
            ContractStep::Notify {
                action: "fs.write",
                canonical_payload: r#"{"path":"/tmp/x"}"#,
            },
        ],
    },
    ContractCase {
        id: "unknown_no_pending",
        runner: "core",
        profile: "aichat",
        steps: &[ContractStep::Notify {
            action: "not.in.registry",
            canonical_payload: r#"{"value":1}"#,
        }],
    },
    ContractCase {
        id: "unknown_preserves_pending",
        runner: "core",
        profile: "aichat",
        steps: &[
            ContractStep::Notify {
                action: "ask_ai",
                canonical_payload: r#"{"question":"first"}"#,
            },
            ContractStep::Notify {
                action: "not.in.registry",
                canonical_payload: r#"{"value":1}"#,
            },
        ],
    },
    ContractCase {
        id: "park",
        runner: "core",
        profile: "aichat",
        steps: &[ContractStep::Notify {
            action: "ask_ai",
            canonical_payload: r#"{"question":"why"}"#,
        }],
    },
    ContractCase {
        id: "approve",
        runner: "core",
        profile: "aichat",
        steps: &[
            ContractStep::Notify {
                action: "ask_ai",
                canonical_payload: r#"{"question":"why"}"#,
            },
            ContractStep::ApproveActive,
        ],
    },
    ContractCase {
        id: "reject",
        runner: "core",
        profile: "aichat",
        steps: &[
            ContractStep::Notify {
                action: "ask_ai",
                canonical_payload: r#"{"question":"why"}"#,
            },
            ContractStep::RejectActive,
        ],
    },
    ContractCase {
        id: "replace_different",
        runner: "core",
        profile: "aichat",
        steps: &[
            ContractStep::Notify {
                action: "ask_ai",
                canonical_payload: r#"{"question":"first"}"#,
            },
            ContractStep::Notify {
                action: "ask_ai",
                canonical_payload: r#"{"question":"second"}"#,
            },
        ],
    },
    ContractCase {
        id: "replace_same",
        runner: "core",
        profile: "aichat",
        steps: &[
            ContractStep::Notify {
                action: "ask_ai",
                canonical_payload: r#"{"question":"same"}"#,
            },
            ContractStep::Notify {
                action: "ask_ai",
                canonical_payload: r#"{"question":"same"}"#,
            },
        ],
    },
    ContractCase {
        id: "confirm_without_pending",
        runner: "adapter",
        profile: "aichat",
        steps: &[ContractStep::AdapterNotify {
            action: "host.confirm",
            canonical_payload: "{}",
        }],
    },
    ContractCase {
        id: "deny_without_pending",
        runner: "adapter",
        profile: "aichat",
        steps: &[ContractStep::AdapterNotify {
            action: "host.deny",
            canonical_payload: "{}",
        }],
    },
];

struct UniqueValue(Value);

struct UniqueValueSeed;

impl<'de> DeserializeSeed<'de> for UniqueValueSeed {
    type Value = UniqueValue;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        UniqueValue::deserialize(deserializer)
    }
}

impl<'de> Deserialize<'de> for UniqueValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(UniqueValueVisitor)
    }
}

struct UniqueValueVisitor;

impl<'de> Visitor<'de> for UniqueValueVisitor {
    type Value = UniqueValue;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value without duplicate object members")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
        Ok(UniqueValue(Value::Bool(value)))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
        Ok(UniqueValue(Value::Number(Number::from(value))))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
        Ok(UniqueValue(Value::Number(Number::from(value))))
    }

    fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
    where
        E: DeError,
    {
        Number::from_f64(value)
            .map(Value::Number)
            .map(UniqueValue)
            .ok_or_else(|| E::custom("JSON number must be finite"))
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
        Ok(UniqueValue(Value::String(value.into())))
    }

    fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
        Ok(UniqueValue(Value::String(value)))
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(UniqueValue(Value::Null))
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(UniqueValue(Value::Null))
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut values = Vec::new();
        while let Some(value) = sequence.next_element_seed(UniqueValueSeed)? {
            values.push(value.0);
        }
        Ok(UniqueValue(Value::Array(values)))
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut values = Map::new();
        let mut seen = BTreeSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if !seen.insert(key.clone()) {
                return Err(A::Error::custom(format!(
                    "duplicate JSON object member: {key}"
                )));
            }
            let value = map.next_value_seed(UniqueValueSeed)?;
            values.insert(key, value.0);
        }
        Ok(UniqueValue(Value::Object(values)))
    }
}

fn parse_unique_json(bytes: &[u8]) -> Result<Value, serde_json::Error> {
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    let value = UniqueValue::deserialize(&mut deserializer)?.0;
    deserializer.end()?;
    Ok(value)
}

fn object<'a>(value: &'a Value, context: &str) -> &'a Map<String, Value> {
    value
        .as_object()
        .unwrap_or_else(|| panic!("{context} must be an object"))
}

fn array<'a>(value: &'a Value, context: &str) -> &'a [Value] {
    value
        .as_array()
        .unwrap_or_else(|| panic!("{context} must be an array"))
}

fn string<'a>(value: &'a Value, context: &str) -> &'a str {
    value
        .as_str()
        .unwrap_or_else(|| panic!("{context} must be a string"))
}

fn assert_exact_keys(object: &Map<String, Value>, expected: &[&str], context: &str) {
    let actual = object.keys().map(String::as_str).collect::<BTreeSet<_>>();
    let expected = expected.iter().copied().collect::<BTreeSet<_>>();
    assert_eq!(actual, expected, "{context} has the wrong schema fields");
}

fn assert_steps_match_contract(case: &Map<String, Value>, contract: &ContractCase) {
    let steps = array(&case["steps"], "case.steps");
    assert_eq!(
        steps.len(),
        contract.steps.len(),
        "{} step count",
        contract.id
    );
    for (index, (step, expected)) in steps.iter().zip(contract.steps).enumerate() {
        let step = object(step, "case step");
        match expected {
            ContractStep::Notify {
                action,
                canonical_payload,
            }
            | ContractStep::AdapterNotify {
                action,
                canonical_payload,
            } => {
                assert_exact_keys(step, &["op", "action", "payload"], "notify step");
                let expected_op = if matches!(expected, ContractStep::Notify { .. }) {
                    "notify"
                } else {
                    "adapter_notify"
                };
                assert_eq!(step["op"], expected_op, "{} step {index} op", contract.id);
                assert_eq!(
                    step["action"], *action,
                    "{} step {index} action",
                    contract.id
                );
                assert_eq!(
                    canonical_json(&step["payload"]),
                    *canonical_payload,
                    "{} step {index} payload",
                    contract.id
                );
            }
            ContractStep::ApproveActive | ContractStep::RejectActive => {
                assert_exact_keys(step, &["op"], "review step");
                let expected_op = if matches!(expected, ContractStep::ApproveActive) {
                    "approve_active"
                } else {
                    "reject_active"
                };
                assert_eq!(step["op"], expected_op, "{} step {index} op", contract.id);
            }
        }
    }
}

fn record_projection(chain: &ReviewChain) -> Vec<Value> {
    chain
        .records()
        .iter()
        .map(|record| {
            json!({
                "proposal_seq": record.proposal_seq(),
                "review_id": record.review_id(),
                "intent_hash": record.intent_hash(),
                "principal": { "id": record.principal().id },
                "scope": { "app_id": record.scope().app_id },
                "intent": {
                    "action": record.intent().action(),
                    "payload": record.intent().payload(),
                },
                "status": format!("{:?}", record.status()),
            })
        })
        .collect()
}

fn active_record_index(chain: &ReviewChain) -> Option<usize> {
    let active_review_id = chain.active_review_id()?;
    Some(
        chain
            .records()
            .iter()
            .position(|record| record.review_id() == active_review_id)
            .expect("active review ID must identify one record"),
    )
}

fn dispatch_projection(intent: Option<&ExecutionIntent>) -> Value {
    intent.map_or(Value::Null, |intent| {
        json!({
            "action": intent.action(),
            "payload": intent.payload(),
        })
    })
}

fn policy_for_profile(
    profile: &str,
    registry_names: &[String],
    manifest: &CapabilityManifest,
) -> (ActionRegistry, CapabilityManifest) {
    let mut registry_names = registry_names.to_vec();
    let mut manifest = manifest.clone();
    if profile == "synthetic_readonly" {
        registry_names.push("agent.status".into());
        manifest.actions.insert(
            "agent.status".into(),
            CapabilityRule {
                permission: PermissionLevel::ReadOnly,
            },
        );
    } else {
        assert_eq!(profile, "aichat");
    }
    (ActionRegistry::new(registry_names), manifest)
}

fn proposed_projection(outcome: ReviewOutcome) -> Value {
    let ReviewOutcome::Proposed {
        review_id,
        replaced_review_id,
    } = outcome
    else {
        panic!("Propose must produce Proposed")
    };
    json!({
        "kind": "Proposed",
        "review_id": review_id,
        "replaced_review_id": replaced_review_id,
    })
}

fn execute_core_case(
    case: &Map<String, Value>,
    contract: &ContractCase,
    registry_names: &[String],
    root_manifest: &CapabilityManifest,
    principal: &Principal,
    scope: &Scope,
) -> Value {
    let (registry, manifest) = policy_for_profile(contract.profile, registry_names, root_manifest);
    let mut chain = ReviewChain::new();
    let mut decisions = Vec::new();
    let mut dispatched = None;

    for (step_index, step) in array(&case["steps"], "case.steps").iter().enumerate() {
        let step = object(step, "case step");
        let operation = string(&step["op"], "case step op");
        match operation {
            "notify" => {
                let preserved = (contract.id.ends_with("preserves_pending") && step_index == 1)
                    .then(|| (chain.clone(), serde_json::to_vec(&chain).unwrap()));
                let action = string(&step["action"], "notify action");
                let intent = ExecutionIntent::try_new(action, step["payload"].clone())
                    .expect("fixture notify intent must be valid");
                match cfp_lite_core::evaluate_gate(
                    intent,
                    principal.clone(),
                    scope.clone(),
                    &registry,
                    &manifest,
                )
                .expect("fixture authority and manifest must be valid")
                {
                    GateDecision::Dispatch { intent, permission } => {
                        decisions.push(json!({
                            "kind": "Dispatch",
                            "permission": format!("{permission:?}"),
                            "action": intent.action(),
                        }));
                        dispatched = Some(intent);
                    }
                    GateDecision::Park(ParkDecision {
                        intent,
                        principal,
                        scope,
                    }) => {
                        decisions.push(json!({
                            "kind": "Park",
                            "action": intent.action(),
                        }));
                        let (next, outcome) = chain
                            .apply(ReviewEvent::Propose {
                                park: ParkDecision {
                                    intent,
                                    principal,
                                    scope,
                                },
                            })
                            .expect("fixture proposal must be valid");
                        decisions.push(proposed_projection(outcome));
                        chain = next;
                    }
                    GateDecision::Refuse { code, action } => {
                        decisions.push(json!({
                            "kind": "Refuse",
                            "code": format!("{code:?}"),
                            "action": action,
                        }));
                    }
                }
                if let Some((before, before_bytes)) = preserved {
                    assert_eq!(chain, before, "{} must preserve old record", contract.id);
                    assert_eq!(
                        serde_json::to_vec(&chain).unwrap(),
                        before_bytes,
                        "{} must preserve every serialized record field",
                        contract.id
                    );
                }
            }
            "approve_active" | "reject_active" => {
                let active_review_id = chain
                    .active_review_id()
                    .expect("review step requires an active review")
                    .to_owned();
                let active = chain
                    .records()
                    .iter()
                    .find(|record| record.review_id() == active_review_id)
                    .expect("active review must identify a record");
                let intent_hash = active.intent_hash().to_owned();
                let event = if operation == "approve_active" {
                    ReviewEvent::Approve {
                        review_id: active_review_id,
                        intent_hash,
                    }
                } else {
                    ReviewEvent::Reject {
                        review_id: active_review_id,
                        intent_hash,
                    }
                };
                let (next, outcome) = chain.apply(event).expect("review step must be valid");
                match outcome {
                    ReviewOutcome::Approved { review_id, intent } => {
                        decisions.push(json!({
                            "kind": "Approved",
                            "review_id": review_id,
                            "action": intent.action(),
                        }));
                        dispatched = Some(intent);
                    }
                    ReviewOutcome::Rejected { review_id } => {
                        decisions.push(json!({
                            "kind": "Rejected",
                            "review_id": review_id,
                        }));
                    }
                    other => panic!("{} unexpected outcome {other:?}", contract.id),
                }
                chain = next;
            }
            other => panic!("{} has unsupported core operation {other}", contract.id),
        }
    }

    json!({
        "decisions": decisions,
        "active_review_id": chain.active_review_id(),
        "active_record": active_record_index(&chain),
        "records": record_projection(&chain),
        "dispatch": dispatch_projection(dispatched.as_ref()),
        "adapter": null,
    })
}

fn adapter_projection(contract: &ContractCase) -> Value {
    let adapter = match contract.id {
        "confirm_without_pending" => json!({
            "kind": "Refuse",
            "success": false,
            "discarded": null,
        }),
        "deny_without_pending" => json!({
            "kind": "Discard",
            "success": true,
            "discarded": null,
        }),
        other => panic!("unexpected adapter contract {other}"),
    };
    json!({
        "decisions": [],
        "active_review_id": null,
        "active_record": null,
        "records": [],
        "dispatch": null,
        "adapter": adapter,
    })
}

#[test]
fn test_aichat_gate_fixture_matches_core_outcomes() {
    for duplicate in [
        br#"{"runner":"core","runner":"adapter"}"#.as_slice(),
        br#"{"rule":{"permission":"ReadOnly","permission":"Forbidden"}}"#.as_slice(),
    ] {
        let error = parse_unique_json(duplicate).expect_err("duplicate member must be rejected");
        assert!(error.to_string().contains("duplicate JSON object member"));
    }

    let disk_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures/aichat-gate-v1.json");
    let disk_bytes = fs::read(&disk_path).expect("checked-in fixture must be readable");
    assert_eq!(disk_bytes, fixtures::AICHAT_GATE_V1_JSON.as_bytes());
    assert_eq!(
        blake3::hash(&disk_bytes).to_hex().as_str(),
        fixtures::AICHAT_GATE_V1_BLAKE3
    );

    let root = parse_unique_json(&disk_bytes).expect("fixture must be unique-key JSON");
    let root = object(&root, "fixture root");
    assert_exact_keys(
        root,
        &[
            "schema",
            "manifest",
            "registry",
            "principal",
            "scope",
            "cases",
        ],
        "fixture root",
    );
    assert_eq!(root["schema"], "aichat-gate-v1");

    let expected_registry = [
        "inc",
        "dec",
        "reset",
        "timer.start",
        "timer.pause",
        "timer.toggle",
        "timer.reset",
        "timer.add_minute",
        "timer.subtract_minute",
        "ask_ai",
        "fs.write",
        "host.confirm",
        "host.deny",
    ];
    let registry_names = array(&root["registry"], "registry")
        .iter()
        .map(|value| string(value, "registry action").to_owned())
        .collect::<Vec<_>>();
    assert_eq!(registry_names, expected_registry);
    assert_eq!(
        registry_names.iter().collect::<BTreeSet<_>>().len(),
        registry_names.len(),
        "registry actions must be unique"
    );

    let expected_manifest = json!({
        "manifest_version": "1",
        "actions": {
            "inc": { "permission": "AutoExecutable" },
            "dec": { "permission": "AutoExecutable" },
            "reset": { "permission": "AutoExecutable" },
            "timer.*": { "permission": "AutoExecutable" },
            "host.confirm": { "permission": "AutoExecutable" },
            "host.deny": { "permission": "AutoExecutable" },
            "ask_ai": { "permission": "RequiresConfirmation" },
            "fs.write": { "permission": "Forbidden" }
        }
    });
    assert_eq!(root["manifest"], expected_manifest);
    let root_manifest: CapabilityManifest = serde_json::from_value(root["manifest"].clone())
        .expect("fixture manifest must deserialize");
    root_manifest
        .validate()
        .expect("fixture manifest must validate");

    let principal_object = object(&root["principal"], "principal");
    assert_exact_keys(principal_object, &["id"], "principal");
    let principal = Principal {
        id: string(&principal_object["id"], "principal.id").into(),
    };
    assert_eq!(principal.id, "transport:aichat");
    let scope_object = object(&root["scope"], "scope");
    assert_exact_keys(scope_object, &["app_id"], "scope");
    let scope = Scope {
        app_id: string(&scope_object["app_id"], "scope.app_id").into(),
    };
    assert_eq!(scope.app_id, "app:aichat-agent2app");

    let cases = array(&root["cases"], "cases");
    assert_eq!(cases.len(), CONTRACT_CASES.len());
    let mut fixture_cases = BTreeMap::new();
    for case in cases {
        let case = object(case, "case");
        assert_exact_keys(
            case,
            &["id", "runner", "profile", "steps", "expected"],
            "case",
        );
        let id = string(&case["id"], "case.id");
        assert!(
            fixture_cases.insert(id, case).is_none(),
            "duplicate case ID {id}"
        );
    }
    assert_eq!(
        fixture_cases.keys().copied().collect::<BTreeSet<_>>(),
        CONTRACT_CASES
            .iter()
            .map(|contract| contract.id)
            .collect::<BTreeSet<_>>()
    );

    let mut actual_cases = Map::new();
    for contract in CONTRACT_CASES {
        let case = fixture_cases[contract.id];
        assert_eq!(case["runner"], contract.runner, "{} runner", contract.id);
        assert_eq!(case["profile"], contract.profile, "{} profile", contract.id);
        assert_steps_match_contract(case, contract);
        let expected = object(&case["expected"], "case.expected");
        assert_exact_keys(
            expected,
            &[
                "decisions",
                "active_review_id",
                "active_record",
                "records",
                "dispatch",
                "adapter",
            ],
            "case.expected",
        );

        let actual = if contract.runner == "core" {
            execute_core_case(
                case,
                contract,
                &registry_names,
                &root_manifest,
                &principal,
                &scope,
            )
        } else {
            adapter_projection(contract)
        };
        actual_cases.insert(contract.id.into(), actual.clone());
        assert_eq!(
            actual,
            case["expected"],
            "{} actual projection differs; all actual cases: {}",
            contract.id,
            serde_json::to_string_pretty(&actual_cases).unwrap()
        );
    }
}
