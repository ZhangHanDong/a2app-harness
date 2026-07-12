use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use cfp_lite_core::{
    ActionRegistry, CapabilityManifest, ExecutionIntent, GateDecision, Principal, ReviewChain,
    ReviewEvent, ReviewOutcome, Scope, fixtures,
};
use serde_json::{Map, Value, json};

const EXPECTED_CASE_IDS: [&str; 14] = [
    "auto_no_pending",
    "auto_preserves_pending",
    "readonly_no_pending",
    "forbidden_no_pending",
    "forbidden_preserves_pending",
    "unknown_no_pending",
    "unknown_preserves_pending",
    "park",
    "approve",
    "reject",
    "replace_different",
    "replace_same",
    "confirm_without_pending",
    "deny_without_pending",
];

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

fn record_statuses(chain: &ReviewChain) -> Vec<Value> {
    chain
        .records()
        .iter()
        .map(|record| Value::String(format!("{:?}", record.status())))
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

fn execute_core_case(
    case: &Map<String, Value>,
    registry: &ActionRegistry,
    manifest: &CapabilityManifest,
    principal: &Principal,
    scope: &Scope,
) {
    let case_id = string(&case["id"], "case.id");
    let mut chain = ReviewChain::new();
    let mut decisions = Vec::new();
    let mut dispatched = None;

    for step in array(&case["steps"], "case.steps") {
        let step = object(step, "case step");
        let operation = string(&step["op"], "case step op");
        match operation {
            "notify" => {
                assert_exact_keys(step, &["op", "action", "payload"], "notify step");
                let action = string(&step["action"], "notify action");
                let intent = ExecutionIntent::try_new(action, step["payload"].clone())
                    .expect("fixture notify intent must be valid");
                match cfp_lite_core::evaluate_gate(
                    intent,
                    principal.clone(),
                    scope.clone(),
                    registry,
                    manifest,
                )
                .expect("fixture authority and manifest must be valid")
                {
                    GateDecision::Dispatch { intent, .. } => {
                        decisions.push(Value::String("Dispatch".into()));
                        dispatched = Some(intent);
                    }
                    GateDecision::Park(park) => {
                        decisions.push(Value::String("Park".into()));
                        let (next, outcome) = chain
                            .apply(ReviewEvent::Propose { park })
                            .expect("fixture proposal must be valid");
                        assert!(matches!(outcome, ReviewOutcome::Proposed { .. }));
                        chain = next;
                    }
                    GateDecision::Refuse { code, .. } => {
                        decisions.push(Value::String(format!("Refuse:{code:?}")));
                    }
                }
            }
            "approve_active" | "reject_active" => {
                assert_exact_keys(step, &["op"], "review step");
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
                    ReviewOutcome::Approved { intent, .. } => {
                        decisions.push(Value::String("Approved".into()));
                        dispatched = Some(intent);
                    }
                    ReviewOutcome::Rejected { .. } => {
                        decisions.push(Value::String("Rejected".into()));
                    }
                    other => panic!("{case_id} produced unexpected review outcome {other:?}"),
                }
                chain = next;
            }
            other => panic!("{case_id} has unsupported core operation {other}"),
        }
    }

    let expected = object(&case["expected"], "case.expected");
    assert_eq!(
        Value::Array(decisions),
        expected["decisions"],
        "{case_id} decision trace differs"
    );
    assert_eq!(
        active_record_index(&chain).map_or(Value::Null, |index| json!(index)),
        expected["active_record"],
        "{case_id} active review differs"
    );
    assert_eq!(
        Value::Array(record_statuses(&chain)),
        expected["record_statuses"],
        "{case_id} record status projection differs"
    );
    assert_eq!(
        dispatch_projection(dispatched.as_ref()),
        expected["dispatch"],
        "{case_id} dispatch payload differs"
    );
    assert_eq!(expected["adapter"], Value::Null);
}

#[test]
fn test_aichat_gate_fixture_matches_core_outcomes() {
    let disk_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures/aichat-gate-v1.json");
    let disk_bytes = fs::read(&disk_path).expect("checked-in fixture must be readable");
    assert_eq!(disk_bytes, fixtures::AICHAT_GATE_V1_JSON.as_bytes());
    assert_eq!(
        blake3::hash(&disk_bytes).to_hex().as_str(),
        fixtures::AICHAT_GATE_V1_BLAKE3
    );

    let root: Value = serde_json::from_slice(&disk_bytes).expect("fixture must be valid JSON");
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

    let registry_values = array(&root["registry"], "registry");
    let registry_names = registry_values
        .iter()
        .map(|value| string(value, "registry action"))
        .collect::<Vec<_>>();
    assert_eq!(
        registry_names,
        [
            "inc",
            "agent.status",
            "ask_ai",
            "fs.write",
            "host.confirm",
            "host.deny"
        ]
    );
    assert_eq!(
        registry_names
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .len(),
        registry_names.len(),
        "registry actions must be unique"
    );
    let registry = ActionRegistry::new(registry_names);

    let manifest_object = object(&root["manifest"], "manifest");
    assert_exact_keys(
        manifest_object,
        &["manifest_version", "actions"],
        "manifest",
    );
    let manifest_actions = object(&manifest_object["actions"], "manifest.actions");
    assert_eq!(
        manifest_actions
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([
            "agent.status",
            "ask_ai",
            "fs.write",
            "host.confirm",
            "host.deny",
            "inc"
        ])
    );
    for (action, rule) in manifest_actions {
        let rule = object(rule, "manifest action rule");
        assert_exact_keys(rule, &["permission"], &format!("manifest action {action}"));
        assert!(
            matches!(
                string(&rule["permission"], "manifest permission"),
                "ReadOnly" | "RequiresConfirmation" | "AutoExecutable" | "Forbidden"
            ),
            "manifest action {action} has an unknown permission"
        );
    }
    let manifest: CapabilityManifest = serde_json::from_value(root["manifest"].clone())
        .expect("fixture manifest must deserialize");
    manifest.validate().expect("fixture manifest must validate");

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
    assert_eq!(cases.len(), EXPECTED_CASE_IDS.len());
    let case_ids = cases
        .iter()
        .map(|case| string(&object(case, "case")["id"], "case.id"))
        .collect::<Vec<_>>();
    assert_eq!(
        case_ids.iter().copied().collect::<BTreeSet<_>>(),
        EXPECTED_CASE_IDS.into_iter().collect::<BTreeSet<_>>()
    );
    assert_eq!(
        case_ids.iter().copied().collect::<BTreeSet<_>>().len(),
        case_ids.len(),
        "fixture case IDs must not repeat"
    );

    let mut core_case_count = 0;
    let mut adapter_case_count = 0;
    for case in cases {
        let case = object(case, "case");
        assert_exact_keys(case, &["id", "runner", "steps", "expected"], "case");
        let expected = object(&case["expected"], "case.expected");
        assert_exact_keys(
            expected,
            &[
                "decisions",
                "active_record",
                "record_statuses",
                "dispatch",
                "adapter",
            ],
            "case.expected",
        );

        match string(&case["runner"], "case.runner") {
            "core" => {
                core_case_count += 1;
                execute_core_case(case, &registry, &manifest, &principal, &scope);
            }
            "adapter" => {
                adapter_case_count += 1;
                assert_eq!(expected["decisions"], json!([]));
                assert_eq!(expected["active_record"], Value::Null);
                assert_eq!(expected["record_statuses"], json!([]));
                assert_eq!(expected["dispatch"], Value::Null);

                let steps = array(&case["steps"], "adapter case.steps");
                assert_eq!(steps.len(), 1);
                let step = object(&steps[0], "adapter step");
                assert_exact_keys(step, &["op", "action", "payload"], "adapter step");
                assert_eq!(step["op"], "adapter_notify");
                assert_eq!(step["payload"], json!({}));

                let adapter = object(&expected["adapter"], "expected.adapter");
                assert_exact_keys(
                    adapter,
                    &["kind", "success", "discarded"],
                    "expected.adapter",
                );
                assert_eq!(adapter["discarded"], Value::Null);
                match string(&step["action"], "adapter action") {
                    "host.confirm" => {
                        assert_eq!(adapter["kind"], "Refuse");
                        assert_eq!(adapter["success"], false);
                    }
                    "host.deny" => {
                        assert_eq!(adapter["kind"], "Discard");
                        assert_eq!(adapter["success"], true);
                    }
                    other => panic!("unexpected adapter-only action {other}"),
                }
            }
            other => panic!("unsupported case runner {other}"),
        }
    }
    assert_eq!(core_case_count, 12);
    assert_eq!(adapter_case_count, 2);
}
