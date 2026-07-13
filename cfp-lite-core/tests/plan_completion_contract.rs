const SPLIT_PLAN: &str = include_str!("../../docs/cfp-lite-core-split-plan.md");

const STATUS_LINE: &str = "> 状态：实施完成（S1–S4e；S5 等待 makepad-dev R2 开工）";
const LEDGER_HEADING: &str = "## 0. 实施状态与证据台账（2026-07-14）";
const NEXT_HEADING: &str = "## 1. 结论先行";
const S2_HEADING: &str = "**Umbrella S2：完成。**";
const SCOPE_HEADING: &str = "边界声明：";

const EXPECTED_STAGE_ROWS: [&str; 10] = [
    "| S1 | 完成 | `specs/cfp-lite-core-s1.spec` | `7892f75faecfd1a59dc2b5a121f0a092d0730842` |",
    "| S2a | 完成 | `specs/cfp-lite-core-s2-gate-review.spec` | `4f798f00c34a3ec1416ae41e549983c226b4cb38` |",
    "| S2b | 完成（伴随分支） | makepad `specs/cfp-lite-core-s2b-aichat-integration.spec` | `8df0efbb8af452c063a01e75bb08b6d0eda897f2` |",
    "| S3 | 完成 | `specs/cfp-lite-s3-makepad-fork-notify.spec` | `6c35b050f7e554091d4b396884c917875afa8188` |",
    "| S4a | 完成 | `specs/cfp-lite-s4a-typed-ingress-kernel.spec` | `d6ad1c3afb51a0cc7d91c65648bbb4539e50ba00` |",
    "| S4b | 完成 | `specs/cfp-lite-s4b-host-ingress-vertical.spec` | `7e6a43c98f779f363939ef24c5c0eae422f3ead9` |",
    "| S4c | 完成 | `specs/cfp-lite-s4c-authority-store-runtime-log.spec` | `93832d5b75ee9b2e7e1f65b473f16e1b8283f233` |",
    "| S4d | 完成 | `specs/cfp-lite-s4d-capability-execution.spec` | `d5e7e2556a123e84a0858b1c724d48a7aec548e8` |",
    "| S4e | 完成 | `specs/cfp-lite-s4e-persistent-review.spec` | `241c521835b27230ca702f1277512e73c5bfa64d` |",
    "| S5 | 条件未触发 | 待 makepad-dev R2 开工时另立合同 | `makepad-dev/docs/a2app-realdevice.roadmap.md` 的 R2 仍为待执行路线图 |",
];

fn section_between<'a>(
    source: &'a str,
    start: &str,
    end: &str,
    label: &str,
) -> Result<&'a str, String> {
    let (_, rest) = source
        .split_once(start)
        .ok_or_else(|| format!("missing {label} start marker: {start}"))?;
    let (section, _) = rest
        .split_once(end)
        .ok_or_else(|| format!("missing {label} end marker: {end}"))?;
    Ok(section)
}

fn completion_ledger(plan: &str) -> Result<&str, String> {
    section_between(plan, LEDGER_HEADING, NEXT_HEADING, "completion ledger")
}

fn validate_completion_status(plan: &str) -> Result<(), String> {
    let status = plan
        .lines()
        .find(|line| line.starts_with("> 状态："))
        .ok_or_else(|| "missing top-level status".to_owned())?;
    if status != STATUS_LINE {
        return Err(format!("unexpected top-level status: {status}"));
    }

    let ledger = completion_ledger(plan)?;
    let exact_scope = "S1–S4e 的当前适用范围已经完成；S5 的启动条件尚未触发。下表中的";
    if !ledger.lines().any(|line| line == exact_scope) {
        return Err("completion scope is not bound to the ledger section".to_owned());
    }
    Ok(())
}

fn validate_stage_evidence(plan: &str) -> Result<(), String> {
    let ledger = completion_ledger(plan)?;
    let actual_rows: Vec<_> = ledger
        .lines()
        .filter(|line| line.starts_with("| S"))
        .collect();
    if actual_rows != EXPECTED_STAGE_ROWS {
        return Err(format!(
            "stage evidence rows differ from the reviewed matrix:\n{actual_rows:#?}"
        ));
    }
    Ok(())
}

fn validate_s2b_handoff(plan: &str) -> Result<(), String> {
    let ledger = completion_ledger(plan)?;
    let s2 = section_between(ledger, S2_HEADING, SCOPE_HEADING, "umbrella S2 handoff")?;
    for exact_line in [
        "- remote：`git@github.com-makepad:ZhangHanDong/makepad.git`",
        "- ref：`refs/heads/cfp-lite-core-s2-integration`",
        "- HEAD：`8df0efbb8af452c063a01e75bb08b6d0eda897f2`",
    ] {
        if s2.lines().all(|line| line != exact_line) {
            return Err(format!("S2 handoff is missing exact line: {exact_line}"));
        }
    }
    for evidence in [
        "4f798f00c34a3ec1416ae41e549983c226b4cb38",
        "strict lifecycle 19/19",
        "package tests 55/55",
        "Spec PASS / Quality PASS / Push YES",
        "远端 SHA 与本地 HEAD 相等",
    ] {
        if !s2.contains(evidence) {
            return Err(format!("S2 handoff is missing evidence: {evidence}"));
        }
    }
    Ok(())
}

fn validate_bounded_claims(plan: &str) -> Result<(), String> {
    let ledger = completion_ledger(plan)?;
    let exact_claim = "边界声明：这仍是 CFP-inspired 本地 profile，不是 CFP v0.3 conformance；\nmakepad 伴随分支尚未合并，OHOS mobile profile 尚未实现。S5 只有在\nmakepad-dev R2 实际开工并建立独立合同后才进入实施。";
    if !ledger.contains(exact_claim) {
        return Err("bounded completion claim is missing from the ledger".to_owned());
    }

    for contradiction in [
        "| S5 | 完成 |",
        "S5 已完成",
        "符合 CFP v0.3",
        "伴随分支已合并",
        "OHOS mobile profile 已实现",
    ] {
        if plan.contains(contradiction) {
            return Err(format!("contradictory completion claim: {contradiction}"));
        }
    }
    Ok(())
}

fn validate_completion_ledger(plan: &str) -> Result<(), String> {
    validate_completion_status(plan)?;
    validate_stage_evidence(plan)?;
    validate_s2b_handoff(plan)?;
    validate_bounded_claims(plan)
}

#[test]
fn verify_split_plan_completion_status() {
    validate_completion_status(SPLIT_PLAN).expect("completion status must be exact");
}

#[test]
fn verify_s2b_remote_handoff_identity() {
    validate_s2b_handoff(SPLIT_PLAN).expect("S2b handoff must stay inside the S2 section");
}

#[test]
fn verify_completed_stage_evidence_matrix() {
    validate_stage_evidence(SPLIT_PLAN).expect("stage rows must preserve exact associations");
}

#[test]
fn verify_completion_claims_remain_bounded() {
    validate_bounded_claims(SPLIT_PLAN).expect("completion claims must remain bounded");
}

#[test]
fn verify_completion_validator_rejects_malformed_ledger() {
    let mismatched_stage = SPLIT_PLAN.replace(
        "| S1 | 完成 | `specs/cfp-lite-core-s1.spec` | `7892f75faecfd1a59dc2b5a121f0a092d0730842` |",
        "| S1 | 完成 | `specs/cfp-lite-core-s2-gate-review.spec` | `4f798f00c34a3ec1416ae41e549983c226b4cb38` |",
    );
    assert!(validate_completion_ledger(&mismatched_stage).is_err());

    let remote_line = "- remote：`git@github.com-makepad:ZhangHanDong/makepad.git`";
    let misplaced_remote = format!("{}\n{remote_line}\n", SPLIT_PLAN.replace(remote_line, ""));
    assert!(validate_completion_ledger(&misplaced_remote).is_err());

    for contradiction in [
        "| S5 | 完成 |",
        "已符合 CFP v0.3",
        "makepad 伴随分支已合并",
        "OHOS mobile profile 已实现",
    ] {
        let contradictory = format!("{SPLIT_PLAN}\n{contradiction}\n");
        assert!(
            validate_completion_ledger(&contradictory).is_err(),
            "validator accepted contradictory claim: {contradiction}"
        );
    }
}
