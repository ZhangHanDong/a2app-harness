spec: task
name: "CFP-lite Split Plan Completion Ledger"
tags: [cfp-lite, completion, ledger, cross-repo]
---

## 意图

在 `docs/cfp-lite-core-split-plan.md` 中留下可核验的实施台账：准确记录
S1–S4e 已完成、S2b makepad 伴随分支的精确远端提交，以及 S5 仍受
makepad-dev R2 开工条件约束。这个收口只改变计划状态与证据，不改变任何
协议、运行时或依赖；只新增一个读取该计划文本的契约测试。

## 约束

- 台账中的提交必须来自实际 Git 历史；不得写简称不明或尚未推送的提交
- S2b 必须同时记录远端仓库、完整 ref、完整 HEAD、所 pin 的 core rev 与验证结论
- 只有 S2a 与 S2b 的合同、测试、独立审查、远端 publication 均完成后，才能把 umbrella S2 标为完成
- S5 只能标为条件未触发；不得声称 OHOS mobile profile 已实现
- 不得把 CFP-inspired / CFP-lite profile 写成 CFP v0.3 conformance
- 不得修改生产代码、既有测试、CI、依赖锁文件、makepad 伴随仓库或既有阶段合同

## 已定决策

- `docs/cfp-lite-core-split-plan.md` 顶部状态改成“实施完成：S1–S4e；S5 条件未触发”语义
- 在同一文档新增“实施台账”表，逐项记录 S1、S2a、S2b、S3、S4a、S4b、S4c、S4d、S4e、S5
- a2app 阶段以每段通过门禁后的终点提交为证据；S2b 以 makepad 远端分支精确 HEAD 为证据
- S2b 远端固定为 `git@github.com-makepad:ZhangHanDong/makepad.git` 的 `refs/heads/cfp-lite-core-s2-integration`
- S2b HEAD 固定为 `8df0efbb8af452c063a01e75bb08b6d0eda897f2`
- S2b pin 的 core rev 固定为 `4f798f00c34a3ec1416ae41e549983c226b4cb38`
- S5 条件以 `makepad-dev/docs/a2app-realdevice.roadmap.md` 的 R2 仍为待执行路线图为依据

## 边界

### 允许修改

- docs/cfp-lite-core-split-plan.md
- cfp-lite-core/tests/plan_completion_contract.rs
- specs/cfp-lite-plan-completion-ledger.spec

### 禁止修改

- Cargo.toml
- Cargo.lock
- cfp-lite-core/src/**
- cfp-lite-core/Cargo.toml
- shared/**
- harness/**
- makepad-host/**
- .pi/**
- .github/**
- 任何 makepad-dev 工作树文件

## 验收标准

场景: split plan 状态准确反映当前适用范围
  测试: verify_split_plan_completion_status
  Level: integration
  Targets: docs/cfp-lite-core-split-plan.md status and ledger
  假设 S1–S4e 的阶段合同和实现均已在 a2app 目标分支完成
  并且 makepad-dev R2 尚未开工
  当读取 split plan 顶部状态和实施台账
  那么 S1–S4e 被标记为完成
  并且 S5 被标记为条件未触发而不是完成

场景: 跨仓 S2b publication 可由精确身份核验
  测试: verify_s2b_remote_handoff_identity
  Level: integration
  Targets: docs/cfp-lite-core-split-plan.md S2 ledger row
  假设 makepad 伴随分支已通过 18 authored scenarios 与 synthetic boundary
  当读取 S2b 台账行
  那么它包含远端仓库 `git@github.com-makepad:ZhangHanDong/makepad.git`
  并且包含完整 ref `refs/heads/cfp-lite-core-s2-integration`
  并且包含完整 HEAD `8df0efbb8af452c063a01e75bb08b6d0eda897f2`
  并且包含完整 core pin `4f798f00c34a3ec1416ae41e549983c226b4cb38`
  并且明确记录 lifecycle 19/19、package tests 55/55、独立审查通过与远端 SHA 相等

场景: 每个已完成阶段有合同与终点提交证据
  测试: verify_completed_stage_evidence_matrix
  Level: integration
  Targets: docs/cfp-lite-core-split-plan.md implementation ledger
  假设当前目标分支包含 S1、S2a、S3、S4a、S4b、S4c、S4d、S4e 的完整历史
  当逐行检查实施台账
  那么每个已完成阶段都列出其 agent-spec 合同路径
  并且每个 a2app 阶段都列出历史中可达的终点提交
  并且 S2 只有在 S2a 与 S2b 两行均完成后才被汇总为完成

场景: 收口不夸大 CFP 或移动端交付
  测试: verify_completion_claims_remain_bounded
  Level: integration
  Targets: docs/cfp-lite-core-split-plan.md scope statement
  假设桌面 CFP-lite profile 已完成 S1–S4e
  当读取最终状态说明
  那么文档仍明确它是 CFP-inspired 本地 profile 而非 CFP v0.3 conformance
  并且不声称 makepad 伴随分支已合并
  并且不声称 OHOS mobile profile 已实现

场景: 台账结构错配或矛盾声明必须失败
  测试: verify_completion_validator_rejects_malformed_ledger
  Level: unit
  Targets: cfp-lite-core/tests/plan_completion_contract.rs structured ledger validator
  假设一份当前有效的 split plan
  当把 S1 的合同与终点提交交换到错误行
  或者把 S2b remote 身份移出台账 section
  或者追加 S5 已完成、已符合 CFP v0.3、伴随分支已合并或 OHOS profile 已实现的矛盾声明
  那么契约校验必须返回错误
  并且不能因相同字符串仍存在于文档其他位置而通过
