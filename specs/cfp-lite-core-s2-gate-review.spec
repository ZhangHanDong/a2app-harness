spec: task
name: "CFP-lite Core S2a Gate and Review Foundation"
tags: [cfp-lite, protocol, core, gate, review, s2a]
---

## 意图

执行 `docs/cfp-lite-core-split-plan.md` 的 S2a，把 makepad-dev
`aichat-agent2app` 现有权限闸门与单槽审批状态机所需的治理语义固化进
`cfp-lite-core`。本合同交付 transport-agnostic 的不可伪造
ExecutionIntent、权威 gate 决策、确定性 ReviewChain 与共享 fixture。
S2b 再由 makepad-dev 仓库内合同删除本地实现并固定依赖本阶段通过后的 core rev；
S2 总阶段只有在 S2a 与 S2b 都通过后才完成。

## 约束

- `intent`、`gate`、`review` 必须保持纯函数或确定性 reducer，不得读取 I/O、系统时钟、随机数或环境变量
- `cfp-lite-core` 生产依赖仍只允许 `serde`、`serde_json` 和 `blake3`
- 每个可执行意图必须同时绑定 action 与 canonical payload hash；字段不得由安全 Rust 调用方绕过构造器改写
- gate 的 principal 与 scope 必须由调用方显式传入且非空，不得信任 payload 内自报身份
- registry 外 action 必须 closed-world 拒绝；registry 内未配置 permission 的 action 必须默认要求确认
- ReviewChain 的全部状态转移必须由显式事件驱动；相同初始状态与事件序列必须得到逐字节相同的投影
- 所有非 Propose review 事件必须同时匹配 review_id 与 intent_hash；任何不匹配都不得改变链或 Dispatch
- makepad-dev 不得复制 core 的 PermissionLevel、ExecutionIntent、gate 或 review reducer
- S1 Envelope、Manifest、Legacy、redaction、shared re-export 与三进程运行时行为不得改变

## 已定决策

- 新模块: `intent`、`gate`、`review`、`fixtures`
- ExecutionIntent 是 opaque 值；私有字段为 `action`、`payload`、`payload_hash`、`intent_hash`，只提供只读 getter
- ExecutionIntent API: `try_new(action, serde_json::Value)` 与 `from_json_str(action, &str)`；两者都计算哈希，不提供 unchecked constructor 或不校验反序列化
- ExecutionIntent 提供 `validate_integrity()`；gate 与 ReviewChain Propose 在产生任何 decision/state change 前必须重新验证
- payload_hash: canonical payload JSON 字节的 BLAKE3 小写十六进制字符串
- intent_hash: canonical JSON `{\"action\": action, \"payload_hash\": payload_hash}` 字节的 BLAKE3 小写十六进制字符串
- ReviewChain 持有有序 records、单个 active_review_id 与从 1 开始的 next_proposal_seq；不覆盖或删除历史 record
- 稳定 review_id: `review:` 加 canonical `{intent_hash, principal_id, scope_app_id, proposal_seq}` 的完整 64 字符 BLAKE3；同一初始链与事件序列重放得到同一 ID，相同意图再次 Propose 使用下一序号得到不同 ID
- Gate 签名返回 `Result<GateDecision, ProtocolError>`，输入为 `ExecutionIntent`、transport 绑定的 `Principal`、`Scope`、`ActionRegistry` 与 `CapabilityManifest`
- Gate 校验顺序固定为 intent integrity → Principal → Scope → Manifest.validate → registry/permission；任一结构错误返回 Err 且不产生 decision
- Principal 最小字段固定为 `id`，Scope 最小字段固定为 `app_id`
- `ParkDecision` 字段固定为 `intent`、`principal`、`scope`
- GateDecision 形状固定为 `Dispatch { intent, permission }`、`Park(ParkDecision)`、`Refuse { code, action }`
- ReadOnly/AutoExecutable → Dispatch，RequiresConfirmation → Park，Forbidden/registry 外 → Refuse
- Refuse 错误码: registry 外为 `UnknownAction`，Forbidden 为 `ActionForbidden`
- Review 状态: `Pending`、`Approved`、`Rejected`、`Deferred`、`Withdrawn`、`Expired`
- ReviewEvent: `Propose { park: ParkDecision }`；`Approve`、`Reject`、`Defer`、`Withdraw`、`Expire` 均携带 review_id 与 intent_hash
- ReviewOutcome: `Proposed { review_id, replaced_review_id: Option<String> }`、`Approved { review_id, intent }`、`Rejected { review_id }`、`Deferred { review_id }`、`Withdrawn { review_id }`、`Expired { review_id }`；Rejected/Deferred/Withdrawn/Expired 不携带 intent
- Review reducer 签名以不可变链为输入并返回 `Result<(ReviewChain, ReviewOutcome), ProtocolError>`；任何 Err 都使原链逐字节不变且无 outcome
- Pending 或 Deferred 可进入 Approved、Rejected、Withdrawn、Expired；Pending 可进入 Deferred；终态不得再次转移
- 提交任意新 Park review 时，已有 Pending/Deferred 单槽 record 自动进入 Withdrawn；新 record 总是追加为 Pending，outcome 返回旧 review_id
- Approved、Rejected、Withdrawn、Expired 后 active_review_id 清为 None；Deferred 保持 active；Propose 把 active_review_id 指向新 record
- Approve outcome 只有在 review_id 与 intent_hash 双重匹配时携带原始 ExecutionIntent 供调用方 Dispatch
- 空链或未知 review_id 返回 `ReviewNotFound`；ID 命中但 intent_hash 不匹配返回 `ReviewBindingMismatch`；不允许的状态边返回 `InvalidReviewTransition`
- 错误码新增: `ActionForbidden`、`ReviewNotFound`、`ReviewBindingMismatch`、`InvalidReviewTransition`
- Expire 只接受显式事件；S2a 不读取时间，也不实现自动 expiry
- 共享 fixture: `cfp-lite-core/fixtures/aichat-gate-v1.json`；`fixtures` namespace 以 `AICHAT_GATE_V1_JSON` 与 `AICHAT_GATE_V1_BLAKE3` 只读暴露同一文件字节与固定 hash
- fixture 必须包含固定 case IDs: `auto_no_pending`、`auto_preserves_pending`、`readonly_no_pending`、`forbidden_no_pending`、`forbidden_preserves_pending`、`unknown_no_pending`、`unknown_preserves_pending`、`park`、`approve`、`reject`、`replace_different`、`replace_same`、`confirm_without_pending`、`deny_without_pending`
- S2b legacy adapter 对无 active review 的 `host.confirm` 保持 Refuse；对无 active review 的 `host.deny` 返回成功 `Discard(None)` no-op，不向 core reducer 伪造 review ID
- S2a 用 public gate/review API 执行前 12 个 core cases；两个 without_pending cases 在 S2a 只校验 fixture 字面预期，由 S2b adapter integration test 实际执行全部 14 项
- S2b 合同固定路径: makepad-dev `specs/cfp-lite-core-s2b-aichat-integration.spec`；它必须 pin S2a 通过并推送后的 git rev，删除本地 PermissionLevel/PendingConfirmation/gate/reducer，运行 aichat package tests 与同一 fixture bytes
- manifest hash 重审、reviewer authority、完整 principal/app/bundle/manifest/expiry subject hash、自动 expiry、持久恢复、并发决定与 execution ledger 留到 S4

## 边界

### 允许修改
- ./Cargo.toml
- ./Cargo.lock
- cfp-lite-core/**
- .github/workflows/**
- specs/cfp-lite-core-s2-gate-review.spec
- docs/superpowers/plans/**

### 禁止修改
- shared/src/**
- harness/src/**
- harness/tests/**
- makepad-host/src/**
- makepad-host/Cargo.toml
- .pi/extensions/makepad/**
- 不得增加 samod、automerge、autosurgeon、tokio、WebSocket 或 Makepad 依赖
- 不得增加持久化、网络 transport、系统时间或随机 ID 生成
- 不得开始 S3 的 Makepad fork 依赖切换或 S4 的 Harness typed ingress/AuthorityStore

## 验收标准

场景: ExecutionIntent 对 payload object key 顺序稳定
  测试: test_execution_intent_hash_is_canonical
  Level: unit
  Targets: ExecutionIntent constructor and canonical JSON
  假设 两个输入具有相同 action 与语义相同但 object key 顺序不同的 JSON payload
  当分别构造 ExecutionIntent
  那么两者 payload_hash 与 intent_hash 完全相同
  并且两个哈希均为 64 个小写十六进制字符

场景: ExecutionIntent 绑定 action 与 payload
  测试: test_execution_intent_hash_binds_action_and_payload
  Level: unit
  Targets: ExecutionIntent content binding
  假设 基准 ExecutionIntent 已构造
  当只改变 action 或只改变 payload
  那么每次 intent_hash 均与基准不同
  并且原始 payload 可从意图无损读取

场景: 非法 ExecutionIntent 输入被拒绝
  测试: test_execution_intent_rejects_invalid_input
  Level: unit
  假设 `try_new` 的 action 为空或 `from_json_str` 的 payload 无法解析
  当分别调用两个受检构造器
  那么返回 `InvalidField`
  并且不产生部分意图或哈希

场景: 被篡改的 ExecutionIntent 不得进入 gate 或 review
  测试: test_execution_intent_integrity_is_revalidated
  Level: unit
  Targets: private-field invariant plus gate/propose integrity checks
  假设 test-only 构造分别篡改 payload、payload_hash 或 intent_hash 的意图
  当每个篡改意图进入 gate 或 Propose
  那么每次均返回 `InvalidField`
  并且不得产生 GateDecision、ReviewOutcome 或链状态变化

场景: review_id 对重放稳定且对 proposal 唯一
  测试: test_review_id_is_stable_for_replay_and_unique_per_proposal
  Level: unit
  Targets: review proposal identity
  假设 两条相同初始链分别接收相同意图的 Propose
  当两条链各自再接收一次相同意图的 Propose
  那么相同 proposal sequence 的 review_id 逐字节相同
  并且第二次 proposal 使用下一序号且 review_id 不等于第一次

场景: registry 外 action 被 gate 拒绝
  测试: test_gate_refuses_unregistered_action
  Level: unit
  Targets: authoritative gate decision
  假设 ActionRegistry 不包含意图 action
  当使用非空 transport Principal 与 Scope 执行 gate
  那么结果为 Refuse
  并且错误码为 `UnknownAction`

场景: registry 内未配置权限的 action 被 Park
  测试: test_gate_parks_registered_action_without_permission
  Level: unit
  假设 ActionRegistry 包含 action 且 Manifest 未配置该 action
  当执行 gate
  那么结果为 Park
  并且 Park 值绑定原始 ExecutionIntent、Principal 与 Scope

场景: 可自动执行与只读 action 被 Dispatch
  测试: test_gate_dispatches_auto_and_read_only_actions
  Level: unit
  假设 Manifest 分别把两个已注册 action 配置为 AutoExecutable 与 ReadOnly
  当分别执行 gate
  那么两个结果均为 Dispatch
  并且 Dispatch 保留各自原始 ExecutionIntent

场景: Forbidden action 被 gate 拒绝
  测试: test_gate_refuses_forbidden_action
  Level: unit
  假设 Manifest 把已注册 action 配置为 Forbidden
  当执行 gate
  那么结果为 Refuse
  并且错误码为 `ActionForbidden`

场景: gate 拒绝空 transport 权威上下文
  测试: test_gate_rejects_empty_principal_or_scope
  Level: unit
  假设 Principal id 或 Scope app_id 中恰有一个为空
  当逐一执行 gate
  那么每次均返回 `InvalidField`
  并且不得 Dispatch 或 Park

场景: gate 对复合非法输入按固定顺序 fail closed
  测试: test_gate_validation_order_and_invalid_manifest
  Level: unit
  Targets: gate Result error precedence and manifest validation
  假设 intent、Principal、Scope 与 Manifest 同时存在多个无效字段
  当依次修复前一个错误并重复执行 gate
  那么首次失败阶段顺序精确为 intent integrity、`principal.id`、`scope.app_id`、`manifest`
  并且任何无效 Manifest 都返回 Err 而非 Dispatch、Park 或 Refuse

场景: Propose 创建 Pending review
  测试: test_review_propose_creates_pending_record
  Level: unit
  Targets: ReviewChain reducer
  假设 ReviewChain 为空且 gate 结果为 Park
  当应用 Propose 事件
  那么链中出现一个 Pending record
  并且 record 完整绑定 proposal_seq、review_id、intent_hash、Principal、Scope 与 ExecutionIntent

场景: 正确 Approve 释放原始意图
  测试: test_review_approve_dispatches_bound_intent
  Level: unit
  假设 ReviewChain 含一个 Pending record
  当使用正确 review_id 与 intent_hash 应用 Approve
  那么 record 进入 Approved
  并且 outcome 只携带该 record 的原始 ExecutionIntent，active_review_id 清为 None

场景: review 事件绑定不匹配时保持事务性
  测试: test_review_events_reject_binding_mismatch_transactionally
  Level: unit
  假设 ReviewChain 含一个 Pending record
  当对 Approve、Reject、Defer、Withdraw、Expire 分别使用未知 review_id 或错误 intent_hash
  那么未知 ID 返回 `ReviewNotFound` 且错误 hash 返回 `ReviewBindingMismatch`
  并且每次失败后 ReviewChain 保持逐字节不变且不产生 outcome

场景: Reject 不释放意图且终态不可重入
  测试: test_review_reject_is_terminal_without_dispatch
  Level: unit
  假设 ReviewChain 含一个 Pending record
  当应用 Reject 后再尝试 Approve
  那么 Reject outcome 不含 ExecutionIntent
  并且第二次转移返回 `InvalidReviewTransition`

场景: Deferred review 可被批准
  测试: test_review_defer_then_approve
  Level: unit
  假设 ReviewChain 含一个 Pending record
  当依次应用 Defer 与正确绑定的 Approve
  那么中间状态为 Deferred 且保持 active，最终状态为 Approved 且 active_review_id 为 None
  并且最终 outcome 携带原始 ExecutionIntent

场景: Withdraw 与 Expire 都是无执行终态
  测试: test_review_withdraw_and_expire_are_terminal
  Level: unit
  假设 两条独立 ReviewChain 各含一个 Pending record
  当分别应用 Withdraw 与 Expire 后再尝试 Approve
  那么两个首次 outcome 均不含 ExecutionIntent 且 active_review_id 清为 None
  并且两个二次转移均返回 `InvalidReviewTransition`

场景: Review 状态转移矩阵完整且终态封闭
  测试: test_review_transition_matrix_is_complete
  Level: unit
  Targets: every legal and illegal review status edge
  假设分别构造 Pending、Deferred 与 Approved、Rejected、Withdrawn、Expired 四种终态 record
  当表驱动执行 Pending 与 Deferred 的全部事件以及每个终态的全部非 Propose 事件
  那么 Pending/Deferred 只允许合同已定的状态边
  并且其他每条边均返回 `InvalidReviewTransition` 且链逐字节不变

场景: 新 proposal 确定性替换旧单槽 review
  测试: test_review_proposal_replaces_active_single_slot
  Level: unit
  假设 ReviewChain 含一个 Pending 或 Deferred record
  当分别提交不同意图与相同意图的下一次 Propose
  那么旧 record 进入 Withdrawn 且新 record 为 Pending
  并且新 record 使用下一 proposal_seq，outcome 返回旧 review_id 且两个 record ID 不同

场景: ReviewChain 重放具有确定性
  测试: test_review_chain_replay_is_deterministic
  Level: unit
  Targets: serialized ReviewChain projection
  假设 固定的初始状态与 Propose、replace-same、Defer、Approve 事件序列
  当独立重放两次并序列化最终 ReviewChain
  那么两次 JSON 字节完全相同
  并且事件或状态中不存在 timestamp、nonce、UUID 或外部句柄字段

场景: gate 与 review 源码排除副作用 API
  测试: test_gate_review_sources_exclude_side_effect_apis
  Level: integration
  Targets: intent.rs, gate.rs, and review.rs source discipline
  假设读取 intent、gate 与 review 三个生产模块源码
  当检查 imports、路径与函数调用
  那么 intent、gate、review 保持纯函数或确定性 reducer，不得读取 I/O、系统时钟或环境变量
  并且源码不引用 std::fs、std::env、SystemTime、Instant、std::net、std::thread 或任何熵源 API

场景: aichat gate fixture 覆盖迁移前行为
  测试: test_aichat_gate_fixture_matches_core_outcomes
  Level: integration
  Targets: checked-in fixture and public gate/review API
  假设读取 `aichat-gate-v1.json` 且 case IDs 精确等于已定的 14 项集合
  当 core 用 public gate/review API 执行 12 个非 without_pending cases，并解析两个 adapter-only cases
  那么 12 个 core cases 的 decision、最终 active review、record 状态与 dispatch payload 符合 fixture
  并且两个 adapter-only 字面预期精确为 confirm Refuse 与 deny 成功 Discard(None)，只读 API 字节及固定 BLAKE3 hash 完全匹配磁盘文件

场景: S2 保持 core 依赖纪律
  测试: test_core_dependency_allowlist
  Level: integration
  假设 Cargo metadata 返回 `cfp-lite-core` 的直接 normal dependencies
  当检查这些直接普通生产依赖的 package identity
  那么依赖集合仍精确等于 serde、serde_json 与 blake3
  并且不存在 runtime、transport 或 Makepad 依赖

## 排除范围

- makepad-dev UI 视觉改动、prompt 工程或非 gate/review 测试重构
- S3 makepad-host 切换 ZhangHanDong/makepad fork 与 agent.notify smoke
- S4 typed IngressDoc、RuntimeEventLog、AuthorityStore、execution ledger 与持久 ReviewChain
- S4 manifest-version re-gate、reviewer authority、自动 expiry、重启恢复、并发决定和完整 review subject binding
- S5 OHOS 单进程 profile
- CFP v0.3 Claim、Commitment、CfpUri 与 AppBundle 合规对象
