spec: task
name: "CFP-lite S4e Persistent Review Authority"
tags: [cfp-lite, review-chain, review-projection, recovery, enforce, s4e]
---

## 意图

完成 `docs/cfp-lite-core-split-plan.md` 的 S4e 与演进计划 P4：把 S4d 的
enforce Park 提升为可恢复、不可绕过、可审计的持久 ReviewChain，并由独立
ReviewResponseInbox 接收 Makepad Host 决定。ReviewProjection 仍是可删除投影，
只有 Harness AuthorityStore 中有效 approve 才能原子地产生一次执行请求。

## 约束

- `cfp-lite-core` 必须继续只依赖 serde、serde_json、blake3；review reducer 不得读取 I/O、时钟、随机、samod、tokio、WebSocket 或 Makepad API
- 现有 `ReviewChain` 必须是 approve/reject/defer/withdraw/expire 的唯一转移状态机；Harness 不得复制第二套 review 状态机
- 持久 review 必须绑定完整 validated GateBinding、source event ID、canonical intent hash、command transport principal、Harness-bound reviewer principal、app scope、manifest content hash、proposal sequence 与 expiry
- enforce Park GateBinding 必须保留 manifest 选定的 post-review executor/retry，但在 approve 前仍不可执行；合法 Approved 只能派生保留原绑定字段并携带 review authorization ID 的 `ReviewedDispatch`
- review lifetime 固定为 `86_400_000` 毫秒；Harness 提供 authoritative proposed/observed time，wire `created_at` 不是 expiry authority
- review ID 必须使用 domain-separated canonical BLAKE3 且覆盖所有绑定字段（含 expected reviewer 与 proposal time）；绑定、reviewer 或 manifest 变化必须得到不同 ID
- ReviewChain 保持一个 active Pending/Deferred slot；新 Park 必须在同一提交中 Withdraw 旧 active review 并移除旧 parked binding
- enforce Park 必须在同一 WAL frame 追加 capability 与 review.proposed、保存 review/binding、推进 ingress ack，且 ExecutionRequested 计数为零
- approve 必须在同一 WAL frame 追加 review.approved 与唯一 ExecutionRequested，移除 parked binding；不得由投影、Pi 字符串、Host 自报 execution 或单独 mpsc enqueue 产生
- reject、withdraw、expire 必须终结 review 并移除 parked binding；defer 保持 active/binding/原 expiry；四者都不得产生 ExecutionRequested
- 重复 response 不追加第二事实；不同 response 对 terminal review 的并发/迟到决定必须 ack 并只追加脱敏 review.decision_ignored，永不产生第二次执行
- review response 必须校验 exact review ID、intent hash、manifest hash、app scope、decision action、byte/depth limits 与 Harness 绑定 reviewer principal；claimed reviewer/producer/timestamp 不得授予权限
- Host 只允许提交 `review.approve`、`review.reject`、`review.defer`；propose/withdraw/expire、gate/execution shaped 输入与未知 review action 必须 fail closed
- manifest 改变必须在 listener/Host spawn 前 Withdraw 旧 review；重新 Park 创建新 review，Dispatch 使用原 stable execution ID，Refuse 不创建 review/execution；旧决定无效
- proposal/decision/ignored review RuntimeEvent 只保存稳定 ID、action、hash、principal/scope、manifest、expiry、状态与脱敏 code，不得保存完整 payload、prompt、Splash、debug params、模型输出、secret 或错误栈
- RuntimeProjection 必须从全序事件重建 review 因果；Approved fact 必须声明 execution ID且下一条 event 是 source/intent/ID 均匹配的唯一 ExecutionRequested；AuthorityStore 另行验证两条 event 同 WAL generation，其他终态不得声明 execution link
- RuntimeDoc `review_views` 最多 64 项且只含脱敏可覆盖字段；删除、伪造或回放投影不得改变 AuthorityStore、review 或 execution
- ReviewDoc 必须与 RuntimeDoc/IngressDoc 是三个不同 document ID；Host 只写 response inbox，Harness 只写 ack，AuthorityStore 不进入任何 CRDT 文档
- review change loop 的固定启动顺序必须是先注册 changes stream、再读取当前 snapshot、最后消费 stream；启动前已有与读取竞态 response 都必须各校验并应用一次
- Harness 必须在开放 samod/JSON listener 与 Host spawn 前恢复 AuthorityStore并提交所有到期 review.expired；运行期以有界扫描提交到期 review
- Host 必须从 ReviewProjection 渲染确认卡并用 review ID 提交决定；Host restart 后本地状态清空仍从投影恢复，不得本地批准或写权威事实
- Pi JSON WS 与 legacy Label 不增加 review decision variant；直接发送 `approved`、approve-shaped JSON 或 execution ID 不得改变 review/execution
- AuthorityStore schema/reducer 版本按不兼容模型递增；S4d store、损坏 review snapshot、park/review 不一致、孤儿 review parent 与伪造 approval-execution link 必须 fail closed
- 保留唯一 `smoke_json_ws_launch_clear_debug_streaming` fixed-port Tokio test 与唯一 Harness child helper；新增 review recovery 阶段必须串行且所有 child/replica 被回收
- S4e 默认 profile 保持 shadow，验收 review 路径显式使用 enforce；profile watermark 仍不可降级，避免一次发布静默改变现有默认行为
- S4e 不宣称 CFP v0.3 conformant、exactly-once 网络交付、密码学 reviewer identity、distributed fencing 或多写者 event merge

## 已定决策

- 新 core 持久包装类型为 `PersistentReviewChain`、`PersistentReviewChainSnapshotV1`、`BoundReviewProposalV1` 与 `PersistentReviewEvent`
- review wire 继续复用 core `RawIngressItem`/`IngressState` 的排序、去重、限制和 ack 语义，但使用独立 `shared::ReviewDoc` 与独立 AuthorityStore ingress state
- ReviewDoc action 固定为 `review.approve|review.reject|review.defer`，payload exact keys 固定为 `review_id|intent_hash|manifest_hash`
- review transport principal 固定由 Harness 绑定为本地 Makepad Host review class；Host `claimed_reviewer` 只进入 hash/诊断
- RuntimeEvent schema、RuntimeProjection reducer 与 AuthorityStore persistence schema 各递增一次；不实现旧 WAL migration
- `AgentDoc.review_views` 使用 latest-64 ordered projection；单 active card 由 Host 从 Pending/Deferred 项选择
- projection apply 失败沿用现有 Harness retry，不回滚 durable commit，也不第二次追加 review/execution event
- expiry clock seam 在 Harness，默认 lifetime 常量为 24 小时；测试注入整数毫秒，不使用 sleep 证明 reducer
- makepad-host 新 `review.rs` 只拥有 wire sequencer/response append 与 view-to-card mapping，不拥有 gate、review reducer、manifest 或 AuthorityStore

## 边界

### 允许修改
- cfp-lite-core/src/lib.rs
- cfp-lite-core/src/review.rs
- cfp-lite-core/src/execution.rs
- cfp-lite-core/src/event.rs
- cfp-lite-core/tests/review_contract.rs
- cfp-lite-core/tests/execution_contract.rs
- cfp-lite-core/tests/runtime_event_contract.rs
- cfp-lite-core/tests/source_discipline.rs
- shared/src/lib.rs
- shared/tests/review_doc_contract.rs
- shared/tests/execution_projection_contract.rs
- shared/tests/authority_head_contract.rs
- shared/tests/ingress_doc_contract.rs
- harness/src/authority_store.rs
- harness/src/capability.rs
- harness/src/ingress.rs
- harness/src/review.rs
- harness/src/main.rs
- harness/tests/integration_smoke.rs
- makepad-host/src/main.rs
- makepad-host/src/app.rs
- makepad-host/src/review.rs
- makepad-host/tests/fork_notify_smoke.rs
- .github/workflows/ci.yml
- specs/cfp-lite-s4d-capability-execution.spec
- specs/cfp-lite-s4e-persistent-review.spec
- docs/superpowers/specs/2026-07-14-cfp-lite-s4e-persistent-review-design.md
- docs/superpowers/plans/2026-07-14-cfp-lite-s4e-persistent-review.md

### 禁止修改
- ./Cargo.lock
- ./**/Cargo.toml
- .pi/extensions/makepad/**
- makepad-host/src/agent_splash.rs
- makepad-host/src/ingress.rs
- 任意 CFP Claim、Commitment、CfpUri 或 AppBundle 实现
- 任意网络/外部副作用 exactly-once 声明

## 验收标准

场景: PersistentReviewChain 完整绑定且可确定性恢复
  测试:
    包: cfp-lite-core
    过滤: test_persistent_review_chain_binding_snapshot_and_replay
  Level: unit
  Targets: PersistentReviewChain opaque reducer and versioned snapshot
  假设 一个完整 GateBinding、authoritative proposal time 与 24 小时 expiry
  当 Propose、Defer、Approve 后做 snapshot round-trip并独立重放两次，再逐字段篡改 binding、hash、manifest、sequence、expiry、active slot
  那么合法链、review ID 与 outcome bytes 两次完全相同，Approved 返回原 GateBinding且只能派生同 source/intent/execution ID 的 ReviewedDispatch
  并且每个篡改返回稳定 code/field、原链逐字节不变且无 unchecked public constructor/Deserialize

场景: review reducer 精确拒绝越权过期与非法转移
  测试:
    包: cfp-lite-core
    过滤: test_persistent_review_transition_matrix_and_expiry
  Level: unit
  Targets: approve reject defer withdraw expire transition matrix
  假设 Pending、Deferred、Approved、Rejected、Withdrawn、Expired review 与边界 observed time
  当表驱动执行每种转移、错误 reviewer scope、intent/manifest hash、review ID、过期时刻和重复终态
  那么只有 Pending/Deferred 的合法边成功且 approve 必须早于 expiry
  并且所有 Err 保持输入 chain bytes 不变且不返回执行 binding

场景: review RuntimeEvent 全序重建且不泄漏 payload
  测试:
    包: cfp-lite-core
    过滤: test_review_runtime_events_rebuild_projection_and_redact_payloads
  Level: unit
  Targets: RuntimeEvent review facts and RuntimeProjection causality
  假设 propose/defer/approve/request 与 propose/reject、withdraw、expire、ignored 的合法父链
  当完整重放并注入孤儿、重复 ID、错误 review binding、Approved 无 request、非 Approved 带 request和原始敏感值
  那么合法 projection/hash 确定且非法 history fail closed
  并且序列化事件不含完整 payload、prompt、Splash、debug params、model output 或 secret

场景: enforce Park 与 review proposal 在一个 frame 原子提交
  测试:
    包: harness
    过滤: test_park_atomically_proposes_review_and_replaces_active_slot
  Level: integration
  Targets: AuthorityStore gate Park and PersistentReviewChain commit
  假设 enforce store 依次收到两个 RequiresConfirmation binding并在各 WAL seam 注入失败
  当提交 gate Park、reopen、retry 并检查完整 generation
  那么每次成功 frame 同时含 capability/review facts、park/review state与 ack，且无 ExecutionRequested
  并且第二个 proposal Withdraw 第一个、移除旧 park、保持一个 active slot，失败候选不产生部分事实

场景: 有效 approve 原子产生唯一 execution request
  测试:
    包: harness
    过滤: test_review_approve_atomically_requests_original_execution_once
  Level: integration
  Targets: review response authority transaction and execution outbox
  假设 一个 durable Pending review 与匹配 Host reviewer response
  当在 WAL seams 重试 approve、重复同 response并用新 response 重复 approve
  那么唯一成功 frame 含 review.approved 与原 binding 的唯一 ExecutionRequested且移除 park
  并且重复 delivery 无新事实，新 terminal response 只有 decision_ignored，ledger/outbox/execution ID 均不重复

场景: reject defer withdraw expire 都不执行
  测试:
    包: harness
    过滤: test_review_non_approve_transitions_and_startup_expiry_never_execute
  Level: integration
  Targets: terminal review transitions and authoritative clock seam
  假设 独立 Pending review、Deferred review 与 restart 时已到期 review
  当提交 Reject、Defer、system Withdraw并在 startup pre-listener seam 扫描 Expire
  那么 Reject/Withdraw/Expire 移除 park，Defer 保留 park与原 expiry
  并且全部路径 ExecutionRequested、executor send 与 Pi frame计数精确为零，expiry commit 早于 listener/Host spawn

场景: review response stream 绑定 principal并持续推进
  测试:
    包: harness
    过滤: test_review_ingress_dedupes_rejects_forgery_and_advances_ack
  Level: integration
  Targets: ReviewDoc adapter, core ingress state and atomic review ack
  假设 同一 Host producer 的乱序、重复、payload 超限、CRDT字段类型损坏但路由身份仍可提取、未知 decision、伪造 claimed reviewer与随后合法 response
  当 review change loop 先订阅再处理 initial snapshot与竞态 change
  那么 principal 只等于 Harness transport binding，非法项脱敏 ack 且不毒化 stream，合法项各处理一次
  并且 contiguous ack 不跨过 gap，duplicate/conflict 不产生第二 review event或 execution

场景: manifest re-gate 使旧 review 永久失效
  测试:
    包: harness
    过滤: test_manifest_regate_withdraws_review_and_rebinds_or_dispatches
  Level: integration
  Targets: pre-listener policy activation with active review
  假设 三个 store 的 active review 在新 manifest 下分别仍 Park、变为 AutoExecutable、变为 Forbidden
  当重启 activate 新 manifest并随后提交旧 approve
  那么旧 review 全部 Withdraw，Park 产生新 review ID，Auto 产生原 stable execution ID，Forbidden 无 review/execution
  并且旧 approve 只形成 ignored outcome且不能恢复旧 manifest 权限语义

场景: ReviewDoc 与 RuntimeDoc 投影严格分离
  测试:
    包: shared
    过滤: test_review_doc_round_trip_and_projection_boundary
  Level: integration
  Targets: autosurgeon ReviewDoc, ReviewAck and bounded ReviewView schema
  假设 含 response/ack 的 ReviewDoc与超过64项 review authority projection
  当 Automerge round-trip、截断投影并审计公开 schema/source
  那么 ReviewDoc 与 IngressDoc/AgentDoc 类型不同，review_views 只保留最新64项稳定脱敏字段
  并且任一 CRDT schema 不含 GateBinding、ReviewChain、AuthorityStore path、ledger/outbox或授权转换 API

场景: Harness 启动使用三个不同文档并恢复 review 投影
  测试:
    包: harness
    过滤: test_review_startup_three_doc_contract_and_projection_rebuild
  Level: integration
  Targets: pre-listener startup, spawn env and projection retry
  假设 AuthorityStore 有 Pending review且三个 fresh samod documents为空
  当执行 background startup seam、伪造/删除 RuntimeDoc review_views并注入 projection write failure
  那么三 doc ID 不同，Host env含 review doc/producer，恢复 projection精确来自 AuthorityStore
  并且投影失败不改变 WAL bytes、不重复事件并经单一 retry恢复

场景: Makepad Host 只渲染 projection 并提交 typed response
  测试:
    包: makepad-host
    过滤: test_s4e_host_review_card_and_response_boundary
  Level: integration
  Targets: Host review module, app card actions and source authority boundary
  假设 Pending/Deferred/terminal ReviewView与三个按钮动作
  当映射 view到 card并 append Approve/Reject/Defer response
  那么 card只显示 action/app/status/expiry/缩短ID且 terminal时按钮隐藏，wire exact action/payload/sequence稳定
  并且 Host source 不含 ReviewChain reducer、manifest、AuthorityStore、execution dispatch或权威 event append

场景: Pi 与 legacy 输入不能伪造 review approval
  测试:
    包: harness
    过滤: test_pi_legacy_and_gate_shaped_inputs_cannot_approve_review
  Level: integration
  Targets: Pi JSON variants, legacy adapter and GateCoordinator
  假设 一个 durable Pending review与 approved 字符串、approve-shaped JSON、review/execution ID伪造字段
  当从 Pi WS、legacy Label、Host普通 IngressDoc和debug入口逐一提交
  那么所有输入都不改变 ReviewChain、park、execution ledger/outbox或 RuntimeDoc effect
  并且只有独立 ReviewDoc 上匹配 Harness-bound reviewer response能进入 review transaction

场景: AuthorityStore review WAL 与 snapshot 损坏时 fail closed
  测试:
    包: harness
    过滤: test_review_authority_recovery_rejects_corrupt_or_legacy_state
  Level: integration
  Targets: AuthorityStore schema, WAL frame and snapshot semantic replay
  假设 合法 review history、S4d legacy store、损坏 snapshot、park/review不一致与伪造 approval-request link
  当逐个 reopen并从 snapshot boundary重放 WAL
  那么合法 history逐字节恢复，其他输入在 listener前返回稳定 UnsupportedVersion或Corrupt错误
  并且没有自动 migration、部分 truncation、projection trust或 Host authority fallback

场景: 真正 Harness 与 Host replica restart 后 pending review 仍只执行一次
  测试:
    包: harness
    过滤: smoke_json_ws_launch_clear_debug_streaming
  Level: e2e
  Targets: sole fixed-port child helper, samod ReviewDoc and durable execution
  假设 enforce Harness产生 Pending review并由一个 samod Host replica观察 card projection
  当依次 kill/restart Host replica、kill/restart Harness、提交匹配 approve并再次重放 response
  那么两次 restart后 review ID/intent/manifest/expiry一致且 approve后只有一个 ExecutionRequested与terminal execution
  并且现有 launch/clear/debug/streaming/crash-reconcile phases仍通过，任一时刻一个Harness child且全部进程/replica回收

场景: S4e authority边界与 CI 门禁被强制
  测试:
    包: makepad-host
    过滤: test_s4e_review_authority_boundary_and_ci_gates
  Level: integration
  Targets: manifests, source graph, environment and CI workflow
  假设 审计 workspace manifests、core/Harness/Host/Pi source、child env与CI命令
  当追踪 review proposal/decision/projection/execution写能力和S1至S4e selectors
  那么 core依赖集合不变，只有Harness写AuthorityStore/RuntimeEvent/ReviewChain，Host只写ReviewDoc且Pi无review decision入口
  并且CI保留既有门禁并新增S4e parse/lint、focused review tests、workspace与唯一 recovery smoke；无CFP v0.3合规声明

## 排除范围

- 不实现 AppBundle、Claim、Commitment、CfpUri、CFP v0.3互操作或七层验证
- 不实现密码学 reviewer identity、签名、远程认证、OS sandbox/ACL或跨设备多写者 ReviewChain
- 不实现人工 ReconcileRequired 的 retry/mark-result UI；S4e确认卡只处理 capability review
- 不把完整 intent payload、prompt、Splash source、模型输出或 token delta写入 review RuntimeEvent
- 不修改 Pi extension、Splash hidden Label 协议或 AgentSplash 渲染内容
- 不迁移 S4d AuthorityStore WAL；版本不匹配明确 fail closed
