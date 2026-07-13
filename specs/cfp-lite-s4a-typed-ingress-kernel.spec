spec: task
name: "CFP-lite S4a Typed Ingress Kernel"
tags: [cfp-lite, typed-ingress, crdt, reducer, event-sink, s4a]
---

## 意图

完成 S4 的第一子阶段：建立可被桌面 Harness 与未来移动 profile 共同复用的
transport-agnostic typed-ingress 内核，以及与它职责分离、可通过 samod 同步的
IngressDoc wire schema。本阶段把输入校验、transport principal 绑定、重复与乱序
语义、ack progression 和 EventSink 交付纪律固定为纯状态机；尚不把 Host、Harness
或 Pi 接到新路径，也不宣称具备持久 AuthorityStore。

## 约束

- `cfp-lite-core` 继续只允许 serde、serde_json 与 blake3 级依赖；不得引入 samod、automerge、autosurgeon、tokio、WebSocket、文件系统、时钟、随机数或 Makepad
- core 必须提供确定性的纯 transition planner；相同初始状态、item 序列与 Principal 必须产生逐字节相同的 next state、outcome 与 accepted batch
- `claimed_actor` 永远只是不可信声明；`AcceptedIngress.principal` 只能来自处理器调用方传入的非空 transport `Principal`
- `producer_id` 也是不可信 wire 字段；内部 stream key 与 ack namespace 必须绑定 `(transport Principal.id, producer_id)`，不同 principal 不得共享 pending、sequence 或 ack cursor
- wire 先无损转换为 core `RawIngressItem`；pure planner 必须在 JSON parse 前检查 raw UTF-8 字节数，再 parse 为 typed payload，并按 canonical JSON 字节数与递归深度校验；不得允许大段空白或重复键在 canonical 后缩小而绕过前置资源上限
- 上限固定为：protocol 必须为 `cfp-lite/0.1`，Principal ID、producer/ingress/request/app ID、claimed_actor.kind 与 claimed_actor.id 各 128 UTF-8 bytes，action 128 ASCII bytes，created_at 64 UTF-8 bytes，raw payload 131072 bytes，canonical payload 65536 bytes，JSON container depth 32
- action 只允许非空 ASCII 字母、数字、`-`、`_` 与由单个 `.` 分隔的非空 segment；不得含 `*`、空 segment、首尾 `.`、空白或非 ASCII 字符
- producer sequence 从 1 开始；每个 producer 的 ack cursor 初值为 0，只能跨过已经终态处理的连续 sequence，不得因先看到更大的乱序 sequence 而跳跃
- 同一 `ingress_id` 全局只允许一个 EventSink accept；同一 producer/sequence 只允许绑定一个 ingress item。完整 item fingerprint 相同的精确重放返回 Duplicate；相同 ingress ID 或相同位置绑定不同 fingerprint 返回 Conflict，二者都不得第二次调用 sink
- gap 闭合时 planner 可一次产生多个有序 outcome 与 accepted batch；accepted batch 顺序必须严格按同一 stream key 的 producer sequence
- S4a 的 processor 与测试 sink 只在内存：测试 sink 的 batch Err 必须零提交，orchestrator 只能在 sink 成功后安装 transition.next_state；该证明不覆盖任意外部 sink、进程崩溃或状态与日志的 durable atomicity
- shared IngressDoc 必须是与 legacy `AgentDoc` 分开的类型；payload 在 wire schema 中保存为 JSON 字符串，转换到 core 后才能成为 `serde_json::Value`
- S4a 不得修改 Host、Harness 或 Pi extension 生产源码，不得消费真实 `SplashAction::Notify`
- 现有 S1、S2a、S3 CI contract gate 必须保留，并新增 S4a parse/lint gate

## 已定决策

- core 新模块名为 `ingress`
- core `RawIngressItem` 包含 `protocol`、`producer_id`、`producer_sequence`、`ingress_id`、`request_id`、`app_id`、`claimed_actor`、`action`、raw `payload_json` 与 `created_at`；它是 planner 的唯一 wire/candidate 输入
- core `IngressItem` 只表示 planner 已完整校验并解析出 typed JSON payload 的值；`AcceptedIngress` 保存该 validated item、调用方绑定的 `Principal` 与由 action/payload 构造的 `ExecutionIntent`
- `IngressStreamKey` 精确包含 `principal_id` 与 `producer_id`；processor 的 pending、position binding 与 ack cursor 都以该 key 分区，global ingress ID binding 同时记录 stream key、sequence 与完整 item fingerprint
- 纯 API 固定为等价于 `plan_ingress(&IngressState, Principal, RawIngressItem) -> Result<IngressTransition, ProtocolError>`；`IngressTransition` 包含 `next_state`、有序 `outcomes` 与有序 `accepted_batch`
- `IngressOutcome` 精确区分 Accepted、Rejected、Buffered、Duplicate、Conflict；每项包含 stream key、producer sequence、ingress ID 与 `ack_cursor_after`，Rejected/Conflict 只额外暴露脱敏 code/field；只有 Accepted 可以进入 accepted batch/EventSink
- 可选 `IngressProcessor<S: EventSink>` 只是内存 orchestrator：调用 pure planner，把完整 accepted batch 交给具有 all-or-nothing 语义的测试 sink，成功后安装 next state；S4c 必须直接把完整 transition 交给 AuthorityStore 原子持久提交，不复用该内存 sink 作为 durable transaction API
- payload depth 定义为 scalar=0，array/object=1+其最深 child；空 array/object depth=1，因此 depth 32 接受、33 拒绝
- 对 producer sequence 大于 next expected 的合法 item先缓存在有序 pending map，返回 Buffered 且 ack 不变；缺口到达后按 sequence 依次 drain
- 无法形成非空且限长 stream key、producer sequence 为 0、或 ingress ID 为空/超限的输入返回调用级 Err 且状态零变化，producer 可用修正后的同 sequence 重试；stream key/sequence/ingress ID 合法但其余字段非法（包括 raw 超限、JSON parse、canonical 大小或 depth 失败）时形成可乱序缓存的 Rejected 终态并占用 global ingress ID 与 producer position，错误只暴露 code/field，不回显敏感 payload
- processor 对 accepted/pending item 可保留 typed 值；对 Rejected item 只保留 ingress ID、位置、完整 item fingerprint 与脱敏错误，不得把无效 payload 原文写入可序列化状态
- 精确重放 Buffered、Rejected 或 Accepted binding 均返回 Duplicate；相同 producer position 不同 fingerprint、相同 ingress ID 不同 stream key/sequence/fingerprint，以及同 item 换 Principal 均返回 Conflict
- EventSink 提供事务式 batch 接口：只有整个 batch 成功才视为有可观察提交；S4a 测试 sink 必须能证明 batch Err 时零条落地
- `IngressDoc` 字段固定为 `schema_version`、`notify_items: Vec<NotifyInboxItem>` 与 `acks: Vec<IngressAck>`；`IngressDoc::default()` 的 schema version 为 1
- `NotifyInboxItem` wire 字段固定为 protocol、producer_id、producer_sequence、ingress_id、request_id、app_id、claimed_actor、action、payload_json、created_at；它只无损转换为 `RawIngressItem`，不得在 shared 先 parse JSON；`IngressAck` 固定为 transport_principal_id、producer_id、through_sequence，ack 是 Harness 输出投影且不能作为授权输入
- S4b 才创建第二个 samod document、捕获 Host action、绑定连接 principal、写 ack/GC 并发送 typed Pi JSON 消息

## 边界

### 允许修改
- cfp-lite-core/src/lib.rs
- cfp-lite-core/src/envelope.rs
- cfp-lite-core/src/ingress.rs
- cfp-lite-core/tests/ingress_contract.rs
- cfp-lite-core/tests/source_discipline.rs
- cfp-lite-core/tests/dependency_discipline.rs
- shared/src/lib.rs
- shared/tests/ingress_doc_contract.rs
- specs/cfp-lite-s4a-typed-ingress-kernel.spec
- docs/cfp-lite-core-split-plan.md
- docs/superpowers/plans/2026-07-13-cfp-lite-s4a-typed-ingress-kernel.md
- .github/workflows/ci.yml

### 禁止修改
- harness/src/**
- makepad-host/src/**
- .pi/**
- makepad-host/Cargo.toml
- ./Cargo.lock
- 任意 AuthorityStore、RuntimeEventLog、execution ledger、dispatcher、ReviewProjection 或持久化实现

## 验收标准

场景: 合法 ingress 绑定 transport principal 并生成 typed intent
  测试:
    包: cfp-lite-core
    过滤: test_ingress_accepts_with_transport_principal
  Level: unit
  Targets: IngressProcessor, AcceptedIngress, EventSink
  假设一个合法 item 声明 claimed_actor 为 forged-admin，调用方传入 Principal transport:makepad-host
  当处理 producer sequence 1
  那么 EventSink 恰好收到一条 AcceptedIngress，principal 精确为 transport:makepad-host
  并且 claimed_actor 仍只保存在原 item 中，不能覆盖 principal
  并且 ExecutionIntent 的 action、payload 与 integrity 校验全部通过，ack cursor 变为 1

场景: ingress 字段与 payload 上限 fail closed
  测试:
    包: cfp-lite-core
    过滤: test_ingress_limits_and_action_grammar
  Level: unit
  Targets: RawIngressItem planning and validated IngressItem construction
  假设为每个 routing ID、action、claimed actor、created_at、raw/canonical payload 与 JSON depth 构造恰好边界值和超一值
  当逐一校验输入
  那么所有边界值被接受；无效 stream key/sequence/ingress ID 返回零状态 Err，其他超限值形成带稳定 ProtocolErrorCode 与 field 的 Rejected terminal
  并且非法 action segment、星号、空白与非 ASCII action 都被拒绝，错误不包含 payload 原文

场景: 重放与位置冲突不重复调用 sink
  测试:
    包: cfp-lite-core
    过滤: test_ingress_duplicate_and_conflict_are_not_redelivered
  Level: unit
  Targets: global ingress deduplication, producer sequence binding
  假设 sequence 1 已成功接纳并 ack
  当精确重放相同 item、在另一 sequence 重用同一 ingress_id、在相同 stream-key/sequence 提交不同 item、以及换 Principal 重放相同 item
  那么分别产生 Duplicate 或 Conflict outcome
  并且 EventSink 总接纳数仍为 1，ack cursor 不回退也不越过未处理 gap

场景: 乱序缓冲只在缺口闭合后连续推进 ack
  测试:
    包: cfp-lite-core
    过滤: test_ingress_out_of_order_ack_progression
  Level: unit
  Targets: pending map, deterministic drain, ack cursor
  假设同一 stream key 依次到达 sequence 3、1、2，其中 2 是可安全记录的 Rejected item
  当逐次处理
  那么 3 首先 Buffered 且 ack=0，1 接纳后 ack=1，2 到达时先产生 Rejected且按 2→3 顺序 drain，最终 ack=3
  并且 sink 只按 sequence 1、3 接纳有效 item，Rejected 不调用 sink且不泄露 payload

场景: pure transition 与内存 sink 失败保持进程内回滚
  测试:
    包: cfp-lite-core
    过滤: test_ingress_sink_failure_is_transactional
  Level: unit
  Targets: pure IngressTransition planner and in-memory IngressProcessor boundary
  假设 pending sequence 2 与 3 已缓存，sequence 1 会闭合缺口并形成多条 Accepted batch，sink 配置为返回 Err
  当处理 sequence 1
  那么 pure planner 先产生完整 next state 与 accepted batch，但 processor 在 sink Err 后返回稳定错误且其 state、pending、seen IDs 与 ack cursor 均与调用前逐字节相同
  并且事务式测试 sink 的已提交 batch 仍为空；改为成功 sink 后重试可按 1、2、3 恰好提交一次
  并且测试不把该结果描述为进程崩溃下的持久原子性

场景: 相同输入重放产生确定性字节
  测试:
    包: cfp-lite-core
    过滤: test_ingress_replay_is_deterministic
  Level: unit
  Targets: serialized ingress state and outcomes
  假设两套空 processor 使用相同 Principal、同一乱序/重复/拒绝序列与相同 sink 结果
  当分别完整重放并序列化状态、outcome 与 sink 接纳值
  那么两边字节完全相同

场景: shared IngressDoc 可稳定 CRDT round trip
  测试:
    包: shared
    过滤: test_ingress_doc_automerge_round_trip_and_core_conversion
  Level: integration
  Targets: shared IngressDoc wire schema, autosurgeon, core conversion
  假设默认 IngressDoc、一个填满 protocol/producer/sequence/ingress/request/app/claimed actor/action/payload/created_at 的 NotifyInboxItem、一个含 transport principal/producer/cursor 的 ack
  当 reconcile 到 Automerge 后 hydrate，并把 wire item 转换为 core IngressItem
  那么 schema version 为 1且所有 wire 字段逐字节保持
  并且 wire 转换得到逐字段相同的 RawIngressItem；planner 把合法 payload 解析为预期 typed JSON，把 raw 超限在 parse 前形成 Rejected，并把非法 JSON 形成 field=payload 的 Rejected terminal且可推进连续 ack
  并且 legacy AgentDoc 的默认 round trip 与字段保持不变

场景: S4a 依赖与纯度纪律被强制
  测试:
    包: cfp-lite-core
    过滤: test_ingress_module_preserves_core_purity
  Level: integration
  Targets: cfp-lite-core Cargo.toml and ingress source graph
  假设递归检查 ingress 可达的 core 模块与 manifest
  当审计依赖、use/path/macro/函数调用
  那么不存在 I/O、网络、线程、时钟、环境、随机、samod、automerge、autosurgeon、tokio 或 Makepad 能力
  并且校验不是仅靠易绕过的源码子串白名单

场景: S4a CI 合同门禁被强制
  测试:
    包: shared
    过滤: test_s4a_ci_contract_gate_is_present
  Level: integration
  Targets: .github/workflows/ci.yml
  假设读取 CI workflow 的独立 run commands
  当检查 agent-spec contract steps
  那么 S1、S2a、S3 parse/lint steps 仍存在
  并且 S4a spec 同时有 parse 与 min-score 0.7 lint gate

## 排除范围

- 不创建第二个 samod document，不修改当前 AgentDoc 运行路径
- 不捕获或消费 Makepad `SplashAction::Notify`
- 不新增 Pi typed JSON 消息或迁移 `ai:init:` / `ai:ask:` adapter
- 不提供进程重启后的去重、fsync、单写者锁、AuthorityStore 或 RuntimeEventLog
- 不调用 capability gate，不执行 action，不创建 review
- 不运行可视化 UI smoke
