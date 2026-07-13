spec: task
name: "CFP-lite S4b Host Ingress Vertical Slice"
tags: [cfp-lite, typed-ingress, makepad-host, samod, pi-extension, s4b]
---

## 意图

完成 S4 的第二子阶段：把 S3 已证明可调用的真实 `agent.notify(action, payload)`
接入独立 IngressDoc，经 Makepad Host 捕获、samod 同步、Harness transport principal
绑定与 S4a planner 去重/ack 后，以 typed JSON WebSocket 消息交给 Pi extension；
Pi 将 typed `agent.ask` / `agent.session.init` 与旧 `ai:ask:` / `ai:init:` 统一到
同一个内部 action handler。legacy AgentDoc/Label 路径继续工作。本阶段仍只有内存
processor/outbound queue，不实现 AuthorityStore、RuntimeEventLog、权威 capability gate
或持久 outbox。

## 约束

- Harness 必须创建两个不同 Automerge document：legacy RuntimeDoc 继续使用 `AgentDoc`，Host ingress 使用 `IngressDoc`；不得把 ingress items 加回 AgentDoc
- `/doc_id` 与 `MAKEPAD_HOST_DOC_ID` 继续表示 legacy RuntimeDoc；新增 ingress doc endpoint/env 必须使用不同名称和不同 document ID
- Harness 每次进程启动生成本次 spawned Host channel 的 UUID token；传给 Host 的 producer ID 与 Harness 内部 `transport_principal_id` 必须由 Harness 生成，Host wire 中的 producer/claimed_actor 均不得覆盖 principal；该 UUID 仅在本次 Harness 进程生命周期内稳定
- samod 0.6.1 不提供 per-change authenticated writer identity；S4b principal 只是由 Harness 为本地 spawned Host 通道分配的 channel-scoped label，不是 bearer secret，不能单独证明写入者；不得声称为远端 peer 身份、ACL 或不可抵赖认证
- Host ready marker 只能在 RuntimeDoc 与 IngressDoc 都已 find/store 后写入；任一 doc 未就绪时 `agent.notify` 不得降级写入 AgentDoc/hidden Label
- Host producer sequence 从 1 单调递增；`ingress_id = "<producer_id>:<sequence>"`，`request_id` 初期与 ingress ID 相同；一次真实 SplashAction 只追加一个 NotifyInboxItem
- Host 仅在 `reconcile_insert` transaction 成功 commit 后递增 producer sequence；doc/list 缺失或插入/commit 失败时 sequence 与 CRDT 均不变，且不得 fallback 到 legacy 路径
- Host 只追加 `notify_items`；`acks` 由 Harness 投影。两端都必须把整个 IngressDoc 视为不可信可覆盖 CRDT 数据，授权只使用 Harness 内部 channel principal
- Harness 使用 S4a `IngressProcessor`；按 `(producer_id, producer_sequence, ingress_id)` 确定性枚举当前 items，相同 binding 重放不得第二次排入 Pi outbound queue
- processor sink 必须先把整个 accepted batch 序列化到内存 queue，成功后才安装 next state；Pi 暂无连接时 queue 保留并在后续连接建立时按序重试。typed outbound 不得通过容量16的 broadcast 投递，而使用每连接 mpsc handoff；只有当前连接 sender 成功接收队首时才 pop，sender 缺失/关闭时保留未发送队首
- 每个成功安装 next state 的 transition 都按 outcomes 中该 stream 最大 `ack_cursor_after` 单调投影 ack；accepted batch 非空时必须先原子排入 outbound queue，Rejected terminal 不生成 typed outbound 但仍可推进 ack。Buffered/Duplicate/Conflict 不得使 cursor 越过 processor state；ack 表示“已归约且 accepted 已进入 Harness 内存 outbound”，不表示 Pi 已收到或执行。key 精确为 `(transport_principal_id, producer_id)`；GC 保留每个 stream 最近 32 个已 ack item及全部未 ack item，不能删除 gap 后的未来 item
- Host append 与 Harness ack/GC 必须只修改各自所有字段并通过 CRDT transaction 合并；禁止 hydrate→改本地 struct→reconcile 整个 IngressDoc 造成 stale `notify_items` 或 `acks` 覆盖
- S4b outbound queue、IngressState、CRDT docs 均为 Harness 进程内状态；不得把它描述成 restart-safe、fsync、durable outbox 或权威日志
- Harness→Pi typed message名固定为 `interaction.proposed`，必须显式携带 `protocol="cfp-lite/0.1"`、`event_id=ingress_id`、`request_id`、`parent_event_id=null`、`app_id`、`claimed_actor`、`action`、typed `payload`、`created_at`、`producer_id`、`producer_sequence`、Harness 绑定的 `transport_principal_id` 与 `intent_hash`；不得另发有歧义的第二个 ingress ID 字段
- typed message `intent_hash` 必须逐字节等于 `AcceptedIngress::intent().intent_hash()`，即 S1 canonical action/payload hash 的64字符小写十六进制值
- Pi 只自动路由 `agent.ask` payload `{message:string}` 与 `agent.session.init` payload `{system_prompt:string}`；unknown action 或缺失/额外错误类型必须 fail closed，不得退回字符串前缀猜测
- legacy `user_response` 中的 `ai:ask:<message>` 与 `ai:init:<prompt>` 由纯 adapter 映射到相同 typed action handler；旧 `__pi_response`/`__pi_data` 不删除
- TypeScript source、types、纯 normalizer 测试必须更新；ignored `dist/` 必须在本地 `tsc` 构建验证生成，但不得提交 ignored artifacts
- 必须原地扩展现有唯一 fixed-port headless Harness smoke；不得新增第二个启动 Harness、占用 2341/2342 的测试
- 不运行可视化 Makepad UI smoke；现有 S3 无窗口真实 VM action receiver 证据必须与 Host mapper 组合验证
- 现有 S1/S2a/S3/S4a CI gates 与 workspace/Node tests 必须保留，并新增 S4b parse/lint 与 typed-ingress Node test gate

## 已定决策

- 新 env/HTTP 名称为 `MAKEPAD_HOST_INGRESS_DOC_ID` 与 `/ingress_doc_id`
- Harness 生成 `host_channel_id = UUID v4`；Host producer ID 为 `makepad-host:<uuid>`，内部 principal 为 `transport:makepad-host:<uuid>`
- makepad-host 新增纯 mapper/sequencer 模块；它接受 `SplashAction::Notify`、当前 app ID、producer ID、sequence 与注入的 created_at，输出 `NotifyInboxItem`
- 顶层 `MakepadHostApp` 实现 `MatchEvent::handle_actions`，并在 `AppMain::handle_event` 调用标准 `self.match_event(cx, event)`；handler 从真实 `Actions` cast `SplashAction` 后调用 mapper。不得在 `AgentSplash` 捕获以免 nested runsplash 重复上报；非 Notify/None action 不写 ingress
- `MakepadHostApp::handle_actions` 必须委托给真实 VM 测试同样调用的 production action-consumer；测试必须静态确认 `AppMain::handle_event` 调用 `self.match_event(cx, event)`，并确认 `AgentSplash` 不含第二个 `SplashAction::Notify` 捕获
- Host writer 取得 `notify_items` list object 后用 `autosurgeon::reconcile_insert` 只插入一个新元素，不 reconcile 整个 IngressDoc 或旧 items；Harness ack 用 field-level reconcile，GC 只删除已选中的旧 list 元素
- Host `created_at` 固定为 Unix epoch milliseconds 的十进制字符串且不参与顺序；测试注入固定值。业务顺序只用 producer sequence 与 Harness ack
- Harness 新增 ingress runtime 模块，拥有 `IngressProcessor<QueuedPiSink>`、typed WS DTO、ack/GC 与 outbound flush；legacy bridge logic 保持原语义
- `QueuedPiSink` 的 batch commit 先构造完整 `Vec<String>` 再一次 extend queue；serialization Err 时零追加且 processor state 不安装
- outbound flush 只向当前 Pi WebSocket forwarding task 的 per-connection mpsc sender 交接；sender 接收成功后 pop，未连接或 sender 关闭时保留队首。测试批次必须大于旧 broadcast 容量16并证明无 lag 丢失；S4b 只承诺进程存活期间 late Pi connection 可收到
- ack retention 常量固定为 32；GC 按 principal/producer 对应 cursor 处理 wire items，不依赖 CRDT list 顺序
- `acks` 整字段 reconcile 仅因 Harness 是其唯一 legitimate writer 才允许；任意 peer 提供的 ack 都是不可信投影，可被 Harness 计算值覆盖且绝不参与授权
- Pi 新增纯 `typed-ingress.ts`：`normalizeHarnessAutoAction`/等价 API 返回 `{appId, action, payload, source}` 或结构化拒绝；typed source 只从 `event_id` 与 `transport_principal_id` 构造，legacy source 标记为 legacy，background-agent 只消费 normalized action
- typed `agent.ask` 使用 payload.message；typed `agent.session.init` 使用 payload.system_prompt；legacy adapter 产生完全相同结构
- extension package scripts 固定包含 `typecheck`、`build`、`test:typed` 及三个按 test-name-pattern 过滤的 S4b scripts；CI 在任何会调用 wrapper 的 Cargo test 前用 `npm install --ignore-scripts --no-package-lock` 安装依赖，再依次 typecheck、build、typed test、清理 ignored dist
- headless smoke 继续使用单一 Harness child、单一 JSON WS、单一 samod repo connection，并同时 find RuntimeDoc 与 IngressDoc
- S4c 才把 IngressState、outbound queue、ack、authority append 放入同一 durable commit；S4d 才在 typed action 后调用 capability gate

## 边界

### 允许修改
- harness/src/main.rs
- harness/src/ingress.rs
- harness/tests/integration_smoke.rs
- makepad-host/src/main.rs
- makepad-host/src/app.rs
- makepad-host/src/ingress.rs
- makepad-host/tests/fork_notify_smoke.rs
- .pi/extensions/makepad/background-agent.ts
- .pi/extensions/makepad/types.ts
- .pi/extensions/makepad/typed-ingress.ts
- .pi/extensions/makepad/tests/typed-ingress.test.ts
- .pi/extensions/makepad/package.json
- .github/workflows/ci.yml
- specs/cfp-lite-s4b-host-ingress-vertical.spec
- docs/superpowers/plans/2026-07-13-cfp-lite-s4b-host-ingress-vertical.md

### 禁止修改
- cfp-lite-core/src/**
- shared/src/**
- makepad-host/Cargo.toml
- harness/Cargo.toml
- ./Cargo.lock
- .pi/extensions/makepad/dist/**
- 任意 AuthorityStore、RuntimeEventLog、execution ledger、capability dispatcher、ReviewProjection 或持久化实现

## 验收标准

场景: 真实 Host VM notify 映射为精确 wire item
  测试:
    包: makepad-host
    过滤: test_agent_notify_maps_to_ingress_item
  Level: integration
  Targets: real Script VM action receiver and makepad-host ingress mapper
  假设 pinned fork VM 执行 `agent.notify("agent.ask", {message:"hello"})` 并产生真实 SplashAction::Notify
  当 producer 为 makepad-host:fixed、当前 app 为 app:chat、sequence=1、created_at 为固定值时交给 Host mapper
  那么恰好生成一个 NotifyInboxItem，完整 wire 字段、raw payload、`ingress_id/request_id=makepad-host:fixed:1` 均精确
  并且第二个 notify 使用 sequence=2，None/非 Notify 不追加；doc/list 缺失或插入失败时 sequence 与 CRDT 均不变，下一次成功仍使用原 sequence
  并且 production action-consumer、顶层 MatchEvent wiring 与无 AgentSplash 重复捕获的静态断言通过，reconcile/hydrate IngressDoc 后字节保持

场景: Harness 创建并公布两个不同 CRDT documents
  测试:
    包: harness
    过滤: smoke_json_ws_launch_clear_debug_streaming
  Level: integration
  Targets: Harness startup contract, /doc_id, /ingress_doc_id, Host env construction
  假设启动唯一 HARNESS_HEADLESS=1 Harness
  当查询两个 HTTP endpoints 并通过同一 samod connection find documents
  那么两个 ID 非空且不同，前者 hydrate 为 AgentDoc、后者 hydrate 为 schema_version=1 的 IngressDoc
  并且 headless 不启动 Host，legacy RuntimeDoc 行为不变

场景: 非 headless Host spawn 配置由纯 helper 完整构造
  测试:
    包: harness
    过滤: test_makepad_host_spawn_contract
  Level: unit
  Targets: Harness makepad-host command/env construction without binding fixed ports
  假设 RuntimeDoc ID、IngressDoc ID、producer ID、WS URL 与 ready marker 为固定输入
  当调用 production spawn configuration helper 而不启动 child
  那么 command env 精确同时包含 `MAKEPAD_HOST_DOC_ID`、`MAKEPAD_HOST_INGRESS_DOC_ID`、`MAKEPAD_HOST_PRODUCER_ID`、WS URL 与 ready marker
  并且两个 doc ID 不同，producer ID 与 Harness 内部 principal 均由同一 host_channel_id 确定生成，helper 不读取 claimed_actor

场景: typed ingress 经 Harness 去重绑定并发送 Pi
  测试:
    包: harness
    过滤: smoke_json_ws_launch_clear_debug_streaming
  Level: e2e
  Targets: sole fixed-port JSON WS 2341 + samod 2342 smoke, IngressProcessor, typed WS message
  假设唯一 headless Harness、一个 Pi JSON WS 与同时同步两个 docs 的 samod replica
  当 replica 写入 sequence 1 的 agent.ask item，claimed_actor 声明 forged-admin，并精确重放同一 item
  那么 Pi 恰好收到一次 `interaction.proposed`，`event_id` 等于 ingress ID、`parent_event_id` 为 null、payload 为 typed JSON，transport_principal_id 为 Harness host channel且不等于 forged actor
  并且 intent_hash 逐字节等于该 accepted ingress 的 canonical intent hash且匹配64字符小写十六进制
  并且 IngressDoc ack 精确推进到1，duplicate 不产生第二条 outbound message，legacy launch/debug/streaming/clear 断言继续全部通过

场景: ack progression 与 GC 保留窗口确定
  测试:
    包: harness
    过滤: test_ingress_ack_projection_and_gc
  Level: unit
  Targets: ingress ack upsert and retention reducer
  假设两个 principal/producer streams 含已 ack、未来 gap 与未 ack items，且一条 stream 包含 accepted→rejected→accepted 的连续 terminals
  当投影单调 cursor 并执行 retention=32 的 GC
  那么每个 stream 的 ack 独立且不回退，只删除 cursor 之前超出最近32窗口的 item
  并且 rejected 不进入 outbound 但 ack 越过它到达最终 terminal cursor；gap 后未来 item、其他 stream item、最后32个已 ack item全部保留，输入列表顺序不影响结果

场景: Host append 与 Harness ack/GC 并发合并不覆盖字段
  测试:
    包: harness
    过滤: test_ingress_doc_concurrent_append_and_ack_merge
  Level: integration
  Targets: Automerge concurrent field ownership, Host append transaction, Harness ack/GC transaction
  假设同一 IngressDoc 的两个 replicas 从共同 head 分叉，Host replica 追加下一条 notify，Harness replica 同时 upsert ack 并删除 retention 窗口外旧 item
  当交换并合并两端 changes 后 hydrate 最终 IngressDoc
  那么新 notify、Harness ack 与应保留 item 全部存在，只有应 GC 的旧 item 被删除
  并且两个提交都不通过 stale full-document reconcile 覆盖另一端拥有的字段，交换/合并次序不改变规范化结果

场景: Pi late connection 不丢内存 outbound
  测试:
    包: harness
    过滤: test_typed_outbound_queue_retries_without_receiver
  Level: unit
  Targets: QueuedPiSink batch commit and broadcast flush
  假设大于16条的 accepted batch 在没有 Pi connection sender 时进入 queue
  当第一次 flush 无 sender，随后建立 per-connection mpsc sender 并再次 flush，再关闭 sender后追加一个队首
  那么第一次不 pop，第二次按 producer sequence 收到全部精确 `interaction.proposed`且无 lag丢失、queue为空，关闭后的 flush 保留未发送队首
  并且 serialization/batch Err 时 queue 与 processor state 都保持不变，不宣称 restart-safe

场景: Pi typed 与 legacy 输入归一到相同 action
  测试:
    包: makepad-host
    过滤: test_typed_ingress_normalizer_contract
  Level: integration
  Targets: typed-ingress.ts, background-agent message routing
  假设 `interaction.proposed` agent.ask/session.init 消息与等价 ai:ask:/ai:init: legacy user_response
  当纯 normalizer 与 route callback 分别处理
  那么 typed 与 legacy 各自产生逐字节相同的 normalized appId/action/payload，typed source 的 principal 只等于 transport_principal_id，callback 恰好一次
  并且 claimed_actor 伪造不能改变 typed source principal

场景: 非法 typed Pi 输入 fail closed 且无业务副作用
  测试:
    包: makepad-host
    过滤: test_typed_ingress_rejection_contract
  Level: unit
  Targets: typed-ingress.ts validation and route callback refusal path
  假设 unknown action、错误 type/protocol、非对象或带额外字段的 payload、缺失/非字符串 message/system_prompt 与 forged claimed_actor 样本
  并且 `event_id`、`request_id`、`app_id`、`producer_id`、`producer_sequence`、`created_at`、`transport_principal_id`、`intent_hash` 每个 mandatory field 各有缺失或错误类型样本
  并且 `parent_event_id` 有缺失、非 null 与错误类型样本，`claimed_actor` 有 null、合法 forged actor 与 malformed shape 样本
  当对每个无效样本逐一调用纯 normalizer 与 route callback，并分别纯归一化 claimed_actor=null 与合法 forged actor 消息
  那么全部无效样本返回包含稳定 code/field 的结构化拒绝；parent 样本精确返回 field=`parent_event_id`，无效样本 callback 调用次数保持0
  并且两个合法 actor 样本均可归一化，forged actor 的 source principal 仍只等于 transport_principal_id；整个测试不创建 session、不发 prompt、不调用网络模型

场景: TypeScript source 可构建且 dist 不入库
  测试:
    包: makepad-host
    过滤: test_typed_ingress_source_build_contract
  Level: integration
  Targets: TypeScript source imports, tsc output, git ignore discipline
  假设使用 `npm install --ignore-scripts --no-package-lock` 安装现有 extension dependencies并清理 ignored dist
  当运行 TypeScript noEmit/build 与 typed-ingress Node tests
  那么 source/types/background-agent 编译通过，生成 dist 包含等价 typed route
  并且 git tracked/status 不包含 dist、node_modules 或 package-lock，测试不依赖网络模型调用

场景: S4b CI 合同与回归门禁被强制
  测试:
    包: makepad-host
    过滤: test_s4b_ci_contract_gate_is_present
  Level: integration
  Targets: .github/workflows/ci.yml
  假设读取 CI workflow 的独立 run commands
  当检查 workspace、Node 与 agent-spec steps
  那么 S1、S2a、S3、S4a gates 全部保留，typed-ingress Node test存在
  并且 S4b spec 同时有 parse 与 min-score 0.7 lint gate

## 排除范围

- 不把 legacy Pi→Harness launch/debug/streaming/clear 改成 typed ingress
- 不删除 hidden Label 或 legacy ai:* adapter
- 不认证任意 samod peer，不宣称 IngressDoc 有 ACL/append-only 安全
- 不持久化 IngressState、ack、outbound queue 或 CRDT docs，不做 Harness restart recovery
- 不执行 capability gate、action dispatcher、ReviewChain 或外部副作用
- 不创建第二个 fixed-port Harness test，不运行可视化 UI
