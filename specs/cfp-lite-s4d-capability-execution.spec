spec: task
name: "CFP-lite S4d Authoritative Gate and Execution Ledger"
tags: [cfp-lite, capability-gate, execution-ledger, recovery, shadow, enforce, s4d]
---

## 意图

完成 S4 的第四子阶段：把 Host typed ingress、Pi JSON WebSocket、legacy AI
前缀与 debug action 统一送入 Harness 权威 capability gate，并把实际执行提升为
AuthorityStore 中可恢复的 execution ledger/outbox。S4d 默认 shadow 以保持现有
行为，但交付完整可测的 enforce；持久 ReviewChain 与 approve 入口仍留给 S4e。

## 约束

- 所有可执行输入必须先由 Harness adapter 构造完整性可校验的 ExecutionIntent，并由 transport 绑定 Principal 与 app Scope；Host/Pi/RuntimeDoc/claimed_actor/JSON 字段不得自报授权 principal、permission、manifest hash、profile、execution ID 或 retry class
- 唯一执行入口为 GateCoordinator；Host typed `agent.ask`/`agent.session.init`、legacy Label `ai:ask:`/`ai:init:`、Pi `launch`/`clear`/`get_doc`/`debug`/`send_pi_response`/`send_streaming_end`/`exit` 都不得直接调用 RuntimeDoc mutation、Pi forwarding 或 effect executor
- `send_streaming_delta` 是唯一显式瞬态例外：必须绑定已存在的 source event/request 与 app、每条 delta UTF-8 不超过65536 bytes、终态后拒绝迟到 delta；它不创建独立 ExecutionIntent、RuntimeEvent 或 execution ledger entry
- `A2APP_CFP_PROFILE` 只接受精确小写 `observe`、`shadow`、`enforce`；未设置时固定为 `shadow`，其他值在 AuthorityStore 打开后、samod repo/端口/Host spawn 前 fail closed
- `observe` 只计算有界诊断并走兼容 executor，不写 capability/execution 权威事实；`shadow` 写真实 gate 决策与 `enforced=false`/`compatibility_override` 后经同一 durable ledger/outbox 保持旧行为；`enforce` 仅允许 ReadOnly/AutoExecutable 产生 ExecutionRequested
- AuthorityStore 一旦成功提交 enforce activation，必须持久保存不可逆 profile watermark；以后以 observe/shadow 打开同一 store 必须在开放端口前拒绝，删除/伪造 RuntimeDoc 值或环境降级不得清除 watermark
- capability manifest 固定为随 Harness 编译的 checked-in JSON bytes；运行时文件、Host/Pi/CRDT/AppBundle override 一律禁止。启动必须验证 schema、closed-world registry、action metadata 与固定 content hash，失败时不得开放端口
- built-in action metadata 必须同时固定 permission、精确 payload schema/上限、允许的 transport principal class/app scope、executor kind 与 RetryClass；manifest hash 覆盖这些字段，不能只哈希 permission 表
- 初始权限至少固定：runtime.get_doc 与 host.debug.widget_dump/widget_snapshot/widget_query 为 ReadOnly；app.launch/app.clear/agent.response.deliver/agent.response.completed/harness.exit 为 AutoExecutable；agent.ask/agent.session.init/host.debug.click/host.debug.type_text 为 RequiresConfirmation；显式危险文件系统/进程控制 action 为 Forbidden；registry 外 action 为 UnknownAction
- app_id/action/ID 继续受 core 既有限制；Splash body、Pi response/final text 各不超过1048576 UTF-8 bytes，debug params不超过65536 bytes。agent.ask/session.init typed payload继续受S4a canonical payload 65536-byte与JSON depth 32限制；超限/额外字段/错误类型在 authority commit 前拒绝且不得回显原值
- core execution/gate persistence 类型必须 opaque 或经 versioned snapshot restore 完整校验；不得给 ExecutionIntent、GateBinding、ExecutionLedger 或 ExecutionOutbox 增加 unchecked public Deserialize/constructor
- stable execution_id 必须由 source event ID与canonical intent hash确定性计算，不包含时钟、随机、writer epoch或manifest hash；同一source重新gate或重放不得得到第二个execution ID，不同source即使payload相同也不得合并
- RuntimeEvent 增加版本化 command/capability/execution fact；持久事件只含稳定 identity、action、intent/payload hash、principal/scope、manifest hash、profile/permission/decision、retry class与脱敏result/error ref，不含完整payload、prompt、Splash body、模型输出、debug params、secret或错误栈
- accepted Host ingress 终态 reduction、InteractionProposed、capability decision、durable ack与park或ExecutionRequested/ledger/outbox必须在同一个WAL frame；S4c 的无条件 Pi delivery enqueue 必须移除。Buffered 仅持久next state，Rejected不gate，Duplicate/Conflict/unbindable不得新增gate/execution事实
- accepted Host ingress若core可绑定但capability schema/scope/principal校验失败，必须在同一WAL frame持久化脱敏InteractionRejected与ack并继续处理后续有序项；不得因一个RejectBeforeAuthority反复重试或毒化producer stream
- Pi/legacy command source fact、capability decision与park或ExecutionRequested也必须先durable commit再产生任何RuntimeDoc mutation、Pi frame或进程控制；CRDT/WS投影失败不能回滚已提交事实
- enforce 下 Park 必须持久保存完整已验证 GateBinding、原 manifest hash 与 source order，但不得产生 execution ledger/outbox/Pi delivery；Refuse 只保存脱敏 code/field/action hash facts且不得产生 effect
- manifest hash变化时，Harness必须在开放端口前按source order重新gate全部parked bindings：仍Park原子替换binding，Dispatch用原stable execution_id创建唯一request，Refuse移除park且不执行；terminal execution不得重新gate
- execution ledger状态固定为 Requested → DispatchStarted → ResultObserved | Failed | ReconcileRequired；非法回退、重复terminal、binding/hash不匹配、未知execution ID必须fail closed且原state/WAL bytes不变
- durable execution outbox必须携带恢复所需的versioned validated intent snapshot、principal/scope、manifest/gate binding、executor kind与retry class；这属于待执行payload而非RuntimeEvent，S4d不得宣称WAL历史已secure-erased或payload-free
- dispatcher一次只允许FIFO队首ephemeral in-flight；必须先durable提交DispatchStarted再调用executor，只有真实executor completion才能提交ResultObserved/Failed并移除outbox，mpsc enqueue/任务spawn/CRDT write计划均不算completion
- ReplaySafe executor重启可用相同execution_id自动重试，目标必须接受idempotency key或操作本身为确定性set/query；同一completion最多一个ResultObserved
- AmbiguousExternalEffect在发现durable DispatchStarted但没有terminal result时必须转为ReconcileRequired并停止自动投递；投影明确“effect可能已经发生”，不得宣称exactly-once/effectively-once或自动重试
- shadow 对Park/Refuse的兼容执行必须仍使用execution ledger/outbox并在事件标记override；observe/shadow的名称、日志与文档不得冒充enforce安全边界
- shadow/observe compatibility dispatch必须按GateBinding executor kind路由，不能按action前缀抢占；Pi extension拒绝不支持或payload无效的typed PiAgent action时只回传精确关联、脱敏的PiActionRejected终态，Harness仅对PiAgent waiter接受该终态且必须在任何RuntimeDoc mutation前提交Failed并推进FIFO
- RuntimeDoc只新增最多64项的可覆盖 GateExecutionView 投影，字段限source/execution ID、action、effective decision/state、manifest hash、retry class与脱敏code/result ref；不得携带完整intent/payload、parked binding、outbox、ledger写凭证或authority path
- 每次durable capability/execution commit后才可广播对应gate_status/execution_status；真实Host Park/Refuse与Requested→DispatchStarted→terminal都必须可见。Pi连接建立时从AuthorityStore最新64项投影重放当前态，确保listener前的ReconcileRequired与断线期间terminal可观察；广播只遍历有序日志新增尾部
- Pi extension 对非delta可执行消息生成可选stable command_id并在本地重发同一对象时复用；Harness兼容缺少command_id的旧消息但只承诺该连接内身份。typed agent execution的source_event_id必须随delta/final/error回传用于ledger correlation
- `A2APP_AUTHORITY_FAILPOINT` 新execution seam只在 `HARNESS_HEADLESS=1` 生效；Host child必须移除profile、authority failpoint与测试effect env，不得让Host/Pi选择gate或触发crash
- 真正kill/restart仍原地扩展唯一fixed-port `smoke_json_ws_launch_clear_debug_streaming`；任一时刻最多一个Harness child，所有child无条件kill/wait/reap，不新增第二个tokio fixed-port test或第二处child-spawn helper
- S4d不修改Makepad Host生产源码、不运行可视UI、不接受任何approve/reject/defer/withdraw/expire字符串或对象；直接发送execution-shaped、gate-decision或“approved”WS/CRDT值不得创建ExecutionRequested
- core保持零I/O、零samod、零tokio、零时钟、零随机；直接normal dependencies仍精确为serde、serde_json、blake3

## 已定决策

- 新core模块为 `cfp-lite-core/src/execution.rs`；定义 `ExecutionIntentSnapshotV1`、`GateBindingV1`、`RetryClass`、validated `ExecutionLedgerEntry`/`ExecutionOutboxItem`、stable ID helper与纯execution reducer
- Harness新模块为 `harness/src/capability.rs` 与 `harness/src/execution.rs`；前者唯一拥有manifest/profile/adapters/GateCoordinator，后者唯一拥有executor registry、FIFO/in-flight/completion与recovery policy
- built-in manifest路径固定为 `harness/capability-manifest-v1.json`，`include_str!`读取；manifest_version固定 `harness-capabilities/1`，hash使用core canonical JSON+BLAKE3小写64hex
- Pi transport principal固定绑定本地loopback adapter class而非消息字段；Host typed principal继续使用S4b/S4c host channel identity；legacy RuntimeDoc前缀使用低信任 `transport:legacy-runtime-doc`，不宣称用户身份或OS认证
- 无app字段的`runtime.get_doc`固定Scope为`runtime`，`harness.exit`固定Scope为`harness`；其他命令使用已验证app_id。旧Pi消息缺command_id时source ID精确为`pi:<connection_epoch>:<sequence>`且只承诺连接内稳定
- source fact与派生event ID使用domain-separated canonical BLAKE3；execution_id固定为 `execution:` + BLAKE3(`cfp-lite/execution-id/v1`, source_event_id, intent_hash)，manifest re-gate不改变它
- GateDecision persistence区分policy decision与effective decision；shadow的Park/Refuse对应policy decision保持原值、effective decision为CompatibilityDispatch且 `enforced=false`
- `agent.ask`/`agent.session.init`与interactive debug为AmbiguousExternalEffect；RuntimeDoc set/query、launch/clear/response投影为ReplaySafe。harness.exit使用commit-before-control的ReplaySafe control executor并不得在restart重复退出
- S4d park collection不是ReviewChain；只服务enforce阻断与manifest re-gate，S4e用权威RuntimeEvents迁移/扩展为持久ReviewChain
- 新 Harness→Pi `gate_status`/`execution_status` 消息只含稳定ID与脱敏状态；旧Pi忽略未知消息仍可运行，更新后的types/normalizer对字段做exact-key验证
- failpoint至少覆盖after_execution_requested、after_dispatch_started与after_effect_before_result；真实smoke使用ReplaySafe app.clear和shadow agent.ask WebSocket effect分别证明自动重试与ReconcileRequired
- Pi connection epoch必须checked increment；耗尽时拒绝新sender且不得回绕复用source identity
- `RUNTIME_REDUCER_VERSION` 与Authority schema/reducer version按不兼容持久模型变更递增；旧S4c store必须明确fail closed而非误读，自动migration/dual-version WAL不属于S4d

## 边界

### 允许修改
- cfp-lite-core/src/lib.rs
- cfp-lite-core/src/intent.rs
- cfp-lite-core/src/manifest.rs
- cfp-lite-core/src/gate.rs
- cfp-lite-core/src/event.rs
- cfp-lite-core/src/execution.rs
- cfp-lite-core/tests/intent_contract.rs
- cfp-lite-core/tests/manifest_contract.rs
- cfp-lite-core/tests/gate_contract.rs
- cfp-lite-core/tests/runtime_event_contract.rs
- cfp-lite-core/tests/execution_contract.rs
- cfp-lite-core/tests/source_discipline.rs
- cfp-lite-core/tests/dependency_discipline.rs
- harness/capability-manifest-v1.json
- harness/src/main.rs
- harness/src/ingress.rs
- harness/src/authority_store.rs
- harness/src/capability.rs
- harness/src/execution.rs
- harness/tests/integration_smoke.rs
- shared/src/lib.rs
- shared/tests/authority_head_contract.rs
- shared/tests/ingress_doc_contract.rs
- shared/tests/execution_projection_contract.rs
- makepad-host/tests/fork_notify_smoke.rs
- .pi/extensions/makepad/doc-bridge.ts
- .pi/extensions/makepad/types.ts
- .pi/extensions/makepad/typed-ingress.ts
- .pi/extensions/makepad/background-agent.ts
- .pi/extensions/makepad/tests/typed-ingress.test.ts
- .pi/extensions/makepad/tests/capability-execution.test.ts
- .pi/extensions/makepad/package.json
- .github/workflows/ci.yml
- specs/cfp-lite-s4d-capability-execution.spec
- docs/superpowers/specs/2026-07-13-cfp-lite-s4d-capability-execution-design.md
- docs/superpowers/plans/2026-07-13-cfp-lite-s4d-capability-execution.md

### 禁止修改
- ./Cargo.lock
- ./**/Cargo.toml
- makepad-host/src/**
- .pi/extensions/makepad/tools.ts
- .pi/extensions/makepad/index.ts
- shared/Cargo.toml
- 任意持久ReviewChain、ReviewProjection或review decision入口
- 任意CFP Claim、Commitment、CfpUri或AppBundle实现

## 验收标准

场景: execution binding snapshot与stable identity严格校验
  测试:
    包: cfp-lite-core
    过滤: test_execution_binding_snapshot_and_stable_identity
  Level: unit
  Targets: execution.rs validated constructors, snapshots and deterministic IDs
  假设两个相同source/intent的完整GateBinding与一个不同source但相同payload的binding
  当构造execution ID、snapshot round-trip并逐项篡改schema、source、intent/payload hash、principal、scope、manifest、permission、retry class或payload
  那么相同binding得到同一`execution:` ID且不同source得到不同ID，合法snapshot恢复逐字节相同
  并且每个篡改返回稳定code/field且不构造ledger/outbox；公开API不存在unchecked deserialize/constructor

场景: execution reducer状态机事务性且终态封闭
  测试:
    包: cfp-lite-core
    过滤: test_execution_reducer_is_transactional_and_fail_closed
  Level: unit
  Targets: Requested to terminal execution reducer and outbox invariants
  假设ReplaySafe与AmbiguousExternalEffect各有一个Requested ledger/outbox
  当表驱动执行所有合法边、非法回退、重复terminal、错误execution/source/intent hash与未知ID
  那么合法路径精确为Requested→DispatchStarted→ResultObserved|Failed|ReconcileRequired且outbox移除时机固定
  并且所有非法路径返回稳定错误、输入ledger/outbox逐字节不变且无outcome

场景: capability与execution事件全序重建且不泄漏payload
  测试:
    包: cfp-lite-core
    过滤: test_capability_execution_events_rebuild_projection_and_redact_payloads
  Level: unit
  Targets: RuntimeEvent capability/execution bodies and RuntimeProjection reducer
  假设含shadow override、enforce Park/Refuse、execution request/start/result/reconcile的合法父链
  当完整replay两次并审计canonical bytes，再注入事件ID重复、parent前向、execution binding错配与非法状态边
  那么两次projection/hash逐字节相同且非法history逐项fail closed
  并且RuntimeEvent bytes不含完整prompt、Splash body、debug params、模型输出、secret或待执行payload

场景: built-in manifest与profile启动合同严格
  测试:
    包: harness
    过滤: test_builtin_capability_manifest_and_profile_contract
  Level: integration
  Targets: capability-manifest-v1.json, profile parsing and pre-listener activation
  假设读取checked-in manifest与全部action metadata并模拟缺省、三个合法profile、大小写/空白/未知profile和损坏manifest
  当构造Harness启动配置
  那么缺省精确为shadow，合法值逐字节保留，manifest version/hash/action权限/schema/principal scope/retry class等于已定集合
  并且非法profile/manifest在repo/listener/Host spawn前返回稳定错误且不创建gate/execution effect

场景: Host Pi legacy debug入口共享唯一GateCoordinator
  测试:
    包: harness
    过滤: test_command_adapters_share_one_gate_coordinator
  Level: integration
  Targets: production source graph and every executable adapter
  假设递归枚举PiToHarnessMsg variants、Host terminal ingress、legacy AI前缀与debug commands
  当追踪每个variant到RuntimeDoc mutation、PiForwardItem、process control和executor调用
  那么已定所有执行/query入口均先产生CommandIntent并调用同一GateCoordinator，principal只来自对应transport adapter
  并且唯一例外delta必须有source correlation/65536-byte/terminal checks；源码不存在direct mutation/forward/dispatch旁路或接受execution/gate/approved输入的variant

场景: Host gated ingress在一个frame原子提交并保持shadow兼容
  测试:
    包: harness
    过滤: test_gated_ingress_commit_is_atomic_and_shadow_compatible
  Level: integration
  Targets: S4a transition plus gate plus AuthorityStore transaction
  假设accepted sequence1、buffered3、Rejected2与agent.ask/unknown/auto actions在shadow profile
  当提交并在encode、prepare sync、marker sync注入失败后reopen/retry
  那么每个terminal accepted的interaction、policy/effective decision、ack、唯一execution request/ledger/outbox位于同一generation frame，Rejected只推进ack
  并且agent.ask与unknown保留S4b精确Pi body但标记compatibility override；无条件Pi enqueue消失，duplicate/conflict/replay不新增gate/execution

场景: enforce四种权限与未知action不可旁路
  测试:
    包: harness
    过滤: test_enforce_permissions_cannot_dispatch_parked_or_refused_actions
  Level: integration
  Targets: GateCoordinator enforce decisions and executor reachability
  假设分别从Host、Pi、legacy RuntimeDoc与直接伪造WS提交ReadOnly、AutoExecutable、RequiresConfirmation、Forbidden、unknown与错误scope/payload
  当使用enforce运行完整adapter与authority commit
  那么ReadOnly只到query executor、Auto只到durable effect outbox、RequiresConfirmation只到park、Forbidden/unknown/invalid只到脱敏refusal
  并且Park/Refuse/invalid的Pi frame、RuntimeDoc mutation、executor call与ExecutionRequested计数均精确为0；伪造principal/permission/manifest/execution/approved字段无效

场景: enforce watermark与manifest变化重gate parked intent
  测试:
    包: harness
    过滤: test_policy_activation_watermark_and_manifest_regate
    包: harness
    过滤: test_manifest_rollback_regate_uses_unique_capability_fact_identity
  Level: integration
  Targets: AuthorityStore policy activation and pre-listener parked re-gate
  假设store先shadow再enforce并park三个bindings，新manifest分别把它们保持Park、改为Auto与改为Forbidden
  当重启使用新manifest并尝试以shadow/observe降级
  那么降级在零端口/零WAL effect前fail closed，re-gate按source order原子更新park、创建原stable execution ID或脱敏Refuse
  并且每个source只有一个ExecutionRequested，A→B→A manifest rollback产生三个不同且parent-linked的capability fact ID，terminal execution不重gate，RuntimeDoc伪造hash/profile不能改变结果

场景: durable dispatcher只按真实completion推进FIFO
  测试:
    包: harness
    过滤: test_execution_outbox_completion_and_fifo_contract
  Level: unit
  Targets: execution.rs durable FIFO, in-flight and AuthorityStore transitions
  假设两个ReplaySafe与一个Ambiguous outbox item以及无sender、closed sender、enqueue pending、executor Err、stale completion、成功completion
  当反复flush、断开连接并reopen store
  那么FIFO队首是唯一ephemeral in-flight且只enqueue一次，必须durable提交DispatchStarted后才调用executor；非completion与stale completion不推进ledger/移除outbox
  并且ResultObserved/Failed只由匹配epoch+execution ID的真实completion提交；Ambiguous在restart发现durable DispatchStarted且没有terminal result时只进入ReconcileRequired并停止自动投递，FIFO、stable ID与event/log_seq连续性保持

场景: RuntimeDoc gate execution投影可删可伪造可重建
  测试:
    包: shared
    过滤: test_gate_execution_projection_round_trip_and_boundary
  Level: integration
  Targets: bounded GateExecutionView schema and Harness projection helper
  假设AuthorityStore含超过64个mixed gate/execution facts且RuntimeDoc投影为空、伪造或落后
  当重建并经Automerge round trip
  那么只保留最新64项且字段精确等于store projection，legacy与authority_head字段不被无关改写
  并且schema/source不含intent payload、park binding、outbox、ledger、manifest authority、path/credential或任何授权转换API

场景: Pi command ID与typed result correlation保持source dist一致
  测试:
    包: makepad-host
    过滤: test_s4d_pi_command_identity_and_correlation_contract
  Level: integration
  Targets: Pi TypeScript source/build/tests and Rust wire compatibility
  假设Node依赖已安装并读取doc-bridge/types/typed-ingress/background-agent与构建dist
  当运行typecheck、build与capability-execution Node tests并对同一消息重发、typed/legacy agent响应和迟到delta做表驱动验证
  那么非delta消息携带/reuse stable command_id，typed delta/final/error携带原source_event_id，旧缺ID消息仍可解析
  并且normalizer exact-key/size/terminal检查拒绝伪造correlation；source与dist行为一致且未修改tools/index业务入口

场景: Host capability拒绝与shadow Pi拒绝均形成可恢复终态
  测试:
    包: harness
    过滤: test_capability_invalid_host_item_is_durably_rejected_without_poisoning_stream
    包: harness
    过滤: test_shadow_pi_refusal_fails_execution_and_advances_fifo
    包: harness
    过滤: test_shadow_unknown_debug_namespace_routes_to_typed_pi_executor
    包: harness
    过滤: test_real_host_ingress_broadcasts_gate_execution_lifecycle_and_projection_codes
    包: harness
    过滤: test_pi_connection_epoch_exhaustion_fails_closed
    包: harness
    过滤: test_pre_authority_outcomes_emit_no_authoritative_gate_status
    包: harness
    过滤: test_terminal_commit_and_concurrent_gate_publish_each_log_tail_once
  Level: integration
  Targets: Host ingress rejection atomicity, compatibility executor routing, Pi refusal terminal and status projection
  假设enforce Host同一producer依次提交core可绑定但capability payload无效的agent.ask与合法agent.session.init，shadow Host提交Forbidden及registry外host.debug namespace action，并发提交execution终态与另一gate decision
  当Host snapshot经单一gate transaction处理、Pi normalizer拒绝typed PiAgent action且RejectBeforeAuthority/Observe未产生权威事实
  那么无效Host项被脱敏InteractionRejected并与ack原子持久，后续合法项继续Park；unknown debug不误入本地Debug而以原typed body到Pi
  并且PiActionRejected只被PiAgent waiter接受、不会写RuntimeDoc、对应execution进入Failed且FIFO继续；无权威事实的RejectBeforeAuthority/Observe不广播gate_status，每次durable capability/execution commit后才按RuntimeEvent顺序各广播一次对应gate_status/execution_status并投影稳定code，epoch耗尽拒绝sender且不回绕

场景: 真正kill restart区分ReplaySafe重试与Ambiguous reconcile
  测试:
    包: harness
    过滤: smoke_json_ws_launch_clear_debug_streaming
  Level: e2e
  Targets: sole fixed-port process helper, execution failpoints, samod/JSON WS and WAL inspector
  假设顺序启动的headless Harness共享同一临时AuthorityStore，分别在app.clear ReplaySafe effect后与shadow agent.ask WebSocket effect后、result commit前真实abort
  当每次等待非零SIGABRT并重启恢复
  那么app.clear以相同execution ID自动重试并仅一个ResultObserved，agent.ask进入ReconcileRequired且不自动发送第二个Pi frame；重连Pi从AuthorityStore bounded snapshot收到该execution的精确脱敏execution_status
  并且WAL只有一条对应ExecutionRequested；完整legacy launch/clear/debug/streaming、S4c ingress recovery继续通过，任一时刻一个child且全部reap；仓库仍只有该tokio fixed-port test与一处child-spawn helper

场景: S4d authority边界与CI门禁被强制
  测试:
    包: makepad-host
    过滤: test_s4d_authority_boundary_and_ci_gates
  Level: integration
  Targets: manifests, Host/Pi source, child env, .github/workflows/ci.yml
  假设审计workspace/Node manifests、Host/Pi/shared source、spawn env与独立CI run commands
  当追踪manifest/profile/gate/ledger/outbox/reconcile/write能力与S1至S4d selectors
  那么core依赖精确为serde/serde_json/blake3且源码无I/O/samod/tokio/时钟/熵源，只有Harness可写authority/gate/execution，Host/Pi无store/manifest/profile/dispatch能力且Host env被清理
  并且CI保留workspace与Node及S1/S2a/S3/S4a/S4b/S4c gates，新增S4d parse/lint/Node/real recovery gate；S4e可在不改变本场景gate/execution断言的前提下显式扩展Host源码与review decision入口，仍无CFP v0.3合规声明

## 排除范围

- S4d单独交付不创建持久ReviewChain、ReviewProjection、reviewer principal、expiry timer，不接受approve/reject/defer/withdraw/expire或由approval追加ExecutionRequested；后续S4e合同可显式扩展这些边界，但不得削弱本合同的gate、ledger、executor与恢复语义
- 不实现人工reconcile UI或自动猜测Ambiguous effect结果；S4d只持久ReconcileRequired并投影稳定ID/脱敏状态，operator retry/mark-result协议另立合同
- 不实现外部runtime manifest加载、hot reload、AppBundle/bundle-scoped capability或permission提升；S4d只有compiled manifest且变化等价binary upgrade/restart
- 不把streaming delta、完整模型输出、Splash source、prompt/system prompt、debug params、secret或错误栈写入RuntimeEvent；WAL/outbox为恢复可能保留bounded pending payload，不提供encryption、secure erasure或compaction
- 不新增网络authentication、OS sandbox/ACL、远程AuthorityStore、多机锁或distributed fencing；loopback Pi principal与本机advisory lock不是不可抵赖身份
- 不宣称CRDT、WebSocket或external effect exactly-once；ReplaySafe只在目标幂等/确定性时称effectively-once，Ambiguous必须ReconcileRequired
- 不迁移旧S4c WAL，不修改Makepad Host生产代码，不运行可视化Makepad UI
- 不实现CFP v0.3 Claim、Commitment、ExecutionProof、CfpUri或AppBundle合规对象；S4d仍是CFP-inspired local profile
