spec: task
name: "CFP-lite S4c AuthorityStore and RuntimeEventLog"
tags: [cfp-lite, authority-store, runtime-event-log, recovery, outbox, s4c]
---

## 意图

完成 S4 的第三子阶段：把 S4a 的 typed-ingress 状态、S4b 的 ack 与 Pi outbound
从 Harness 进程内对象提升为 Harness-only 的持久 AuthorityStore，并建立追加式
RuntimeEventLog、确定性 projection、单写者锁/fencing、可校验 snapshot 与真正的
kill/restart 恢复。本阶段只记录 typed ingress 被接纳或拒绝的权威事实，并预留空的
execution ledger/outbox 类型；不调用 capability gate、不执行 action、不创建 review。

## 约束

- AuthorityStore 只能由 Harness 进程直接打开；不得放入 samod/Automerge、RuntimeDoc、IngressDoc、Makepad Host 或 Pi extension，也不得向 Host child env、JSON WS 或任意 CRDT 字段暴露目录、锁、WAL、snapshot 或写句柄
- Harness 从 `A2APP_AUTHORITY_DIR` 读取显式存储目录；未设置时使用 `$HOME/.a2app-harness/authority`。测试必须使用独立临时目录，不得读写用户真实 AuthorityStore
- store layout 固定包含 `authority.lock`、追加式 framed `authority.wal` 与可选 `authority.snapshot`；WAL 是权威提交记录，snapshot 只是可落后的恢复检查点，不得把 snapshot rename 描述为业务提交边界
- 新 store 必须先写入并 `sync_all` 一个 generation/log_seq 均为0的 genesis frame，固定随机生成的 store UUID、空 AuthorityState 与 genesis hash，再 sync parent directory，之后才可创建 samod repo、开放端口或 spawn Host；所有后续 frame/snapshot/fence 都绑定同一 store ID
- 每次打开 store 必须对 `authority.lock` 持有进程级 non-blocking exclusive advisory lock 直到 drop/进程退出；第二个并发 writer 必须立即 fail closed。每次成功取得锁生成新的 writer epoch，commit 同时校验调用方 expected generation，过期 generation/epoch 不得写入任何字节
- durable WAL commit 必须包含 schema version、reducer version、单调 generation、writer epoch、前一 commit hash、state hash before/after、完整 post-transition IngressState snapshot、该提交新增的 RuntimeEvent、durable ack cursors after、Pi delivery outbox ops、execution ledger/outbox ops 与 projection/head 元数据；所有 map/set 的序列化顺序必须确定，但不得在每个commit复制完整RuntimeEvent历史
- WAL frame 固定为等价的 `magic | payload_len | canonical commit JSON | BLAKE3(payload) | commit_marker`，长度与 marker 都有固定端序/常量。commit 先在内存完成全部 planner、event/outbox encoding 与 invariant 校验，再追加 header/payload/checksum 并做 prepare `sync_all`，之后追加 commit marker 并做第二次 commit `sync_all`；只有第二次 sync 成功才安装内存 state
- encode/pre-marker write/prepare-sync Err必须保持调用前内存view且不得留下有效marker；无法可靠truncate/sync回旧offset时Store进入poisoned状态并拒绝后续写。commit marker写入后的write/sync Err属于indeterminate outcome：不得安装内存state或继续写，必须poison并通过reopen按“完整有效marker=commit、缺失marker=truncate”唯一裁决，不能向调用方谎称已回滚
- 任何中部损坏、或带完整 commit marker 但 JSON/版本/checksum/hash chain/generation/log sequence/state hash/invariant 任一不匹配的 frame 必须拒绝打开；不得跳过、自动修复或退回空 store。commit hash 必须覆盖完整 payload并链接前一条 commit
- snapshot 必须包含 schema/reducer version、generation、head log sequence、head commit hash、WAL byte offset、完整 AuthorityState 与 checksum；checkpoint 采用同目录临时文件写入、file sync、atomic rename、parent directory sync。有效但落后于 WAL 的 snapshot 允许从精确 frame boundary 继续重放
- snapshot 存在时，JSON/checksum/reducer version/generation/head hash/cursor/offset 任一损坏或越界必须 fail closed，即使 WAL 仍完整也不得静默删除 snapshot 后继续；临时 snapshot 文件不构成有效 snapshot，可忽略
- `cfp-lite-core` 提供版本化 IngressState snapshot/restore API；不得直接给 `IngressState` 增加 unchecked `Deserialize`。restore 必须验证 stream key、accepted principal/producer、position、global ingress-id binding、fingerprint、ack cursor 与 ExecutionIntent integrity 全部一致
- Rejected pending entry 为了重启后闭合 gap，必须持久保留 fingerprint、stream/sequence/ingress identity 与脱敏 code/field；可以只保留逐字段验证后的安全 routing metadata，不得在 snapshot、WAL、RuntimeEvent 或错误中保存/回显非法 raw payload、超限原字段或 claimed secret
- `cfp-lite-core::event` 定义 transport-agnostic RuntimeEvent、event body、确定性 reducer/projection 以及 execution ledger/outbox 类型；core 继续零 I/O、零时钟、零随机、零 runtime 依赖
- RuntimeEvent 的 `event_id` 全局唯一，`log_seq` 由 AuthorityStore 从1连续分配；parent 只能为更早已提交事件或同一 batch 中更早的事件。duplicate event ID、orphan/forward parent、log sequence gap/回退、projection cursor 越界均 fail closed
- accepted ingress 追加一个 typed `interaction.proposed` 权威事件，绑定 request/app、Harness principal、producer/sequence、action、created_at、canonical claimed-actor hash、canonical payload hash 与 intent hash；RuntimeEvent 不保存完整 claimed actor、prompt或payload。可绑定但校验失败的 terminal ingress 追加一个 `interaction.rejected` 权威事件，只含安全 routing identity、fingerprint 与脱敏 code/field
- Buffered transition 即使尚未产生 RuntimeEvent/ack/outbound，也必须提交 next IngressState；gap 闭合时按 producer sequence 为连续 Accepted/Rejected terminals 分配连续 log_seq。Duplicate/Conflict 与无法绑定 stream 的调用级 Err 不新增 WAL commit、generation、RuntimeEvent、ack 或 outbox
- 一次 ingress durable commit 必须原子包含 transition.next_state、全部新增 RuntimeEvent、推进后的 ack cursors与全部新 Pi delivery outbox items；S4c Harness 不得继续使用 `IngressProcessor<QueuedPiSink>` 或先改内存 queue 再另行持久化
- Pi delivery outbox 与 execution outbox 必须是不同类型。Pi outbox item 使用 RuntimeEvent event_id 作为稳定 delivery ID并保存恢复投递所需的精确 S4b `interaction.proposed` JSON；该 body 属于待投递数据而非 RuntimeEvent payload，Rejected 不创建 Pi outbox
- Harness 只能在 durable commit 成功后把 ack/GC 投影到 IngressDoc、把 authority head 投影到 RuntimeDoc、把 Pi outbox交给 per-connection mpsc。CRDT 投影失败不得回滚权威提交，并可从 store 重试重建
- per-connection mpsc handoff 必须为每项携带一次性 completion channel；WebSocket forwarding task 只有在真实 `socket.send(frame).await` 成功后才能回报 write success。仅mpsc enqueue成功、无sender、closed sender或socket write失败都必须保留durable item
- Harness 同时最多标记一个FIFO队首为process-local in-flight；completion未返回前重复flush不得再次enqueue同一项。completion channel关闭或write失败时清除in-flight标记但不改store，随后连接可重试
- Harness 收到WebSocket write success后，以新的 durable generation 提交该 delivery 的移除；崩溃在socket write成功而removal commit之前允许同一delivery ID重发。由于Pi没有application-level ack，本阶段只承诺durable retry-until-local-WebSocket-write-success并可能重复，不能宣称Pi观察at-least-once或exactly-once；下游可按event_id去重
- RuntimeDoc 只新增可覆盖 `AuthorityHead` 投影：store generation、head log_seq、reducer version、head commit hash 与 projection hash；不得包含 RuntimeEvent 数组、IngressState、ack index、outbox、ledger、snapshot bytes/路径或任何 AuthorityStore 写凭证。投影被清空/伪造后可从 store 重建，且绝不作为授权输入
- execution ledger/outbox 只建立稳定 typed state 与空集合持久字段；S4c 不得创建 ExecutionRequested、调用 core gate/manifest/review、派发 action 或扩大 legacy/typed 可执行入口
- 生产 failpoint 固定为 `A2APP_AUTHORITY_FAILPOINT=after_ingress_commit`，仅在同时设置 `HARNESS_HEADLESS=1` 时于首个产生 RuntimeEvent 的 WAL sync 成功后、CRDT ack/RuntimeDoc projection/Pi handoff 前立即终止进程；非 headless 必须忽略该环境值
- 必须原地扩展现有唯一 fixed-port `smoke_json_ws_launch_clear_debug_streaming`，通过同一个 production spawn helper 顺序启动且任一时刻最多一个 Harness child；不得新增第二个 tokio test或第二处 `Command::new(...).spawn()` 固定端口入口
- kill/restart smoke 的两次 Harness 启动使用同一 AuthorityStore 临时目录：第一次触发 failpoint，第二次恢复 pending Pi delivery、durable ack 与 authority head；精确重放旧 ingress 后不得出现第二个 RuntimeEvent/typed outbound，现有 legacy launch/debug/streaming/clear 断言继续通过
- 不运行可视化 Makepad UI smoke；Makepad Host 与 Pi extension 生产源码在 S4c 保持不变
- 现有 S1/S2a/S3/S4a/S4b gates 与 workspace/Node tests必须保留，并新增 S4c parse/lint 与 recovery regression gate

## 已定决策

- AuthorityStore 实现在 `harness/src/authority_store.rs`；文件锁使用 OS advisory lock，WAL/snapshot 内容哈希使用 BLAKE3。依赖只加到 Harness，不进入 core
- `AUTHORITY_SCHEMA_VERSION=1` 与 `RUNTIME_REDUCER_VERSION=1`；版本不匹配不自动迁移，本阶段直接 fail closed
- `WriterFence` 精确绑定 `store_id`、本次open的writer epoch与expected generation；store ID是genesis固定的UUID，writer epoch是每次成功取得锁后新生成的UUID，两者都不得来自Host/Pi/CRDT输入
- `AuthorityState` 至少包含 store ID、generation、writer-independent IngressState snapshot、按 log_seq 排列的 RuntimeEventLog、event-id index、durable ack cursors、Pi delivery outbox、execution ledger/outbox 与 deterministic RuntimeProjection；所有权威集合使用稳定顺序容器
- WAL 每一 frame 是一个完整 `AuthorityCommitV1`：保存post-transition IngressState snapshot、ack cursors after、本次appended events与outbox/ledger ops，不复制既有RuntimeEvent历史；恢复按frame应用delta并验证before/after state hash，不能信任一个未经reducer重算的projection
- snapshot checkpoint 是显式/周期性优化；WAL commit marker的第二次 `sync_all` 成功即代表commit durable，snapshot写失败只报告checkpoint失败而不撤销先前commit
- uncommitted partial WAL tail 只定义为最后一个完整 commit marker 后的不完整 frame；恢复先截断并sync回最后有效offset，再验证所有完整 frames。完整 frame 损坏一律 fail closed
- core snapshot schema 使用公开的 versioned DTO与 `IngressState::to_snapshot` / `IngressState::try_from_snapshot` 等价 API；restore Err 使用稳定 code/field且不泄漏值
- RuntimeEvent body 使用版本化 enum，至少有 `InteractionProposed` 与 `InteractionRejected`；proposed只保存canonical payload hash而非完整payload，projection按event_id/request/app建立确定性状态并输出canonical projection hash
- AuthorityStore ingress API接受 S4a `IngressTransition` 和 expected generation，在写 WAL前构造 event/outbox/ack post-state并完整校验。调用方只有在 commit返回新 state后才能发布任何投影
- ack 的 durable key仍为 `(transport_principal_id, producer_id)`；CRDT `acks` 只是其可重建镜像。Harness restart生成的新 channel label不能删除或覆盖旧 stream的 durable ack
- Pi delivery removal 与 ingress append使用同一种 generation/hash-chain commit协议；removal不增加 RuntimeEvent/log_seq，但增加 store generation，且只能由WebSocket writer的per-item success completion触发
- process-local in-flight marker不进入AuthorityStore且不代表delivery；每次restart均从durable outbox队首重新开始，只有持久removal决定恢复后是否仍待投递
- `ExecutionState`/`ExecutionLedgerEntry`/`ExecutionOutboxItem` 类型在 core 存在，AuthorityState持久集合初始为空；直到 S4d前没有 production API向其插入条目
- `AuthorityHead::projection_hash` 是 reducer对已校验 RuntimeEventLog重建投影的 canonical hash；RuntimeDoc任何 head值都可被Harness以该值覆盖
- fixed-port smoke第一次进程的 failpoint位置证明“durable commit先于CRDT ack和Pi发送”；第二次进程先从同目录恢复，再接受连接并交付旧 outbox。测试需读取WAL/snapshot或只读store inspector证明同一event_id恰好一个log entry
- WAL/snapshot测试使用注入式 writer/sync failure，不依赖真实断电；进程级 failpoint smoke 提供真实 `kill/restart` 证据

## 边界

### 允许修改
- cfp-lite-core/src/lib.rs
- cfp-lite-core/src/ingress.rs
- cfp-lite-core/src/event.rs
- cfp-lite-core/tests/ingress_contract.rs
- cfp-lite-core/tests/runtime_event_contract.rs
- cfp-lite-core/tests/source_discipline.rs
- cfp-lite-core/tests/dependency_discipline.rs
- shared/src/lib.rs
- shared/tests/authority_head_contract.rs
- shared/tests/ingress_doc_contract.rs
- harness/src/main.rs
- harness/src/ingress.rs
- harness/src/authority_store.rs
- harness/tests/integration_smoke.rs
- harness/Cargo.toml
- ./Cargo.lock
- makepad-host/tests/fork_notify_smoke.rs
- .github/workflows/ci.yml
- specs/cfp-lite-s4c-authority-store-runtime-log.spec
- docs/superpowers/plans/2026-07-13-cfp-lite-s4c-authority-store-runtime-log.md

### 禁止修改
- makepad-host/src/**
- .pi/**
- makepad-host/Cargo.toml
- shared/Cargo.toml
- cfp-lite-core/Cargo.toml
- 任意 capability dispatcher、manifest/gate production wiring、ReviewProjection、持久 ReviewChain 或外部 action 执行实现

## 验收标准

场景: IngressState snapshot 可严格恢复且拒绝篡改
  测试:
    包: cfp-lite-core
    过滤: test_ingress_state_snapshot_round_trip_and_redaction
  Level: unit
  Targets: versioned IngressState snapshot/restore and rejected pending metadata
  假设一个 state 含已 accepted、乱序 buffered accepted 与携带秘密 raw payload的 buffered Rejected entries
  当序列化snapshot、恢复并继续补齐gap
  那么恢复前后state/cursor/后续outcome/accepted batch逐字节相同，Rejected可按原sequence产生日志所需的脱敏fact
  并且已terminal的accepted/rejected snapshot bytes不含秘密payload、超限原字段或claimed secret；仍在gap等待的accepted只保留完成未来归约所需typed值并受原上限约束；逐项篡改schema、stream key、position、binding、fingerprint、ack cursor、accepted principal/producer或intent hash均返回稳定code/field且不构造state

场景: RuntimeEvent reducer 形成全序且从历史重建投影
  测试:
    包: cfp-lite-core
    过滤: test_runtime_event_reducer_rebuilds_projection_and_fails_closed
  Level: unit
  Targets: RuntimeEvent, event body, deterministic reducer and projection hash
  假设多app/request的proposed/rejected事件与合法父链按log_seq排列
  当从空projection完整replay两次并canonical序列化
  那么event顺序、request/app状态、head cursor与projection hash逐字节相同
  并且重复event ID、sequence gap/回退、orphan/forward parent、cursor越界、非法hash/body binding分别fail closed且输入projection零变化；任意持久bytes篡改由WAL/snapshot checksum另行拒绝

场景: AuthorityStore ingress commit 原子且重复不追加
  测试:
    包: harness
    过滤: test_authority_store_ingress_commit_is_atomic_and_idempotent
  Level: integration
  Targets: plan_ingress to AuthorityStore transaction boundary
  假设同一stream含buffered sequence 3、accepted sequence 1、Rejected sequence 2以及可注入encode/write/sync失败的临时store
  当依次提交transition并在各故障点重试
  那么Buffered next state也durable；gap闭合一次原子追加2的rejected与3的proposed，log_seq连续，ack到3，accepted Pi outbox按1/3有序
  并且pre-marker故障返回后内存view与最后durable generation不变；marker后的indeterminate故障poison当前句柄，reopen按marker唯一恢复为旧或新generation且不出现半提交；精确Duplicate、Conflict和unbindable Err不新增record/generation/event/outbox，reopen后每个event_id仍恰好一次

场景: WAL 与 snapshot 恢复严格 fail closed
  测试:
    包: harness
    过滤: test_authority_store_journal_snapshot_recovery_contract
  Level: integration
  Targets: framed WAL hash chain, checkpoint, recovery and corruption handling
  假设store已有多个commit、一个有效落后snapshot、snapshot后的完整frames与一个缺少commit marker的partial tail
  当drop/reopen
  那么partial tail被截断，snapshot后frames按边界重放，最终AuthorityState、event log、outbox、ack、generation与hash全部等于commit前
  并且逐一损坏完整WAL frame、payload checksum/commit hash/previous hash/generation/log_seq/state hash、snapshot JSON/checksum/reducer version/cursor/offset/head hash时open稳定拒绝且不改动已提交权威bytes；临时snapshot文件不影响恢复

场景: 单写者锁与 fencing 阻止分叉历史
  测试:
    包: harness
    过滤: test_authority_store_single_writer_lock_and_fencing
  Level: integration
  Targets: authority.lock lifetime and exact WriterFence store_id/writer_epoch/expected_generation binding
  假设writer A已持有同一目录锁并成功commit generation 1
  当writer B并发open、A分别用错误store ID、旧writer epoch与stale generation提交、A drop后writer C重新open并commit
  那么B立即返回稳定lock错误且零写入，A的三种stale fence均返回稳定fencing错误且WAL bytes不变
  并且C绑定同一store ID、使用新writer epoch从generation 1继续到2，hash chain不断裂；锁随进程/drop释放而非永久占用

场景: Pi durable outbox 重试到 WebSocket write 且不冒充应用确认
  测试:
    包: harness
    过滤: test_authority_pi_outbox_recovery_and_delivery_semantics
  Level: unit
  Targets: durable Pi delivery queue, mpsc completion handoff, socket write and removal commit
  假设accepted events已durable但没有sender、sender关闭、仅mpsc enqueue成功且completion pending、socket write失败、socket write成功后分别在removal commit前后模拟重启
  当反复flush与reopen
  那么无/关闭sender、仅enqueue与write失败都不移除，completion pending期间重复flush只enqueue一次，只有per-item WebSocket write success后的removal durable commit才消失，FIFO与稳定delivery/event ID保持
  并且write success后removal前重启会清空旧ephemeral in-flight标记并重发同一delivery ID而不新增RuntimeEvent，removal后重启不再发送；测试与文档明确没有Pi application ack，不声称Pi观察at-least-once或exactly-once

场景: RuntimeDoc 只保存可重建 authority head
  测试:
    包: shared
    过滤: test_authority_head_runtime_doc_round_trip_and_boundary
  Level: integration
  Targets: AgentDoc AuthorityHead CRDT schema and source boundary
  假设一个含generation/log_seq/reducer/hash字段的AuthorityHead
  当AgentDoc经Automerge round trip并审计shared schema
  那么head逐字段保持，legacy字段仍按原默认/round-trip语义工作
  并且AgentDoc不含event数组、IngressState、ack/outbox/ledger/snapshot/path/credential字段，AuthorityHead无授权转换API

场景: 真正 Harness kill/restart 恢复提交缝隙
  测试:
    包: harness
    过滤: smoke_json_ws_launch_clear_debug_streaming
  Level: e2e
  Targets: sole fixed-port Harness process helper, failpoint, AuthorityStore recovery, samod and JSON WS
  假设第一次headless Harness使用临时AuthorityStore并设置after_ingress_commit failpoint
  当外部samod replica追加一条valid agent.ask后等待该进程真实退出，再顺序启动第二次Harness使用同一store
  那么第一次在WAL fsync后且ack/head/Pi handoff前退出；第二次重建authority head与durable ack，并向随后连接的Pi发送原始interaction.proposed
  并且权威日志中该event_id恰好一次；把同一wire item重放到第二次IngressDoc最多形成fail-closed duplicate/conflict且不会产生第二个event/outbound，随后现有launch/debug/streaming/clear全链断言通过，任一时刻只有一个child且最终全部reap

场景: RuntimeDoc 被清空或伪造后由 store 重建
  测试:
    包: harness
    过滤: test_authority_head_projection_is_rebuildable_and_untrusted
  Level: integration
  Targets: AuthorityState projection to legacy RuntimeDoc
  假设AuthorityStore已有多条events且RuntimeDoc authority_head为空、落后或伪造
  当Harness调用production projection helper
  那么head被精确覆盖为store generation/log_seq/reducer/head/projection hashes且legacy runtime字段不被无关改写
  并且投影写失败不改变AuthorityStore，下一次可重试；任何RuntimeDoc值都不能改变store或通过授权

场景: execution ledger/outbox 仅建立空类型边界
  测试:
    包: cfp-lite-core
    过滤: test_execution_ledger_types_are_inert_until_s4d
  Level: integration
  Targets: execution ledger/outbox types and S4c production source graph
  假设构造所有ExecutionState typed variants并打开空AuthorityStore
  当序列化/恢复state并审计Harness ingress路径
  那么ledger/outbox schema稳定且初始/全部S4c ingress提交后均为空
  并且production没有ExecutionRequested插入、dispatcher、external action call、gate/manifest/review调用或未知action执行分支

场景: AuthorityStore 写路径仅 Harness 可达
  测试:
    包: makepad-host
    过滤: test_s4c_authority_store_is_harness_only
  Level: integration
  Targets: workspace dependency/source/env/CRDT boundary
  假设递归审计workspace manifests、Host/Pi source、spawn env与shared schemas
  当追踪authority module/dependency/path/env/write APIs
  那么只有Harness production source和Harness manifest可达store/lock/WAL/snapshot能力，Host/Pi无依赖、文件API、env或消息写路径
  并且RuntimeDoc/IngressDoc不携带权威日志或写凭证，Host/Pi既不能直接打开store也不能借CRDT请求任意append

场景: S4c CI 合同与恢复门禁被强制
  测试:
    包: shared
    过滤: test_s4c_ci_contract_gate_is_present
  Level: integration
  Targets: .github/workflows/ci.yml
  假设读取CI workflow独立run commands
  当检查workspace、Node与agent-spec steps
  那么S1、S2a、S3、S4a、S4b gates与Node typecheck/build/tests全部保留
  并且S4c spec同时有parse与min-score 0.7 lint，workspace test会执行唯一kill/restart recovery smoke

## 排除范围

- 不调用 capability gate，不加载/改变 manifest，不执行 ReadOnly/AutoExecutable action
- 不创建 ExecutionRequested/DispatchStarted/ResultObserved，不实现 external effect dispatcher 或 reconcile UI
- 不持久化 ReviewChain，不创建 ReviewProjection，不接收 approve/reject/defer/withdraw/expire
- 不把 legacy Pi→Harness launch/debug/streaming/clear 全量事件化；本阶段仅 typed Host ingress 进入 RuntimeEventLog
- 不把 token streaming delta、完整模型输出、Splash source、完整prompt/system prompt、claimed secret或敏感错误栈写入 RuntimeEvent对象；为恢复gap与Pi投递，AuthorityStore的旧WAL frame可能继续含有bounded pending-ingress状态或精确typed outbox body，即使后续已逻辑terminal/removal。本阶段明确不提供静态加密、secure erasure或WAL compaction，不得把“RuntimeEvent已哈希”误述成磁盘上没有payload历史
- 不新增Pi application-level delivery ack，也不把本地WebSocket write success描述为Pi已收到/已处理；端到端delivery acknowledgement留待后续协议版本
- 不提供多机共享 AuthorityStore、远程锁、数据库、sealed chunk rotation/compaction或自动 reducer migration
- 不宣称本机 advisory lock 是分布式 fencing，也不宣称同一OS用户下的Host已被sandbox/ACL绝对阻止访问文件；S4c只证明产品依赖、API、env与CRDT中没有写路径
- 不宣称 CFP v0.3 conformant，不运行可视化 UI smoke，不修改 Makepad Host/Pi extension生产源码
