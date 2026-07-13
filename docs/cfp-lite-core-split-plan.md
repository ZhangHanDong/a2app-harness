# CFP-lite Core 切分计划：transport-agnostic 基座库

> 状态：实施完成（S1–S4e；S5 等待 makepad-dev R2 开工）
>
> 目标分支：`docs/cfp-crdt-evolution-plan`
>
> 伴随文档：`docs/cfp-crdt-evolution-plan.md`（下称"演进计划"）。本文不替代
> 演进计划的 P0–P6 阶段定义，而是给它加一条**结构纪律**：P0–P4 产出的
> 协议与治理逻辑必须落在一个 transport-agnostic 的核心库里，而不是
> 写死在 harness 三进程边界内。
>
> 基线事实（2026-07-12 核查）：
> - `makepad-host/Cargo.toml` 依赖**上游** makepad（pinned rev `cb93fa98`），
>   上游没有 `agent.notify`——那是 ZhangHanDong/makepad fork 独有通道。
> - fork `dev@06e2d4ce` 已含：`agent.notify`（`widgets/src/splash.rs`）、
>   每实例隔离 VM + 作用域 `ui.<id>`、`aichat-agent2app` 拆分（`008b2eb2`）、
>   OHOS 真机验证通过的平台层。
> - fork `examples/aichat-agent2app/src/main.rs` 已有带单测的闸门纯状态机：
>   `PermissionLevel`（:1724）、`capability_permission()`（:1784）、
>   `PendingConfirmation`（:1800）、状态机测试（:3911 起）。

## 0. 实施状态与证据台账（2026-07-14）

S1–S4e 的当前适用范围已经完成；S5 的启动条件尚未触发。下表中的
终点提交均可从本仓 `docs/cfp-crdt-evolution-plan` 分支历史到达，S2b
则按 makepad 伴随分支的独立远端身份记录。

| 阶段 | 状态 | agent-spec 合同 | 终点证据 |
|---|---|---|---|
| S1 | 完成 | `specs/cfp-lite-core-s1.spec` | `7892f75faecfd1a59dc2b5a121f0a092d0730842` |
| S2a | 完成 | `specs/cfp-lite-core-s2-gate-review.spec` | `4f798f00c34a3ec1416ae41e549983c226b4cb38` |
| S2b | 完成（伴随分支） | makepad `specs/cfp-lite-core-s2b-aichat-integration.spec` | `8df0efbb8af452c063a01e75bb08b6d0eda897f2` |
| S3 | 完成 | `specs/cfp-lite-s3-makepad-fork-notify.spec` | `6c35b050f7e554091d4b396884c917875afa8188` |
| S4a | 完成 | `specs/cfp-lite-s4a-typed-ingress-kernel.spec` | `d6ad1c3afb51a0cc7d91c65648bbb4539e50ba00` |
| S4b | 完成 | `specs/cfp-lite-s4b-host-ingress-vertical.spec` | `7e6a43c98f779f363939ef24c5c0eae422f3ead9` |
| S4c | 完成 | `specs/cfp-lite-s4c-authority-store-runtime-log.spec` | `93832d5b75ee9b2e7e1f65b473f16e1b8283f233` |
| S4d | 完成 | `specs/cfp-lite-s4d-capability-execution.spec` | `d5e7e2556a123e84a0858b1c724d48a7aec548e8` |
| S4e | 完成 | `specs/cfp-lite-s4e-persistent-review.spec` | `241c521835b27230ca702f1277512e73c5bfa64d` |
| S5 | 条件未触发 | 待 makepad-dev R2 开工时另立合同 | `makepad-dev/docs/a2app-realdevice.roadmap.md` 的 R2 仍为待执行路线图 |

**Umbrella S2：完成。** S2a 的 core rev 已推送；S2b 使用同一 rev
`4f798f00c34a3ec1416ae41e549983c226b4cb38`，删除 aichat 本地治理定义，
并已发布到以下精确远端身份：

- remote：`git@github.com-makepad:ZhangHanDong/makepad.git`
- ref：`refs/heads/cfp-lite-core-s2-integration`
- HEAD：`8df0efbb8af452c063a01e75bb08b6d0eda897f2`
- 验证：agent-spec strict lifecycle 19/19（18 authored + 1 boundary）、
  package tests 55/55、独立审查 `Spec PASS / Quality PASS / Push YES`，且
  远端 SHA 与本地 HEAD 相等。

边界声明：这仍是 CFP-inspired 本地 profile，不是 CFP v0.3 conformance；
makepad 伴随分支尚未合并，OHOS mobile profile 尚未实现。S5 只有在
makepad-dev R2 实际开工并建立独立合同后才进入实施。

## 1. 结论先行

agent2app 基座可以、而且应该独立于 aichat 存在。演进计划的 P0–P4
（信封 → typed ingress → 事件日志 → 权威闸门 → 持久 ReviewChain）合起来
就是"不绑定任何具体 app 的 Agent2App Runtime"。aichat 在这个格局里退位
为其中一个 demo 壳。

但有一个决定成败的设计决策必须先钉死：

**基座的心脏是一个 transport-agnostic 的库（`cfp-lite-core`），
不是 harness 三进程架构本身。**

## 2. 为什么：两种部署形态，一份治理代码

| | 桌面（harness 现形态） | 手机（deck 主线，OHOS） |
|---|---|---|
| 进程模型 | Pi / Harness / Host 三进程 | 单进程 app + 远程 agent（octos） |
| ingress | JSON WS + samod IngressDoc | 进程内 notify + octos SSE |
| CRDT/samod | 需要（跨进程复制） | 不需要 |
| Pi 扩展（Node） | 有 | 没有 |
| AuthorityStore | 进程外持久存储 | 首期可用 app 沙箱内文件 |

deck 的验收在手机上。如果把闸门/信封/事件逻辑写死在 harness 的进程
边界里，手机端（makepad-dev R2 阶段）就得把同一套治理逻辑重写一遍——
两份实现、两套测试、必然漂移。切成核心库后，同一份 gate/Review 状态机
在桌面和手机跑同一套单测。

## 3. `cfp-lite-core` 设计（由 `shared/` 演进而来）

```
cfp-lite-core（纯类型 + 纯函数；零 samod、零 tokio、零 WebSocket、零 Makepad 依赖）
├─ envelope    cfp-lite/0.1 信封类型 + schema 校验 + 版本协商 + 错误码
├─ manifest    capability manifest 类型 + 内容哈希 + closed-world 校验
├─ intent      ExecutionIntent 固化（action + canonical payload 哈希）
├─ gate        纯函数：(intent, principal, scope, manifest) → Dispatch | Park | Refuse
├─ review      PendingConfirmation / ReviewChain 状态机（propose/approve/reject/defer/withdraw/expire）
├─ event       RuntimeEvent 类型 + 去重键 + reducer（确定性投影）
└─ fixtures    golden fixtures（Rust/TypeScript 双端解析样例）
```

依赖纪律（hard rule，进 CI 检查）：

- `cfp-lite-core` 的 `Cargo.toml` 只允许 `serde`/`serde_json` 与哈希库级
  依赖；任何 samod、tokio、ws、makepad 依赖出现即 CI 失败。
- 所有状态机保持纯函数形态（输入 → 输出，无 I/O、无时钟、无随机），
  与演进计划 §9.1"reducer 必须确定性"同一纪律。

消费方式：

```
harness 二进制（桌面 profile）           OHOS app（移动 profile，makepad-dev R2）
= core + samod 复制 + JSON WS            = core 直接内嵌
  + AuthorityStore(进程外)                 + octos SSE ingress
  + Pi 适配                                + 进程内 notify ingress
```

## 4. 闸门种子：从 makepad-dev aichat 迁入

fork 的 `aichat-agent2app` 已实现并测试了 core 需要的 gate/review 种子
（vocabulary-only CFP L4，演进计划 §3 已引用为参考实现）。迁移方向是
**makepad-dev → core，然后 aichat 反过来依赖 core**，从此一份实现：

| makepad-dev 现状 | 迁入 core 模块 | 迁移时增强（演进计划要求） |
|---|---|---|
| `PermissionLevel` 四级枚举 | `gate` | 保持 |
| `capability_permission()` 静态表 | `manifest` | 换成数据驱动 manifest + 内容哈希 |
| unknown → Forbidden | `gate` | 拆成两级：registry 外拒绝 / 合法未列权限默认 RequiresConfirmation |
| `PendingConfirmation` 单槽 | `review` | 加 ExecutionIntent 哈希绑定（防"审查 A 执行 B"）、稳定 review ID |
| 状态机单测 | 全部随迁 | 补 golden fixtures |

## 5. 实施顺序（映射演进计划阶段）

### S1 = 演进计划 P0 + core 纪律

按 P0 原样执行（冻结契约、golden fixtures、Legacy 映射、脱敏规则），
但 envelope/manifest/错误码全部落进 `cfp-lite-core`（`shared/` 改名或
新建 crate 后 `shared` re-export 兼容）。

**验收门禁**：P0 原有门禁 + 依赖纪律 CI 检查通过 + fixtures 可被
Rust 与 TypeScript 双端解析。

### S2 · 闸门迁移（跨仓步骤，唯一一次）

把 §4 表格的状态机连测试移植进 core；makepad-dev 侧
`aichat-agent2app` 改为 git-dep 依赖 core 并删除本地实现。

**验收门禁**：core 单测全绿；makepad-dev 侧
`cargo test -p makepad-example-aichat-agent2app` 全绿且
`main.rs` 中不再有 `PermissionLevel` 定义；两仓行为 diff 为零
（同一 fixtures 双仓跑通）。

### S3 · makepad 依赖切换

`makepad-host` 依赖从上游 `cb93fa98` 切到 fork `dev`（pin rev/tag，
建议 `06e2d4ce` 或其后 tag）。这是演进计划 P1（typed `agent.notify`
ingress）的**硬前提**——上游没有 notify 通道。

**验收门禁**：harness 三进程 smoke（`HARNESS_HEADLESS=1` + 现有
launch/clear/debug/streaming 流程）行为不变；Splash 侧可调
`agent.notify`。

### S4 = 演进计划 P1–P4，拆成五个可独立验收的门禁

S4 不作为一个大提交执行。P1 的输入边界会被 P2–P4 的持久语义复用，
因此固定按以下依赖顺序推进；每一步都保留 legacy 路径，未到对应阶段时
不得提前宣称持久、权威或 CFP v0.3 conformant。

#### S4a：transport-agnostic typed-ingress 内核

- 在 `cfp-lite-core` 定义 wire candidate `RawIngressItem`、校验后的
  `IngressItem`、transport 绑定后的 `AcceptedIngress`、纯 reducer、去重结果
  与 ack progression；JSON parse/校验发生在 planner 内，使非法 payload 也能
  成为可 ack 的脱敏 Rejected terminal；
- 在 `shared` 定义可由 autosurgeon hydrate/reconcile 的 IngressDoc wire
  投影，但不与现有 `AgentDoc` 混为同一类型；
- 固定 action、ID、payload 字节数与 JSON 递归深度上限；
- `claimed_actor` 与 `producer_id` 都是不可信字段；`Principal` 必须由调用方
  传入，内部 stream/ack key 固定为 `(Principal, producer_id)`；
- 乱序项可以等待，但 ack cursor 只能跨过已连续接纳/拒绝的序号；同一
  `ingress_id` 或 stream-key/sequence 重放不得第二次进入 EventSink。

**门禁**：纯 transition planner 对重复、乱序、超限 payload、伪造
actor/producer 和确定性重放有精确测试；core 仍保持零 I/O/零 samod，
shared schema 可稳定 round-trip。

#### S4b：Host → 独立 IngressDoc → Harness → Pi 竖切

- Harness 创建独立 RuntimeDoc 与 IngressDoc，并把两个 doc ID 显式交给 Host；
- Host 捕获真实 `SplashAction::Notify`，生成稳定 producer/session + sequence，
  只向 IngressDoc 追加 inbox item；
- Harness 把 Host samod 连接绑定为本地 transport principal，调用 S4a
  reducer，写 ack/GC 投影，再通过 typed JSON WS 消息交给 Pi adapter；
- Pi 的 `agent.ask` / `agent.session.init` 使用 typed payload，旧
  `ai:ask:` / `ai:init:` 仍由兼容 adapter 支持。

**门禁**：真实 VM notify 经 samod 到达 Harness/Pi；同一 CRDT item 重放只
投递一次；伪造 claimed actor 不改变 principal；旧 Label 路径行为不变。

#### S4c：Harness-only AuthorityStore 与 RuntimeEventLog

- 进程外持久日志、去重索引、单写者锁/fencing、`log_seq`、snapshot 与
  reducer version 一起进入原子提交边界；
- RuntimeDoc 只保存可覆盖投影和 authority head，不保存无限增长日志；
- 建立 execution ledger/outbox 类型，但暂不扩大可执行 action。

**门禁**：真正 kill/restart 后能重放关键投影；重复 ingress 只 append 一次；
孤儿父事件、损坏 snapshot、越界 cursor、reducer 版本不匹配均 fail closed；
Host 没有 AuthorityStore 写路径。

#### S4d：Harness 权威 capability gate 与 execution ledger

- 所有 Host、Pi、legacy 与 debug 执行入口统一生成 `ExecutionIntent`，调用
  core gate；manifest 内容哈希与 transport principal 进入权威事件；
- ReadOnly、AutoExecutable、RequiresConfirmation、Forbidden 分别进入
  查询、ledger dispatcher、Park、脱敏 Refuse 路径；未知 action fail closed；
- 外部副作用使用稳定 execution ID，区分 effectively-once 与
  at-least-once + reconcile。

**门禁**：直接构造 WS/CRDT 输入不能绕过 gate；kill 故障注入能区分安全
重试与人工 reconcile；manifest 变化迫使 pending intent 重新 gate。

#### S4e：持久 ReviewChain 与 ReviewProjection

- propose/approve/reject/defer/withdraw/expire 都成为 RuntimeEventLog 事实；
- Host 只渲染可重建 ReviewProjection，并通过独立 review ingress 回传决定；
- reviewer principal、canonical intent hash、manifest hash 与 expiry 全绑定；
- 只有有效 approve 能追加唯一 ExecutionRequested。

**门禁**：Host/Harness 分别重启仍恢复 pending review；参数或 manifest 变化
拒绝旧批准；重复/并发决定不产生第二次执行；Pi 发送“已批准”字符串无效。

完成 S4e 才等价于演进计划 P1–P4 完成。上述实现仍是 CFP-inspired 本地
profile，与 makepad-dev 无运行时耦合，也不宣称 CFP v0.3 合规。

### S5 · 移动 profile 合流（makepad-dev R2 开工时）

OHOS app 内嵌 core：进程内 notify → core gate → 本地
AuthorityStore（app 沙箱文件）；octos SSE 作为 agent ingress。
届时手机上的能力闸门与桌面 harness 是同一份代码、同一套测试。
对应 makepad-dev roadmap R2 的"能力闸门 + 类型化审批"条目。

## 6. 三个仓库/组件的分工定位

- **a2app-harness（本仓）= 基座**：`cfp-lite-core`（协议与治理心脏）
  + harness 桌面运行时（复制、持久化、Pi 适配）。
- **ZhangHanDong/makepad fork = 设备渲染层**：Splash VM、notify 通道、
  NativeXxx ArkUI 组件、OHOS 平台。以库形态被基座消费。
- **aichat-agent2app = 单进程集成 demo + prompt 工程试验场**：
  appplan/runsplash 双 fence 协议、prompt 约束继续在此演化——它们是
  生成侧资产，不属于基座。

## 7. 风险与缓解

1. **双仓版本协调**：harness pin fork 的 rev，fork 演进快时有跟版成本。
   缓解：harness 只跟 fork `dev` 的 tag；S2 完成后 gate 逻辑单点在
   core，跟版只涉及渲染层 API。
2. **工作量**：S1–S4 按演进计划 §10 测试矩阵是以周计的认真工程。
   缓解：分阶段门禁已足够细，适合切成 agent-spec 契约交给
   Codex/低成本模型逐段执行；与 makepad-dev R1（schema codegen）并行，
   互不阻塞。
3. **`shared` 演进的兼容风险**：现有 `AgentDoc` 消费方（harness/host）
   在 S1 期间不动，`shared` 以 re-export 保持兼容，符合演进计划
   §11 的双协议渐进迁移原则。
4. **OHOS 主线零影响**：makepad-dev 的 R0 收尾/R1 组件体系照旧；唯一
   交叉点在 R2 且是减负（闸门不用在手机端重写）。

## 8. 最终验收标准（叠加在演进计划 §13 之上）

- `cfp-lite-core` 作为独立 crate 存在，依赖纪律 CI 强制；
- 同一份 gate/review 状态机与单测被 harness 与 makepad-dev
  aichat-agent2app 共同消费，两仓无重复实现；
- harness 的 makepad 依赖指向 fork dev，Splash `agent.notify` 在
  harness Host 内可用；
- 演进计划 P0–P4 的全部门禁在 core 切分形态下通过；
- （S5 后）OHOS 单进程 profile 用同一 core 通过同一套 gate/review
  fixtures。
