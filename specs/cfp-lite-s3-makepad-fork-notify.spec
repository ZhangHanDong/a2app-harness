spec: task
name: "CFP-lite S3 Makepad Fork and Agent Notify Prerequisite"
tags: [cfp-lite, makepad, agent-notify, harness, smoke, s3]
---

## 意图

完成 `docs/cfp-lite-core-split-plan.md` 的 S3：将 `makepad-host` 从缺少
`agent.notify` 的上游 Makepad rev 切到 ZhangHanDong/makepad fork 的已验证
`06e2d4ce`，证明 Host 使用的 Splash VM 可调用 `agent.notify(action, payload)`，
同时用 headless Harness JSON WebSocket → CRDT smoke 锁住 launch、debug 投影、
streaming 与 clear 的现有行为。本阶段只建立 typed ingress 的渲染层前提，
不实现 S4 的 Host→IngressDoc 桥、AuthorityStore 或权威 gate。

## 约束

- `makepad-host` 必须精确 pin `https://github.com/ZhangHanDong/makepad.git` rev `06e2d4ce860bde839f4798c8332a28e42a375104`
- 依赖不得使用 branch、tag、path、宽松 version 或上游 `makepad/makepad`
- Cargo.lock 必须解析每个 source 中含 `makepad` 的 `git+` package；这些 source 必须全部来自同一 fork 与完整 rev，不得只修改 manifest 而沿用旧 source
- `agent.notify` smoke 必须初始化 makepad_widgets Script VM 并实际 eval 带 action/payload 的调用；只做源码字符串搜索不算通过
- `agent.notify` callable smoke 必须创建带事件回调的 `Cx`、公开调用 `cx.handle_action_receiver()`，并从真实 `Event::Actions` 中匹配 fork 暴露的 `SplashAction::Notify { event_id, payload }`；只构造类型或使用空回调不算通过
- Harness 行为 smoke 必须通过 port 2341 的 JSON WebSocket 发送消息，再从 port 2342 的 samod 文档观察结果；不得用直接写 CRDT 代替 Pi→Harness 输入
- headless smoke 必须以 `HARNESS_HEADLESS=1` 启动，不启动 Makepad UI
- 必须原地重命名并升级 `harness/tests/integration_smoke.rs` 中现有的唯一 fixed-port smoke；完成后 workspace 中恰好保留一个启动 headless Harness 并占用 2341/2342 的 integration test，禁止新增第二个固定端口 Harness 测试或第二个 Harness 子进程
- S3 不得修改 makepad-host、harness、shared、cfp-lite-core 或 Pi extension 的生产源码
- S3 不得声称 `agent.notify` 已进入 CRDT；Host action capture 与 typed ingress 明确留给 S4
- 现有 S1/S2a CI contract gate 必须保留，并新增 S3 parse/lint gate

## 已定决策

- A2App 基线: `docs/cfp-crdt-evolution-plan@4f798f00c34a3ec1416ae41e549983c226b4cb38`
- Makepad fork 已验证提交: `06e2d4ce860bde839f4798c8332a28e42a375104`
- Dependency: `makepad-widgets = { git = "https://github.com/ZhangHanDong/makepad.git", rev = "06e2d4ce860bde839f4798c8332a28e42a375104" }`
- fork callable smoke 使用 `Cx::new`、platform `script_mod`、`makepad_widgets::script_mod` 与 `vm.eval(script!{ agent.notify("s3.smoke", {value:7}) })`
- fork callable smoke 的 `Cx` 回调收集 `Event::Actions`；eval 后调用公开的 `cx.handle_action_receiver()`，并断言恰好收到一个真实 Actions 事件且其中恰好一个 action 为 `SplashAction::Notify { event_id: "s3.smoke", payload: "{\"value\":7}" }`
- callable smoke 同时断言 eval 返回 NIL、不是 error 且随后普通表达式仍可执行；若 `agent.notify` 是 no-op、未投递 action、投递重复 action 或 payload 不精确，测试必须失败
- typed surface 可保留为独立编译测试，但不得替代 callable smoke 对真实 action receiver 路径的断言
- headless smoke 原地替换并重命名现有 `smoke_basic_connect_and_sync`，只复用单一 Harness 子进程、单一 JSON WS 与单一 samod replica，避免 fixed-port workspace 并行冲突
- headless smoke 依次验证 launch→Launched、debug_command 的 JSON WS→CRDT projection-only 投影、两个 streaming delta 追加、streaming_end terminal 投影与 clear；不要求主进程通过协议自行退出，测试末尾负责终止并回收唯一子进程
- 每个 JSON WS 写入后用有界轮询等待 samod replica 达到目标状态，禁止固定 sleep 后无条件断言
- 完整外部门禁包含 `cargo test --workspace`，但测试内部不得递归调用 cargo 或 agent-spec

## 边界

### 允许修改
- makepad-host/Cargo.toml
- ./Cargo.lock
- makepad-host/tests/fork_notify_smoke.rs
- harness/tests/integration_smoke.rs
- specs/cfp-lite-s3-makepad-fork-notify.spec
- docs/superpowers/plans/2026-07-13-cfp-lite-s3-makepad-fork-notify.md
- .github/workflows/ci.yml

### 禁止修改
- makepad-host/src/**
- harness/src/**
- shared/**
- cfp-lite-core/**
- .pi/**
- 任何 Makepad UI DSL、Host action handler、CRDT schema、gate/review 或 AuthorityStore 实现

## 验收标准

场景: makepad-host 精确 pin 已验证 fork rev
  测试:
    包: makepad-host
    过滤: test_makepad_fork_dependency_is_pinned
  Level: integration
  Targets: makepad-host Cargo.toml and workspace Cargo.lock
  假设读取 makepad-host manifest 并把 workspace Cargo.lock 解析为 package/source 结构
  当检查 makepad-widgets dependency 且枚举 lockfile 中每个 source 含 `makepad` 的 `git+` package
  那么 manifest URL 与 rev 精确等于已定决策
  并且枚举到的每个 lock source 都来自 `https://github.com/ZhangHanDong/makepad.git` 且含完整 `06e2d4ce860bde839f4798c8332a28e42a375104`
  并且 lockfile 任意位置均不存在 upstream `makepad/makepad` source 或旧 rev `cb93fa982231ab42655e15fdb2d2eaeb60bc64d3`，manifest 不存在 branch、tag、path 或宽松 version

场景: Host Script VM 可实际调用 agent.notify
  测试:
    包: makepad-host
    过滤: test_agent_notify_is_callable_from_host_vm
  Level: integration
  Targets: fork makepad_widgets Script VM registration
  假设用事件回调创建无窗口 `Cx` 并注册 platform 与 makepad_widgets script modules
  当 VM eval `agent.notify("s3.smoke", {value:7})` 后公开调用 `cx.handle_action_receiver()`
  那么调用返回 NIL 且不是 error，并且随后的普通 VM 表达式仍可正常执行
  并且 Cx 回调恰好收到一个真实 `Event::Actions`，该事件恰好包含一个 `SplashAction::Notify { event_id: "s3.smoke", payload: "{\"value\":7}" }`
  并且 no-op notify、空 action、重复 action、错误 event_id 或非精确 payload 都会使测试失败

场景: fork 暴露 typed SplashAction Notify surface
  测试:
    包: makepad-host
    过滤: test_splash_action_notify_surface_is_available
  Level: unit
  假设 makepad-host 编译时依赖 pinned fork
  当构造 `SplashAction::Notify` 事件
  那么可模式匹配出原 event_id 与 payload 字符串
  并且默认 SplashAction 仍为 None

场景: Headless JSON WS 与 CRDT 既有流程保持不变
  测试:
    包: harness
    过滤: smoke_json_ws_launch_clear_debug_streaming
  Level: e2e
  Targets: the existing harness/tests/integration_smoke.rs fixed-port test, JSON WS 2341, samod WS 2342, shared AgentDoc projection
  假设以 HARNESS_HEADLESS=1 启动 Harness 并连接 JSON WS 与 samod replica
  当把现有 `smoke_basic_connect_and_sync` 原地重命名并升级为该场景，依次发送 launch、debug、两个 streaming delta、streaming_end 与 clear
  那么 doc 依次出现 Launched app、精确 debug command 的 JSON WS→CRDT projection-only 投影、追加 streaming text、terminal response 与空 pending_app
  并且 welcome/status 协议仍可被 JSON WS 客户端解析，测试不启动 Makepad Host，并在末尾终止且回收唯一 Harness 子进程
  并且 workspace 中恰好只有这一个启动 headless Harness 并占用 fixed port 2341/2342 的 integration test，不得保留旧 smoke 或新增第二个 fixed-port test

场景: S3 CI 合同门禁被强制
  测试:
    包: makepad-host
    过滤: test_s3_ci_contract_gate_is_present
  Level: integration
  Targets: .github/workflows/ci.yml
  假设读取 CI workflow
  当检查 agent-spec contract steps
  那么 S1 与 S2a parse/lint steps 仍存在
  并且 S3 spec 同时有 parse 与 min-score 0.7 lint gate

## 排除范围

- 不处理 Makepad Host 对 SplashAction 的消费或写入 IngressDoc
- 不修改 AgentDoc/CRDT schema
- 不实现 typed ingress、AuthorityStore、RuntimeEventLog、gate 或 ReviewChain 持久化
- 不创建/运行可视化 Makepad UI smoke
