spec: task
name: "CFP-lite Core S1 Transport-Agnostic Foundation"
tags: [cfp-lite, protocol, core, p0]
---

## 意图

执行 `docs/cfp-lite-core-split-plan.md` 的 S1，把 CFP-lite P0 协议契约从现有
三进程实现中抽离成独立的 `cfp-lite-core` crate。该阶段交付可被桌面 Harness
和未来 OHOS profile 共同消费的纯类型、纯校验函数与跨语言 golden fixtures，
同时保持现有 `AgentDoc`、JSON WebSocket 和 samod 行为不变。

## 约束

- `cfp-lite-core` 生产依赖只允许 `serde`、`serde_json` 和 `blake3`
- `cfp-lite-core` 生产代码不得依赖 samod、automerge、autosurgeon、tokio、WebSocket 或 Makepad
- 协议、manifest、Legacy 映射和脱敏函数不得读取 I/O、系统时钟、随机数或环境变量
- 相同输入必须产生逐字节相同的 canonical JSON 与 BLAKE3 内容哈希
- Rust 与 TypeScript 必须读取同一组 `cfp-lite/0.1` golden fixtures
- `shared::AgentDoc` 的字段、serde/autosurgeon 行为和现有导入路径不得改变
- 现有 launch、clear、debug、streaming 和 shutdown 行为不得改变

## 已定决策

- 新 crate 路径与包名: `cfp-lite-core` / `cfp-lite-core`
- Rust edition: `2024`
- 协议标识: `cfp-lite/0.1`
- 模块边界: `envelope`、`manifest`、`legacy`、`redaction`
- Envelope 字段: `protocol`、`event_id`、`request_id`、`parent_event_id`、`app_id`、`claimed_actor`、`type`、`action`、`payload`、`created_at`
- Canonical JSON: object key 递归按 UTF-8 字典序排序，数组顺序保持，序列化结果无额外空白
- 内容哈希: canonical JSON 字节的 BLAKE3 小写十六进制字符串
- 版本协商: 从本地支持列表顺序中选择首个 peer 同时支持的版本；无交集返回 `UnsupportedProtocolVersion`
- ActionRegistry 与 CapabilityManifest 分离: registry 外 action 返回 `UnknownAction`；registry 内未显式配置 permission 时返回 `RequiresConfirmation`
- Manifest action pattern 只允许 exact action 或单个末尾 `.*`；匹配时 exact 优先于最长 prefix wildcard
- 权限枚举: `ReadOnly`、`RequiresConfirmation`、`AutoExecutable`、`Forbidden`
- Legacy 映射: `ai:init` → `agent.session.init`，`ai:ask` → `agent.ask`，`launch` → `app.launch`，`clear` → `app.clear`，`debug` → `host.debug.<command>`，`send_streaming_end` → `agent.response.completed`
- 脱敏错误只保留错误码、字段名、action、event_id 和 request_id，不保留 payload、系统提示、文件内容或错误栈
- `shared` 通过 `pub use cfp_lite_core as cfp_lite` 提供兼容入口，现有 `AgentDoc` 保持原位
- Golden fixtures 路径: `cfp-lite-core/tests/fixtures/cfp_lite/`
- [JS-only] TypeScript fixture 校验放在 `.pi/extensions/makepad/tests/`，不提交被 `.gitignore` 排除的 `dist/`
- CI 同时运行 dependency allowlist、`cargo test --workspace` 与 TypeScript fixture test

## 边界

### 允许修改
- ./Cargo.toml
- ./Cargo.lock
- cfp-lite-core/**
- shared/Cargo.toml
- shared/src/lib.rs
- shared/tests/**
- .pi/extensions/makepad/package.json
- .pi/extensions/makepad/tests/**
- .github/workflows/**
- specs/cfp-lite-core-s1.spec

### 禁止修改
- harness/src/**
- harness/tests/**
- makepad-host/src/**
- makepad-host/Cargo.toml
- .pi/extensions/makepad/background-agent.ts
- .pi/extensions/makepad/doc-bridge.ts
- .pi/extensions/makepad/harness.ts
- .pi/extensions/makepad/index.ts
- .pi/extensions/makepad/tools.ts
- .pi/extensions/makepad/types.ts
- 不得增加网络协议、持久化后端、运行时 feature flag 或 UI 行为
- 不得把 makepad-dev 的 gate/review 状态机复制进本阶段

## 验收标准

场景: Rust 解析并往返有效 Envelope fixture
  测试: test_envelope_fixture_round_trips
  Level: integration
  Targets: checked-in JSON fixture and public Rust API
  假设 存在协议为 "cfp-lite/0.1" 的有效 envelope fixture
  当 Rust 从 fixture 反序列化、校验并重新序列化 Envelope
  那么校验成功
  并且重新解析后的所有 Envelope 字段与输入一致

场景: TypeScript 解析同一组 golden fixtures
  测试: cfp_lite_typescript_fixture_contract
  Level: integration
  Targets: checked-in JSON fixtures and TypeScript validator
  假设 TypeScript 测试读取 `cfp-lite-core/tests/fixtures/cfp_lite/` 下的 fixtures
  当执行 `.pi/extensions/makepad` 的 CFP-lite fixture test
  那么有效 envelope 和 manifest fixture均通过结构断言
  并且非法 fixture均返回与 Rust 相同的错误码

场景: Manifest 哈希不受 object key 顺序影响
  测试: test_manifest_hash_is_canonical
  Level: unit
  假设 两个 manifest 具有相同字段和值但 object key 顺序不同
  当分别计算内容哈希
  那么两个哈希完全相同
  并且哈希为 64 个小写十六进制字符

场景: shared 保持 AgentDoc 兼容入口
  测试: test_shared_reexports_cfp_lite_without_changing_agent_doc
  Level: integration
  Targets: public shared crate API
  假设 下游同时导入 `shared::AgentDoc` 与 `shared::cfp_lite`
  当构造默认 AgentDoc 并读取 CFP-lite 协议常量
  那么 AgentDoc 仍包含现有 pending_app、debug_command、streaming_text 字段
  并且协议常量等于 "cfp-lite/0.1"

场景: 不支持的 Envelope 协议被拒绝
  测试: test_envelope_rejects_unsupported_protocol
  Level: unit
  Targets: Envelope schema validator
  假设 Envelope 的 protocol 为 "cfp-lite/9.9"
  当执行 schema 校验
  那么返回错误码 `UnsupportedProtocolVersion`

场景: 空身份字段被拒绝
  测试: test_envelope_rejects_empty_identity_fields
  Level: unit
  假设 Envelope 的 event_id、request_id 或 app_id 中恰有一个为空字符串
  当逐一执行 schema 校验
  那么每次均返回错误码 `InvalidField`
  并且错误字段名与空字段一致

场景: 版本协商无交集时失败
  测试: test_version_negotiation_rejects_no_common_version
  Level: unit
  Targets: protocol negotiation function
  假设 本地只支持 "cfp-lite/0.1" 且 peer 只支持 "cfp-lite/1.0"
  当执行版本协商
  那么返回错误码 `UnsupportedProtocolVersion`

场景: Registry 外 action 被 closed-world 拒绝
  测试: test_manifest_rejects_unregistered_action
  Level: unit
  假设 ActionRegistry 不包含 "fs.unknown"
  当查询 "fs.unknown" 的 permission
  那么返回错误码 `UnknownAction`

场景: Registry 内未配置权限时默认要求确认
  测试: test_registered_action_defaults_to_confirmation
  Level: unit
  假设 ActionRegistry 包含 "agent.ask" 且 CapabilityManifest 未配置该 action
  当查询 "agent.ask" 的 permission
  那么返回 `RequiresConfirmation`

场景: Manifest 通配规则按 exact 和最长 prefix 决定权限
  测试: test_manifest_prefers_exact_then_longest_prefix
  Level: unit
  假设 Manifest 同时配置 "timer.*"、"timer.admin.*" 和 "timer.admin.stop"
  当查询 "timer.admin.stop" 与 "timer.admin.start" 的 permission
  那么 "timer.admin.stop" 使用 exact permission
  并且 "timer.admin.start" 使用 "timer.admin.*" permission

场景: 非末尾通配 pattern 被拒绝
  测试: test_manifest_rejects_invalid_wildcard_pattern
  Level: unit
  假设 Manifest action pattern 为 "timer.*.stop"
  当校验 CapabilityManifest
  那么返回错误码 `InvalidManifest`

场景: Legacy 映射覆盖 P0 固定入口
  测试: test_legacy_mapping_is_exhaustive
  Level: unit
  假设 输入为 ai:init、ai:ask、launch、clear、debug 或 send_streaming_end
  当执行 Legacy 到 CFP-lite action 映射
  那么每个输入返回已定决策中的唯一 action
  并且未知 Legacy 输入返回错误码 `UnknownLegacyMessage`

场景: 错误脱敏不会泄漏敏感值
  测试: test_redacted_error_excludes_sensitive_values
  Level: unit
  假设原始错误包含 payload、系统提示、文件内容和错误栈标记
  当转换为 CFP-lite 脱敏错误
  那么脱敏错误包含错误码、字段名、action、event_id 和 request_id
  并且脱敏错误不包含任一敏感标记

场景: Core 依赖纪律阻止运行时耦合
  测试: test_core_dependency_allowlist
  Level: integration
  假设读取 `cfp-lite-core/Cargo.toml`
  当检查生产 dependencies
  那么 `cfp-lite-core` 生产依赖只允许 `serde`、`serde_json` 和 `blake3`
  并且不存在 samod、automerge、autosurgeon、tokio、tungstenite、axum 或 makepad 依赖

## 排除范围

- S2 makepad-dev gate/review 状态机迁移
- S3 makepad-host 切换到 ZhangHanDong/makepad fork
- S4 typed IngressDoc、RuntimeEventLog、AuthorityStore、execution ledger 与持久 ReviewChain
- S5 OHOS 单进程 profile
- CFP v0.3 的 Claim、Commitment、CfpUri 和 AppBundle 合规对象
