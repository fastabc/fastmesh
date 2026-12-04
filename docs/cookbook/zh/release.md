# v0.4.0 发布说明

[English](../en/release.md) · [中文](release.md)

本版本完成 FastMesh 面向行业共识的五域正交架构一次性收敛（完整分级对照见
[权威词汇表](../../glossary.md)），不保留历史兼容垫片；将 Mesh 计划契约升级至
`fastmesh.plan.v2`（能力标识 `mesh.plan.v2`），新增控制面存储与节点本地状态目录的
启动期版本守卫，并完成发版前鲁棒性加固。从 `v0.3.0` 升级仅支持全新部署，详见
[v0.4.0 迁移指南](../../migration-v0.4.0.md)。

## 包含内容

- **五域收敛与公开 API**：拆分为 `fastmesh.registration.v1.RegistrationService`、`fastmesh.endpoint.v1.EndpointRegistry` 与 `fastmesh.discovery.v1.Discovery`；令牌管理内部化至 `internal/controller/onboarding`，公开 API 统一为 `controller.RegistrationTokenRequest`、`controller.EnrollmentTokenRequest`、`controller.TokenInfo`、`controller.IssuedToken` 与共享存储 Kind `OnboardingResult`；主体组收敛为策略域 `model.PrincipalGroup`（`mesh.PrincipalGroup`、`PutPrincipalGroup` / `DeletePrincipalGroup`），同步统一 `BindPolicy`、`AuthorizationPolicy`、`WorkloadID`、`NodeVersion`、`node.Enroll` 与 `ExplainAccess` 诊断码（`missing_authorization_policy`、`missing_bind_policy`）。
- **计划契约 v2 与旧格式守卫**：计划类型与能力升级为 `fastmesh.plan.v2` / `mesh.plan.v2`，不支持的发现类型在流式订阅与 `FetchSnapshot` 上统一返回 `codes.Unimplemented`；控制面在参选前校验 `StoreSchema`（`controller.ErrStoreSchema`），Node 在打开 `StateDir` 时校验 `layout.json`（`state.ErrUnsupportedStateFormat`），遇到无版本或不匹配状态立即以 `clean reset required` 快速失败。
- **内部解耦与鲁棒性加固**：端点记录（`Record`、`Decode`、`Deadline`）迁入 `internal/controller/endpoint`（解除对 `compiler` 的依赖）；`internal/controller/index` 按职责拆分并暴露 `TenantView.DecodedState()`；`sessionauth.Authenticator` 在缓存命中拒绝路径回源存储二次核验，消除密钥轮换后的写后读假拒绝；`Node.Start` 拆分 `starting`/`started` 状态并加锁初始化 `nodeID`/`conns`；`Node.Close` 延迟 `baseCancel()` 至排空完成后执行，保障 SPIRE 等 context 敏感身份源在排空期持续可用；`Controller.Serve` 首轮选主瞬时失败降级 Standby 自愈；注册令牌变更补齐前置 `requireLeader()`；`onboarding.Manager.PruneExpired` 改为分批条件删除（单轮上限 256，冲突单条回退）。
- **核心通信与存储**：嵌入式 SPIFFE mTLS TCP、HTTP 与 gRPC 及 `fastmesh.Version()`；托管 HTTPS CSR 入网（`node.Enroll`、`node.RenewEnrollment` 每次续期轮换 P-256 私钥并校验信任包连续性）与预置 mTLS 注册；`memory`、独占 `file` 与共享 `etcd` 存储后端（`TransactionLimiter`、分批 fenced `DeleteObjects`、背压 `WatchRevisions`）。

本版本仅支持全新部署：启动 `v0.4.0` 前必须清空控制面存储与全部节点的 `StateDir`。
不包含旧版计划投影、能力降级或无版本存储/状态兼容读取。协议版本 v2 与模块版本 v0.4.0 为相互独立的标识。

## 发版门禁

打标前需全部通过：单元与集成测试、竞态检测（`-race`）、`go vet`、独立消费模块冒烟测试
（`-tags=smoke`）、无跳过的真实 etcd 测试、fuzz 种子用例、无漂移的 protobuf 重新生成、
`v0.3.0` 跨版本拒绝矩阵验证以及漏洞扫描（`govulncheck`）。请复核变更 diff 与安全/恢复语义，
并在 [审查记录](review.md) 中记录本地验证结果；Linux 环境仍需由 CI 最终验证。

仅在通过上述门禁并创建 `v0.4.0` 标签后才视为发布完成。本文件与 `CHANGELOG.md` 本身不会自动
打标或发布模块。v0 阶段 Go API 仍可能演进，下游请固定具体发布标签。
