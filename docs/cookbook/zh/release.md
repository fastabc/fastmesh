# v0.4.0 发布说明

[English](../en/release.md) · [中文](release.md)

本版本完成 FastMesh 面向行业共识的五域正交架构一次性收敛（完整分级对照见
[权威词汇表](../../glossary.md)）与 16 个导出公共 Go 包面守卫，不保留历史兼容垫片；
GA 前统一保持 `fastmesh.plan.v1`（能力标识 `mesh.plan.v1`）计划契约，新增控制面存储与
节点本地状态目录的启动期版本守卫，并交付流量治理、授权扩展、Follower 安全只读查询与
SPIFFE 多信任域联邦能力。从 `v0.3.0` 升级仅支持全新部署，详见
[v0.4.0 迁移指南](../../migration-v0.4.0.md)。

## 包含内容

- **五域收敛与 16 包公开 API 守卫**：拆分为 `fastmesh.registration.v1.RegistrationService`、`fastmesh.endpoint.v1.EndpointRegistry` 与 `fastmesh.discovery.v1.Discovery`（`discovery.v1.Node.workload_id`，移除未使用的 `DiscoveryRequest.resource_names`）；将计划签验（`internal/plansign`）、节点状态/流水线/控制客户端/熔断（`internal/node/{state,pipeline,control,breaker}`）、发现服务端（`internal/controller/discovery`）与令牌管理（`internal/controller/onboarding`，`enrollment.go` / `EnrollmentIdentity`）全部收敛至 `internal/`；公开 `controller.DiscoveryConfig`、`controller.RegistrationTokenRequest`、`controller.EnrollmentTokenRequest`、`controller.TokenInfo`、`controller.IssuedToken`、`node.ErrRecoveryRequired`、`node.ErrStateTooLarge`、`node.ErrUnsupportedStateFormat`、`NodeStatus.OnboardedAt` 与可选 `ServicePort.Number`；主体组与策略统一为 `PrincipalGroup`、`BindPolicy`、`AuthorizationPolicy`、`WorkloadID`、`NodeVersion` 与 `node.Enroll`，并由 `test/release/packages_test.go` 守卫。
- **流量治理（`model.TrafficPolicy`、`mesh.TrafficPolicy`）**：正交的服务级/端口级 `Timeout`（`Connect`/`Request`/`PerTry`）、幂等 `Retry`（`MaxAttempts`、抖动退避、`RetryOn`、`IdempotentOnly` 默认 true）、参数化 `OutlierDetection`、`CellAffinity`（`PreferLocalCell`、`FailoverMinHealthy` P2C）与灰度 `Weights`（`Owner`/`MatchLabels`），配合 `Endpoint.Cell`/`Labels`、`Plan.Cell`、`PutTrafficPolicy`/`DeleteTrafficPolicy` 及声明式 `ServiceSpec.Traffic`/`PortTraffic`。
- **授权扩展与只读查询**：新增一等 `GRPCMatch`（`Service`、`Method`、`Methods`）、端口级 `ServicePort.RequiresL7`、可选 `Action`（`ALLOW` / `AUDIT` / `DENY`，默认拒绝、显式 `DENY` 优先于 `ALLOW`、`AUDIT` 通过 `node.AuditObserver` 纯观测、原始 TCP 上 L7-DENY 按 fail-closed 拒绝）、`ExplainAccess` gRPC 与 `Audited`/`DeniedByPolicy`（`denied_by_policy`）诊断，以及 Follower 安全的 `Controller.ListServices`、`ListNodes`、`ListEndpoints`。
- **SPIFFE 多信任域联邦**：新增 `spiffe.SVID.FederatedBundles`、`spiffe.BundleSet`、`spiffe.X509Source` 按信任域缓存校验与 `SetFederatedBundles`（本地信任域不可变、严格按信任域隔离 CA）、`workloadapi.FileSource.FederatedBundlePaths` 与 `SPIRESource.FederatedTrustDomains`，以及控制面 `model.TrustBundle`（`mesh.TrustBundle`、`PutTrustBundle`/`DeleteTrustBundle`、`MeshSpec.TrustBundles`）按最小权限投影至 `Plan.TrustBundles`。
- **计划契约 v1 与旧格式守卫**：GA 前保持 `fastmesh.plan.v1` / `mesh.plan.v1`，不支持的发现类型在流式订阅与 `FetchSnapshot` 上统一返回 `codes.Unimplemented`；控制面在参选前校验 `StoreSchema`（`controller.ErrStoreSchema`），Node 在打开 `StateDir` 时校验 `layout.json`（`node.ErrUnsupportedStateFormat`），遇到无版本或不匹配状态立即以 `clean reset required` 快速失败。
- **内部解耦与鲁棒性加固**：端点记录（`Record`、`Decode`、`Deadline`）与 `grpc.go` 迁入 `internal/controller/endpoint`；过期清理并入 `internal/controller/index/expiry.go`；`compiler/compiler.go` 重命名为 `decode.go`；`sessionauth.Authenticator` 在缓存命中拒绝路径回源存储二次核验；`Node.Start` 拆分 `starting`/`started` 状态并加锁初始化 `nodeID`/`conns`；`Node.Close` 延迟 `baseCancel()` 至排空完成后执行；`Controller.Serve` 首轮选主瞬时失败降级 Standby 自愈；注册令牌变更补齐前置 `requireLeader()`；`onboarding.Manager.PruneExpired` 分批条件删除。
- **核心通信与存储**：嵌入式 SPIFFE mTLS TCP、HTTP 与 gRPC 及 `fastmesh.Version()`；托管 HTTPS CSR 入网（`node.Enroll`、`node.RenewEnrollment` 每次续期轮换 P-256 私钥并校验信任包连续性）与预置 mTLS 注册；`memory`、独占 `file` 与共享 `etcd` 存储后端（`TransactionLimiter`、分批 fenced `DeleteObjects`、背压 `WatchRevisions`）。

本版本仅支持全新部署：启动 `v0.4.0` 前必须清空控制面存储与全部节点的 `StateDir`。
不包含无版本存储/状态兼容读取或 `v0.3.0` 线缆兼容垫片。协议版本 `v1` 与模块版本 `v0.4.0` 为相互独立的标识。

## 发版门禁

打标前需全部通过：单元与集成测试、竞态检测（`-race`）、`go vet`、独立消费模块冒烟测试
（`-tags=smoke`）、无跳过的真实 etcd 测试、fuzz 种子用例、无漂移的 protobuf 重新生成、
`v0.3.0` 跨版本拒绝矩阵验证以及漏洞扫描（`govulncheck`）。请复核变更 diff 与安全/恢复语义，
并在 [审查记录](review.md) 中记录本地验证结果；Linux 环境仍需由 CI 最终验证。

仅在通过上述门禁并创建 `v0.4.0` 标签后才视为发布完成。本文件与 `CHANGELOG.md` 本身不会自动
打标或发布模块。v0 阶段 Go API 仍可能演进，下游请固定具体发布标签。
