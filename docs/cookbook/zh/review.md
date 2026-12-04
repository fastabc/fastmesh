# v0.4.0 代码审查与验证记录

[English](../en/review.md) · [中文](review.md)

## 2026-12-04 五域收敛、16 包公开面守卫、v0.4.0 新能力与发版前加固

承接 `v0.4.0` 五域初版重构（`f91f00c` / `9753f60`），`v0.4.0` 各阶段完成了公开 API 收敛、
计划契约统一、内部包边界整理、流量治理、授权扩展、只读查询、SPIFFE 多信任域联邦与文档/包面门禁：

- **Phase 1（`531b205`）**：令牌管理内部化至 `internal/controller/onboarding`，公开 API 收敛为
  `controller.RegistrationTokenRequest`、`controller.EnrollmentTokenRequest`、`controller.TokenInfo`
  与 `controller.IssuedToken`，双路径共享 `OnboardingResult` 存储 Kind；主体组收敛为策略域
  `model.PrincipalGroup`（`mesh.PrincipalGroup`、`PutPrincipalGroup` / `DeletePrincipalGroup`）；
  同步更新 `devmesh`、`examples` 与 `.github/workflows/ci.yml`。
- **Phase 2（`f1472e6`）与 Plan v1 统一**：GA 前统一标准化为 `fastmesh.plan.v1` / `mesh.plan.v1`；
  Discovery 流式订阅与 `FetchSnapshot` 对不支持类型统一返回 `codes.Unimplemented`；新增控制面
  `StoreSchema` 守卫（`internal/controller/storeschema`）与节点 `StateDir` `layout.json` 守卫
  （`internal/node/state/open.go`，导出 `node.ErrUnsupportedStateFormat`），遇旧格式立即以
  `clean reset required` 失败退出，删除历史快照特判。
- **Phase 3（`0f9db39`、`9538936`）与内部包收敛**：端点存储记录（`Record`、`Decode`、`Deadline`）
  与 `grpc.go` 迁入 `internal/controller/endpoint`；过期清理并入 `internal/controller/index/expiry.go`；
  `compiler/compiler.go` 重命名为 `decode.go`，`onboarding/managed.go` 重命名为 `enrollment.go`
  （`EnrollmentIdentity`）；将计划签验（`internal/plansign`）、节点状态/流水线/控制客户端/熔断
  （`internal/node/{state,pipeline,control,breaker}`）与发现服务端（`internal/controller/discovery`，
  通过 `controller.DiscoveryConfig` 配置）统一收敛至 `internal/`；对齐 `NodeStatus.OnboardedAt`、
  可选 `ServicePort.Number` 与 `discovery.v1.Node.workload_id`（移除未使用的 `DiscoveryRequest.resource_names`）。
- **Phase 4（`56b5724`–`fcfcb18`）**：`sessionauth.Authenticator` 缓存命中拒绝路径回源对象存储
  复核；`Node.Start` 拆分 `starting`/`started` 状态并加锁初始化 `nodeID`/`conns`；`Node.Close`
  延迟 `baseCancel()` 至排空完成后（由 context 敏感 `spiffe.Source` 桩验证）；`Controller.Serve`
  首轮选主瞬时失败降级 Standby 自愈；注册令牌操作补齐 `requireLeader()`；
  `onboarding.Manager.PruneExpired` 改为分批条件删除（单轮上限 256，冲突单条回退）；归并历史碎片
  测试、统一示例令牌文件名为 `registration-token` 并清理 GoDoc 注释。
- **新特性交付（流量治理、授权扩展、只读查询与 SPIFFE 联邦）**：新增 `model.TrafficPolicy`
  （`mesh.TrafficPolicy`，超时、幂等重试、参数化异常摘除、Cell 亲和、灰度权重、`Endpoint.Cell`/`Labels`、
  `Plan.Cell`）；扩展 `model.AuthorizationPolicy` 支持 `GRPCMatch`、端口级 `ServicePort.RequiresL7`、
  `Action`（`ALLOW`/`AUDIT`/`DENY`，含 `node.AuditObserver` 与原始 TCP L7-DENY fail-closed）及
  `ExplainAccess` gRPC 与 `Audited`/`DeniedByPolicy`（`denied_by_policy`）；新增 Follower 安全的
  `ListServices`/`ListNodes`/`ListEndpoints`；新增 SPIFFE 多信任域联邦（`spiffe.BundleSet`、
  `SVID.FederatedBundles`、`SetFederatedBundles`、`FileSource.FederatedBundlePaths`、
  `SPIRESource.FederatedTrustDomains` 及最小权限 `model.TrustBundle` / `Plan.TrustBundles`）。
- **文档与发布门禁**：发布全新部署 [v0.4.0 迁移指南](../../migration-v0.4.0.md)，升级分级
  [权威词汇表](../../glossary.md)，同步更新 `CHANGELOG.md`、`README*.md`、`docs/cookbook/*`、
  `api/README.md` 与 `examples/*`，新增 16 包公开面守卫（`test/release/packages_test.go`），
  并扩展 `test/release/docs_test.go` 按语境陈旧术语守卫。

## 2026-12-03 存储事务边界、控制面扩展性、托管入网安全与数据面加固

承接 v0.2.0 清理基线（`78837d0`），Phase 0–3（`0c2d330`–`240d6ef`）与 `fastmesh.Version()`（`48ae051`）共解决 10 项缺陷与 7 项扩展性/易用性优化：

- **Phase 0（`0c2d330`）**：新增 `store.TransactionLimiter` 与 `store.ErrTransactionTooLarge`，在 etcd 预检 `MaxTxnOps-1` 并通过 `Controller.commitChanges` 按安全顺序分批提交；`DeleteService` 级联清理关联 `BindPolicy` 与 `AuthorizationPolicy`；`dataplane.Listener.acceptLoop` 对 `EMFILE` 等瞬时错误指数退避重试；`node.Listener.close` 尊重 `SetServing(false)`；`Controller.runElection` 独立于对账运行并输出结构化日志。
- **Phase 1（`62086e0`）**：端点续期改用按服务分片写时复制 `deadlineShards`（`BenchmarkIndexLeaseRenewal10kEndpoints`：`11,405 ns/op`、`16,116 B/op`、`42 allocs/op`，远低于 64 KiB/op 目标）；etcd `WatchRevisions` 改为阻塞背压，memory/file 扩大缓冲并暴露 `DroppedWatchEvents()`，`Index.consume` 批量合并应用；etcd `fencedObjectStore.DeleteObjects` 改为分批事务；`onboarding.Manager.PruneExpired` 按周期与最早过期时间节流；端点续期 `ServiceSpec` 与 `SessionAuth` `NodeObject` 热路径改读内存索引。
- **Phase 2（`e2dd2ea`）**：`node.RenewEnrollment` 每次续期轮换本地 P-256 私钥（`PendingKey` 先落盘防响应丢失），服务端 CAS 原子更新并仅在旧叶证书 `NotAfter` 前保留 `PreviousEnrollmentKey`，同时校验信任包重叠（可由 `AllowBundleReplacement` 放行）；预置注册响应返回 `tenant`，租户不匹配时快速失败；`Controller.Apply` 预校验悬空组与未知端口引用；共享令牌并发注册 CAS 冲突引入抖动退避。
- **Phase 3（`240d6ef`）**：`Controller.build` 1 秒时间量化并复用缓存 DSSE 签名（`BenchmarkResourceSameSecond`：`76.04 ns/op`、`0 B/op`、`0 allocs/op`）；心跳跳过已 NACK 版本但保留会话重授权；`plancache` 按租户索引实现 O(1) 旧纪元淘汰；数据面统一 `usable` / `needsDrainFallback` 熔断感知排空回退，`DialPlan` 单次加锁快照熔断器，`executionState` 预建 `outboundEndpoints` 实现 O(1) 放行（`BenchmarkAdmit512Endpoints`：`264.3 ns/op`）。
- **SDK 版本（`48ae051`）**：根目录新增基于 `runtime/debug.ReadBuildInfo()` 的 `fastmesh.Version()`。

全部包在 macOS arm64 / Go 1.27.4 下通过 `go vet ./...` 与 `go test -race ./...`。

## 2026-12-02–2026-12-03 架构收敛、示例重写与测试归并

承接 2026-11-29 深度审计，P0–P12（`ed2c250`）与 v0.2.0 清理 Phase 1–4 完成了控制面/数据面契约、示例、测试与文档收敛：

- **P0–P12 收敛（`ed2c250`）**：发现流收敛为单一全量签名流（`StreamAggregatedResources`）；`node.Open` 与 `node.New` 统一 `node.Option`；Node 内共享单一 `spiffe.X509Source` 并按需初始化 HTTP/1.1 与 h2c 传输；新增声明式 `Controller.Apply` 与 `ExplainAccess`；分离 `TopologyEpoch` 与 `Revision` 并引入不可变 `BindOwners` 索引；统一 `Cell`/`CellLabelKey` 命名与错误前缀。
- **Phase 1–4（`9bd6b8f`–`78837d0`）**：移除历史垫片与死代码；归并 153 个碎片测试文件；重写五场景示例矩阵并将冒烟套件迁移为纯 Go（`test/smoke`，验证零 etcd 传递依赖）；清理文档漂移并新增 `TestDocumentationNoStaleTerms`。

## 发布边界

2026-12-04 在 macOS arm64 和 Go 1.27.4 上完成 `go test ./...`、`go test -race ./...`、
`go vet ./...` 与五个冒烟场景验证；打标 `v0.4.0` 前同步执行真实 etcd 零跳过集成测试、
fuzz 种子回归、protobuf 无漂移重生成、`govulncheck` 以及 `v0.3.0` 跨版本拒绝矩阵验证。

Linux CI 在发布提交上使用固定镜像验证 etcd 集成测试。Fuzz 工作流执行更长时间的模糊测试。[发布指南](release.md)
