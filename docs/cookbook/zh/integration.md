# 接入指南

[English](../en/integration.md) · [中文](integration.md)

请使用 [go.mod](../../../go.mod) 中声明的 Go 版本。完整可运行程序位于
[快速上手](../../../examples/quickstart/README.zh.md)、[微服务（HTTP + gRPC）](../../../examples/microservices/README.zh.md)、
[应用配置分发](../../../examples/app-config/README.zh.md) 以及 [托管入网](../../../examples/managed-enrollment/README.zh.md)。
运行时可通过 `fastmesh.Version()` 获取当前链接的 SDK 模块版本。

## Node 接入

为 `node.Config` 提供 SPIFFE 身份源 `Identity`、可达的 `ControllerAddrs`、精确的
`AllowedControllerIDs` 白名单、以及用于会话鉴权的 `TrustDomain` 和 `Tenant`。首次注册使用
`RegistrationToken` 或 `RegistrationTokenFile`（`node.Open` 与 `node.New` 统一加载，`fmreg.*`）；
预置注册的 `RegistrationService.RegisterNode` 会返回令牌绑定的租户，若本地配置的 `Tenant`
不一致会立即快速失败，而不会无限期卡在启动阶段。每个 Node 必须使用独立的独占 `StateDir`（并发占用或混入无版本遗留文件会被 `layout.json`
校验以 `node.ErrUnsupportedStateFormat` 拒绝；恢复与大小限制对应 `node.ErrRecoveryRequired`
与 `node.ErrStateTooLarge`）。

使用 `node.Open(ctx, identity, opts...)`（或 `node.New(cfg, opts...)` 加 `Start(ctx)`）启动节点。
两者共享统一的 `node.Option` 类型（例如 `node.WithController`、`node.WithRegistrationTokenFile`、
`node.WithStateDir`、`node.WithObserver`，以及用于观测 `AUDIT` 策略命中的 `node.AuditObserver`）。
服务目标由 `node.ServiceRef{Service: ..., Port: ...}` 指定。若需跨信任域 SPIFFE 联邦，可通过
`workloadapi.FileSource.FederatedBundlePaths` 或 `SPIRESource.FederatedTrustDomains` 配置静态/SPIRE
联邦信任根；控制面下发的 `Plan.TrustBundles` 会自动同步至 `spiffe.X509Source.SetFederatedBundles`
并按信任域严格隔离 CA。
提供方使用 `Listen`、`ServeHTTP`、`ServeGRPC` 或 `NewGRPCServer`；消费方使用 `Dial`、
`HTTPClient` 或 `GRPCDialOptions`，按需通过 `WaitService` 等待端点可用。退出时务必关闭
Node 与客户端空闲连接。

- `ConnectTimeout` 约束单次建连与端点注销预算；
- `DialTimeout` 约束整体拨号超时；
- `DrainTimeout` 约束 `Listener.Close()` 与 `Node.Close()` 的优雅排空时间（含 `ServeHTTP` 与 `ServeGRPC`）。

`Listener.Close()` 严格尊重应用通过 `SetServing(false)` 设置的就绪状态，关闭期间不会将已标记
不可服务的实例重新宣告为 `Serving=true`。`Node.Close` 在整个排空阶段（广播 `Terminating`、
HTTP/gRPC `Shutdown`、`DeregisterEndpoint`）、`runtime.Shutdown` 与控制面连接关闭期间均保持
身份上下文存活，待排空完成后通过 `defer` 取消（确保 SPIRE 等 context 敏感的 `X509Source` 在
优雅停机期间持续可用）。阻塞的 Observer 回调仍可能超出排空超时，请确保回调及时返回。调用方拥有
`Identity` 生命周期；Node 会在应用停止后关闭本地状态目录。通配符监听地址必须同时配置具体的
`AdvertiseAddress`。

## Controller 接入

为 `controller.Config` 提供 `ID`、SPIFFE 身份、`TrustDomain`、`ObjectStore` 与 `LeaseStore`。
内置后端包括 `store/memory`、`store/file` 与 `store/etcd`。自定义对象存储后端必须提供一致
`View`、完整修订监听（`RevisionWatcher`）及注册所需的原子 fenced 对象事务，并使用
`store/storetest` 一致性套件（含 `RunLargeTransactionConformance`）验证。调用
`Serve(ctx, listener)` 启动服务。`Serve` 与 `Run` 在参与选主前会校验 `StoreSchema` 版本标记
（若检测到无版本或不匹配的旧存储，立即返回 `controller.ErrStoreSchema` 并提示
`clean reset required`）。

多 Controller 高可用请使用共享 etcd，并保持 `Cell` / `CellLabelKey` 配置一致，且对象与租约
使用同一后端。etcd 写入器（包括经 `store.NewMetered` 包装后）会在同一事务内校验 Leader 租约，
并通过 `TransactionLimiter` 暴露单事务变更上限（可通过 `etcd.Config.MaxTxnOps` 配置，默认 128）。
Leader 租约续约运行在独立 goroutine 中，与对账解耦。`memory` 与 `file` 仅面向单 Controller
独占运行。

请在创建存储的宿主应用中导入具体后端包；根模块保留 etcd 适配器与测试，但 `node` 与 `controller`
生产依赖图不包含 etcd，可通过 `GOWORK=off go list -deps .` 检查。

在 Leader 上可通过声明式 `Apply(ctx, spec)` 管理租户服务（含可选逻辑 `ServicePort.Number`
与服务/端口级 `RequiresL7`）、`PrincipalGroup`（主体组）、提供方（SPIFFE ID 或
`ProviderGroups` / `"group:<name>"`）、授权规则、流量策略（`ServiceSpec.Traffic` /
`PortTraffic`）与联邦信任包（`MeshSpec.TrustBundles`）（提交前校验主体组与端口引用，
超出后端事务上限时按安全顺序分批提交），也可使用 `PutService`、`PutPrincipalGroup`、
`PutBindPolicy`、`PutAuthorizationPolicy`、`PutTrafficPolicy` / `DeleteTrafficPolicy`、
`PutTrustBundle` / `DeleteTrustBundle` 与 `DeleteService`（级联删除该服务的端点、发布策略、
授权策略与流量策略）细粒度管理。`BindPolicy` 控制发布权限；`AuthorizationPolicy` 支持
`ALLOW` / `AUDIT` / `DENY`（默认拒绝、显式 `DENY` 优先于 `ALLOW`、`AUDIT` 通过
`node.AuditObserver` 纯观测、原始 TCP 上 L7-DENY 按 fail-closed 拒绝），支持端口、HTTP
方法/路径及一等 `GRPCMatch`（`Service`、`Method`、`Methods`）。`TrafficPolicy` 配置
`Timeout`（`Connect`/`Request`/`PerTry`）、幂等 `Retry`（`MaxAttempts`、抖动退避、`RetryOn`、
`IdempotentOnly` 默认 true）、参数化 `OutlierDetection`、`CellAffinity`（`PreferLocalCell`、
`FailoverMinHealthy`）与灰度 `Weights`（`Owner`/`MatchLabels`）。宿主 UI 或网关可直接调用
Follower 安全的只读查询 `ListServices`、`ListNodes`、`ListEndpoints`，并通过
`ExplainAccess(ctx, req)` 基于与计划编译一致的原子 `View` 规则进行 HTTP / gRPC 访问诊断
（返回 `allowed`、`denied_by_policy`、`missing_authorization_policy`、`missing_bind_policy`、
`l7_rule_mismatch` 及 `Audited` / `DeniedByPolicy` 字段）。提供方端点租约（含 `Endpoint.Cell`、
`Labels`）绑定到已入网 Node 与认证工作负载，续期不改变拓扑。

针对预置 mTLS 节点，在 Leader 上签发 `fmreg.*` 注册令牌：

```go
issued, err := mesh.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{
    Tenant: "acme",
    TTL:    time.Hour,
})
```

## 新节点托管入网（Managed Enrollment）

托管入网允许应用仅凭服务端认证的 HTTPS 端点与短有效期 `fmenroll.*` 令牌启动 Node。Node 在
本机生成 ECDSA P-256 私钥，Controller 签发指定 SPIFFE 身份并返回 Node ID、Controller 地址与
身份白名单、信任域、租户及 Mesh 信任包，后续控制面与数据面均使用 SPIFFE mTLS。

在 Controller 上通过 `controller.WithEnrollment(controller.EnrollmentConfig{Issuer: issuer})` 启用。
签发器可使用基于现有 CA 的 `spiffe.X509Issuer` 或自定义 `controller.SVIDIssuer`，其叶证书必须能
链接到 Controller `spiffe.Source` 的信任包。HA 部署中需在 `AllowedControllerIDs` 中列出全部
可信 Controller ID，并将入网请求路由到目标 `Cell` 的活跃 Leader。嵌入式 Controller 需设置
`Config.ControllerAddrs` 为对外宣告的 gRPC 地址。

将 `mesh.EnrollmentHandler()` 挂载到宿主的 HTTPS 服务，并配置与入网 URL 匹配的服务器证书。
该处理器接收 ECDSA P-256 CSR；为支持续期，请在监听器上配置 `tls.RequestClientCert` 并将真实
TLS 连接透传给处理器（首次 POST 无需客户端证书，续期证书由处理器使用 Mesh 信任包自行校验）。

宿主在调用 Leader 本地签发 API 前，必须先鉴权目标租户与工作负载身份：

```go
issued, err := mesh.CreateEnrollmentToken(ctx, controller.EnrollmentTokenRequest{
    Tenant:     "acme",
    NodeName:   "payments-01",
    WorkloadID: "spiffe://example.org/workload/payments",
})
```

安全交付 `issued.Raw`（零 TTL 默认 15 分钟）。可通过 `RevokeEnrollmentToken` 按 ID 吊销托管
令牌（预置注册令牌使用 `RevokeRegistrationToken`），对已入网节点则使用 `DisableNode` 或
`RevokeNode`。

在新主机上调用 `node.Enroll`，再将返回的配置传给 `node.New`：

```go
cfg, err := node.Enroll(ctx, node.EnrollmentOptions{
    URL:      "https://control.example.org/mesh/enroll",
    Token:    token,
    StateDir: stateDir,
})
if err != nil {
    return err
}
n, err := node.New(cfg)
```

HTTPS 客户端默认使用系统根证书，私有 HTTPS CA 请传入 `ServerRoots`。响应丢失重试时保持相同
`StateDir`，以便用原私钥找回已提交的节点。入网完成后，重启时仅需传入 `StateDir` 即可离线加载
配置。在当前 SVID 到期前由应用调度 `node.RenewEnrollment`；每次续期都会轮换为全新的本地 P-256
私钥并校验信任包重叠（除非显式设置 `AllowBundleReplacement`），运行中的身份源会在下次读取时自动
感知更新。

## 宿主扩展与可观测性

`controller.WithDiscovery(controller.DiscoveryConfig{...})` 与
`controller.WithGRPCRegistrars` 允许宿主配置发现流限额或在 Controller 的 gRPC 服务器上挂载
自定义服务。业务配置同步建议直接构建在 Mesh 传输之上（`Node.ServeHTTP` / `Node.HTTPClient`，
见[应用配置示例](../../../examples/app-config/README.zh.md)），Mesh 计划始终使用单一签名
`fastmesh.plan.v1` 契约。

Observer 回调必须尽快返回；指标导出器与业务状态由宿主应用提供，见
[观测示例](../../../examples/observability/README.zh.md)。
