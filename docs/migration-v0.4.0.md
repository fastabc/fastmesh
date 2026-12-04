# FastMesh v0.3.0 → v0.4.0 迁移指南

本文档说明如何将依赖 FastMesh `v0.3.0` 的 Go 应用、控制面宿主（如 `fastgate`）及本地或生产环境升级至 `v0.4.0`。Go 工具链基线为 `1.27.4`。术语和投产检查见[词汇表](glossary.md)和[发布指南](cookbook/zh/release.md)。

## 1. 升级策略：只支持全新部署（Clean Reset Required）

升级需要停机切换。全部 `v0.4.0` 控制面实例应使用同一套空存储，每个节点应使用各自独占的空 `StateDir`。从部署配置重建拓扑和策略，重新签发令牌，再由节点重新登记和发布端点。

- **计划类型**保持为 `fastmesh.plan.v1`，能力为 `mesh.plan.v1`（GA 前不升级至 v2）。签名计划中的身份字段改为 `header.workload_id`，控制面与节点必须同步升级。
- **控制面格式守卫**在 `Serve` 或 `Run` 参选前校验 `StoreSchema`（逻辑键 `system/StoreSchema/current`，数据为 `{"version":1}`）。空存储由控制面自动初始化。
- **节点格式守卫**在获得文件锁后校验 `layout.json`（`{"layout":1}`）。首次初始化只允许目录为空或仅有 `.lock`。两个标记均由 FastMesh 生成，切换时应使用空状态完成初始化。

### 启动报错与处置对照表

| 启动报错 / 返回码 | 触发原因 | 强制处置步骤 |
| --- | --- | --- |
| `controller: unsupported store schema; clean reset required`（`controller.ErrStoreSchema`） | 存储非空且缺少 `StoreSchema`，或标记无效。 | 按第 6 节停机并切换到空存储，启动控制面后重建配置。 |
| `state: unsupported state format: state dir layout ...; clean reset required`（`node.ErrUnsupportedStateFormat`） | 目录缺少 `layout.json` 且含有除 `.lock` 外的文件，或标记无效。 | 为节点切换到独占的空 `StateDir`，重新走 Registration 或 Enrollment。 |
| gRPC `codes.Unimplemented` | 客户端调用已移除的 RPC，或向 `StreamAggregatedResources` / `FetchSnapshot` 请求了不支持的 `type_url`。 | 检查客户端和服务端版本，并按第 3 节核对方法路径及类型。 |

## 2. Go SDK 代码迁移对照

### 2.1 领域模型与契约（`model`）

| v0.3.0 旧符号 / 字段 | v0.4.0 新符号 / 字段 | 说明 |
| --- | --- | --- |
| `"fastmesh.plan.v1"` / `"mesh.plan.v1"` | `"fastmesh.plan.v1"` / `"mesh.plan.v1"` | GA 前保持 v1 契约与能力标识，计划体字段同步更新，见第 3 节 |
| `model.WorkloadGroup` / `model.WorkloadGroupKind`（`mesh.WorkloadGroup`） | `model.PrincipalGroup` / `model.PrincipalGroupKind`（`mesh.PrincipalGroup`） | 移入策略域，避免与 Istio `WorkloadGroup`（VM 自动注册模板）语义冲突 |
| `model.BindGrant` / `model.BindGrantKind`（`mesh.BindGrant`） | `model.BindPolicy` / `model.BindPolicyKind`（`mesh.BindPolicy`） | 发布授权策略 |
| `BindGrant.Workload`（`json:"workload"`） | `BindPolicy.Principal`（`json:"principal"`） | 明确表达主体为单个 SPIFFE `WorkloadID` 或 `PrincipalGroup` |
| `model.ServiceAccess` / `model.ServiceAccessKind`（`mesh.ServiceAccess`） | `model.AuthorizationPolicy` / `model.AuthorizationPolicyKind`（`mesh.AuthorizationPolicy`） | 消费授权策略（默认拒绝，支持 `ALLOW`/`AUDIT`/`DENY` 与 `GRPCMatch`） |
| `Node.Workload`（`json:"workload"`） | `Node.WorkloadID`（`json:"workload_id"`） | 明确表达 SPIFFE 逻辑身份 |
| `NodeIdentity.Workload` | `NodeIdentity.WorkloadID` | 控制面会话身份三元组 |
| `Plan.Workload`（`json:"workload"`） | `Plan.WorkloadID`（`json:"workload_id"`） | 单节点执行计划主体身份（新增 `Plan.Cell` 与联邦 `Plan.TrustBundles`） |
| `NodeStatus.AgentVersion`（`json:"agent_version"`） | `NodeStatus.NodeVersion`（`json:"node_version"`） | 淘汰 `Agent` 称呼，统一为 `Node` |
| `NodeStatus.JoinedAt`（`json:"joined_at"`） | `NodeStatus.OnboardedAt`（`json:"onboarded_at"`） | 统一对齐 Onboarding 术语 |
| （新增） | `model.TrafficPolicy`、`model.TrustBundle`、`ServicePort.Number`、`ServicePort.RequiresL7`、`Endpoint.Cell`/`Labels` | 流量治理、多信任域联邦、可选逻辑端口号与端口级 L7 要求 |

### 2.2 控制面 API 与诊断码（`controller`）

| v0.3.0 旧 API / 包 / 诊断码 | v0.4.0 新 API / 包 / 诊断码 | 说明 |
| --- | --- | --- |
| 公共包 `controller/enrollment`（`enrollment.CreateRequest`、`enrollment.ManagedTokenRequest`、`enrollment.CreateResponse`） | 内部化至 `internal/controller/onboarding`；公共类型迁入 `controller`：`controller.RegistrationTokenRequest`、`controller.EnrollmentTokenRequest`、`controller.TokenInfo`、`controller.IssuedToken` | 消除 Registration 与 Enrollment 交叉命名，收敛公共 API 边界 |
| `c.CreateJoinToken(ctx, enrollment.CreateRequest)` | `c.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest) (controller.IssuedToken, error)` | 签发预置 mTLS 注册令牌（`fmreg.*`），前置 `requireLeader()` 校验 |
| （无独立封装） | `c.RevokeRegistrationToken(ctx, id)` | 在 Leader 上按 `IssuedToken.Token.ID` 吊销预置注册令牌 |
| `c.CreateEnrollmentToken(ctx, enrollment.ManagedTokenRequest)` | `c.CreateEnrollmentToken(ctx, controller.EnrollmentTokenRequest) (controller.IssuedToken, error)` | 签发托管 HTTPS CSR 入网令牌（`fmenroll.*`），仍通过 `c.RevokeEnrollmentToken(ctx, id)` 吊销 |
| `c.PutWorkloadGroup` / `c.DeleteWorkloadGroup` | `c.PutPrincipalGroup` / `c.DeletePrincipalGroup` | 管理策略主体组（`mesh.PrincipalGroup`） |
| `c.PutBindGrant` / `c.DeleteBindGrant` | `c.PutBindPolicy` / `c.DeleteBindPolicy` | 管理服务发布策略 |
| `c.PutServiceAccess` / `c.DeleteServiceAccess` | `c.PutAuthorizationPolicy` / `c.DeleteAuthorizationPolicy` | 管理服务消费授权策略 |
| `controller/admission`、`controller/discovery` | 收敛为 `internal/controller/sessionauth`、`internal/controller/registration`、`internal/controller/discovery`；发现配置通过 `controller.DiscoveryConfig` 传入 `controller.WithDiscovery` | 外部宿主无需直接依赖内部包；统一通过 `c.RegisterServices(gs)` 挂载 |
| `policy/{snapshot,verify,state,apply}`、`node/{control,breaker}` | 收敛为 `internal/plansign`、`internal/node/state`、`internal/node/pipeline`、`internal/node/control`、`internal/node/breaker`；状态哨兵错误由 `node` 包导出（`node.ErrRecoveryRequired`、`node.ErrStateTooLarge`、`node.ErrUnsupportedStateFormat`） | 公共包面收敛为 16 个受守卫的导出包 |
| `ExplainAccess` 原因码 `missing_bind_grant` / `missing_service_access` | `missing_bind_policy` / `missing_authorization_policy` / `denied_by_policy`（新增 `Audited`、`DeniedByPolicy` 与 gRPC 诊断支持） | 与策略对象名及 `AUDIT`/`DENY` 扩展完全对齐 |
| `MeshSpec.Groups` 元素类型 `[]model.WorkloadGroup` | `[]model.PrincipalGroup`（新增 `ServiceSpec.Traffic`、`PortTraffic`、`MeshSpec.TrustBundles`） | YAML/JSON 键名 `groups`、`provider_groups`、`AllowRule.Group` 保持不变 |
| （新增控制面接口） | `PutTrafficPolicy`/`DeleteTrafficPolicy`、`PutTrustBundle`/`DeleteTrustBundle`、Follower 可读查询 `ListServices`/`ListNodes`/`ListEndpoints` | 支持流量治理、联邦信任包与宿主只读查询 |

**Before（v0.3.0）：**

```go
tok, err := ctrl.CreateJoinToken(ctx, enrollment.CreateRequest{Tenant: "default"})
_ = ctrl.PutWorkloadGroup(ctx, model.WorkloadGroup{
	Tenant:  "default",
	Name:    "checkout",
	Members: []spiffeid.ID{ordersID},
})
_ = ctrl.PutBindGrant(ctx, model.BindGrant{
	Tenant:   "default",
	Name:     "payments-bind",
	Service:  "payments",
	Workload: model.Principal{ID: paymentsID},
})
_ = ctrl.PutServiceAccess(ctx, model.ServiceAccess{
	Tenant:  "default",
	Name:    "orders-to-payments",
	Service: "payments",
	Source:  model.Principal{Group: "checkout"},
})
```

**After（v0.4.0）：**

```go
tok, err := ctrl.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: "default"})
_ = ctrl.PutPrincipalGroup(ctx, model.PrincipalGroup{
	Tenant:  "default",
	Name:    "checkout",
	Members: []spiffeid.ID{ordersID},
})
_ = ctrl.PutBindPolicy(ctx, model.BindPolicy{
	Tenant:    "default",
	Name:      "payments-bind",
	Service:   "payments",
	Principal: model.Principal{ID: paymentsID},
})
_ = ctrl.PutAuthorizationPolicy(ctx, model.AuthorizationPolicy{
	Tenant:  "default",
	Name:    "orders-to-payments",
	Service: "payments",
	Source:  model.Principal{Group: "checkout"},
})
```

沿用原有声明式配置时，将 Go 代码中的 `MeshSpec.Groups` 元素类型换成 `model.PrincipalGroup`。`groups`、`providers`、`provider_groups` 和 `allow` 的 YAML/JSON 键可直接沿用。`Apply` 会按租户对齐服务、主体组、发布与授权策略、流量策略和信任包，并删除这些类型中未出现在配置里的对象。切换前应把需要保留的对象纳入完整配置，或统一用 `Put*` 重建。

使用新增策略能力时，按实际接入点核对配置。

- **授权**。现有规则省略 `Action` 时仍为 `ALLOW`，没有匹配的放行规则时默认拒绝。匹配的 `DENY` 优先于 `ALLOW`，`AUDIT` 只记录。声明式规则可用 `action`、`grpc_service` 和 `grpc_method` 或 `grpc_methods`。端口启用 `requires_l7` 后，应通过 `node.ServeHTTP` 或 `node.ServeGRPC` 接入相应协议。
- **流量治理**。在 `ServiceSpec.Traffic` 配置服务级策略，在 `ServiceSpec.PortTraffic` 按端口名配置覆盖，也可用 `PutTrafficPolicy` 独立管理。开启重试后应验证实际 HTTP/gRPC 请求的重试行为，重试配置的 `IdempotentOnly` 默认开启。
- **联邦**。用 `MeshSpec.TrustBundles` 或 `PutTrustBundle` 为租户配置对端信任域的 DER CA 证书。控制面把所需的数据面信任包投影到已签名的计划。跨信任域连接控制面时，还要在节点初始身份源配置控制面信任根，使节点能建立连接并验证首份计划。

### 2.3 Node SDK 与状态查询（`node`）

| v0.3.0 旧 API / 字段 | v0.4.0 新 API / 字段 | 说明 |
| --- | --- | --- |
| `node.Join(ctx, opts)` | `node.Enroll(ctx, opts)` | 托管 HTTPS CSR 入网，与 `node.RenewEnrollment` 成对 |
| `EnrollmentOptions.AgentVersion` | `EnrollmentOptions.NodeVersion` | 节点版本号 |
| `Config.JoinToken` / `Config.JoinTokenFile` | `Config.RegistrationToken` / `Config.RegistrationTokenFile` | 预置 mTLS 节点注册令牌 |
| `node.WithJoinToken` / `node.WithJoinTokenFile` | `node.WithRegistrationToken` / `node.WithRegistrationTokenFile` | `node.Open` / `node.New` 统一选项 |
| `node.Status.Workload` | `node.Status.WorkloadID` | 节点运行态 SPIFFE 身份字段 |

**Before（v0.3.0）：**

```go
// 托管入网
cfg, err := node.Join(ctx, node.EnrollmentOptions{
	URL:          enrollURL,
	Token:        token, // fmjoin.*
	StateDir:     stateDir,
	AgentVersion: "1.0.0",
})

// 预置证书注册
n, err := node.Open(ctx, identity,
	node.WithController(addr, controllerID),
	node.WithJoinToken(regToken), // fmboot.*
	node.WithStateDir(stateDir),
)
```

**After（v0.4.0）：**

```go
// 托管入网
cfg, err := node.Enroll(ctx, node.EnrollmentOptions{
	URL:         enrollURL,
	Token:       token, // fmenroll.*
	StateDir:    stateDir,
	NodeVersion: "1.0.0",
})

// 预置证书注册
n, err := node.Open(ctx, identity,
	node.WithController(addr, controllerID),
	node.WithRegistrationToken(regToken), // fmreg.*
	node.WithStateDir(stateDir),
)
```

## 3. 线缆协议（gRPC / Protobuf）迁移

| 变更项 | v0.3.0 | v0.4.0 |
| --- | --- | --- |
| 端点租约服务 | `fastmesh.catalog.v1.Catalog`（`api/catalog/v1`） | `fastmesh.endpoint.v1.EndpointRegistry`（`api/endpoint/v1`） |
| 端点租约响应字段 | `EndpointLease.owner` | `EndpointLease.owner_workload_id` |
| 预置节点注册服务 | `fastmesh.discovery.v1.Bootstrap/Register` | `fastmesh.registration.v1.RegistrationService/RegisterNode`（`api/registration/v1`） |
| 注册请求字段 | `RegisterRequest.join_token`、`agent_version` | `RegisterNodeRequest.registration_token`、`node_version` |
| 增量发现与节点标识 | `Discovery.DeltaAggregatedResources`、`DiscoveryRequest.resource_names` | 已删除增量 RPC 与未使用字段；`discovery.v1.Node` 统一使用 `workload_id`，仅保留 `StreamAggregatedResources` 与 `FetchSnapshot` |
| 计划资源类型与能力 | `fastmesh.plan.v1` / `mesh.plan.v1` | `fastmesh.plan.v1` / `mesh.plan.v1`（GA 前保持 v1；计划体字段与服务路径已升级） |

若宿主服务在自定义 gRPC 拦截器或白名单中按方法路径匹配，请同步更新路径前缀：

- `/fastmesh.catalog.v1.Catalog/*` → `/fastmesh.endpoint.v1.EndpointRegistry/*`
- `/fastmesh.discovery.v1.Bootstrap/Register` → `/fastmesh.registration.v1.RegistrationService/RegisterNode`

## 4. 存储 Kind、令牌与本地状态迁移

1. **控制面系统租户 Kind 与令牌前缀**：
   - 预置注册令牌：`JoinToken` + `fmboot.*` → `RegistrationToken` + `fmreg.*`
   - 托管入网令牌：`JoinToken` + `fmjoin.*` → `EnrollmentToken` + `fmenroll.*`
   - 幂等入网结果：`NodeRegistration` → `OnboardingResult`（预置注册与托管入网共用）
   - 存储格式版本标记：新增 `StoreSchema`（key `system/StoreSchema/current`，`{"version":1}`）
   - `Node` 记录字段：`workload` → `workload_id`、`agent_version` → `node_version`、`joined_at` → `onboarded_at`
   - 联邦信任包：新增 `mesh.TrustBundle`
   - 尚未使用的旧令牌无法在 `v0.4.0` 控制面兑换，升级后须重新签发。
2. **控制面应用租户 Kind**：
   - `mesh.WorkloadGroup` → `mesh.PrincipalGroup`
   - `mesh.BindGrant`（`workload` 字段）→ `mesh.BindPolicy`（`principal` 字段）
   - `mesh.ServiceAccess` → `mesh.AuthorizationPolicy`
   - 新增 `mesh.TrafficPolicy`；`mesh.Service`、`mesh.Endpoint` 保持不变
3. **节点本地状态目录（`StateDir`）**：
   - 新增布局版本标记 `layout.json`（`{"layout":1}`），由 `internal/node/state` 在加锁后校验或初始化；除 `.lock` 外的任意遗留文件都会触发 `node.ErrUnsupportedStateFormat`（`clean reset required`）。
   - 预置注册幂等请求文件：`enrollment.json` → `registration.json`（方法 `EnrollmentRequestID` → `RegistrationRequestID`）。
   - 托管入网凭证文件：`enrollment-identity/credentials.json`（实现文件 `internal/node/state/enrollment_identity.go`）。
   - 示例目录中多进程演示令牌文件名由 `join-token` 统一改为 `registration-token`。

## 5. 宿主集成方（如 `fastgate`）切换清单

### 后端切换

- 移除对已内部化包（`controller/enrollment`、`controller/admission`、`controller/discovery`、`policy/{snapshot,verify,state,apply}`、`node/{control,breaker}`）的直接导入，改用 `controller.RegistrationTokenRequest`、`controller.EnrollmentTokenRequest`、`controller.IssuedToken`、`controller.DiscoveryConfig`、`node.ErrUnsupportedStateFormat` 及 `c.RegisterServices(gs)`。
- 替换控制面调用：`CreateJoinToken` → `CreateRegistrationToken`、`PutWorkloadGroup` / `DeleteWorkloadGroup` → `PutPrincipalGroup` / `DeletePrincipalGroup`、`PutBindGrant` / `DeleteBindGrant` → `PutBindPolicy` / `DeleteBindPolicy`、`PutServiceAccess` / `DeleteServiceAccess` → `PutAuthorizationPolicy` / `DeleteAuthorizationPolicy`；可接入新只读查询 `ListServices` / `ListNodes` / `ListEndpoints`、`PutTrafficPolicy` / `DeleteTrafficPolicy` 及 `PutTrustBundle` / `DeleteTrustBundle`。
- 替换模型、诊断码与协议引用：`model.WorkloadGroup` → `model.PrincipalGroup`、`model.BindGrant` → `model.BindPolicy`（`.Workload` → `.Principal`）、`model.ServiceAccess` → `model.AuthorizationPolicy`、`Node.Workload` → `Node.WorkloadID`、`NodeStatus.JoinedAt` → `NodeStatus.OnboardedAt`、`api/catalog/v1` → `api/endpoint/v1`、`node.Join` → `node.Enroll`、`missing_bind_grant` → `missing_bind_policy`、`missing_service_access` → `missing_authorization_policy`（新增 `denied_by_policy`）。
- 如直接操作存储对象 Kind，同步更新为 `mesh.PrincipalGroup`、`mesh.BindPolicy`、`mesh.AuthorizationPolicy`、`mesh.TrafficPolicy`、`mesh.TrustBundle`、`RegistrationToken`、`EnrollmentToken`、`OnboardingResult`、`StoreSchema`。

### Web UI 术语对齐

- 导航与资源视图：统一为 **主体组（Principal Groups）**、**发布策略（Bind Policies）**、**授权策略（Authorization Policies）**、**端点注册表（Endpoints）**，不再使用“目录（Catalog）”“工作负载组（WorkloadGroup）”或“准入（Admission）”。
- 令牌签发表单：明确区分为 **托管入网令牌（Enrollment Token，`fmenroll.*`）** 与 **预置注册令牌（Registration Token，`fmreg.*`）**。
- 节点详情字段：将 `AgentVersion` / `Workload` 标签同步为 `NodeVersion` 与 `WorkloadID`。

## 6. v0.4.0 可选新特性按需接入指南（Phase 1–3）

以下特性均为**完全向后兼容、按需启用（Opt-in）**的能力扩展，不改变 `fastmesh.plan.v1` / `mesh.plan.v1` 契约或 `layout.json` 格式。宿主应用（如 `fastgate`）和业务服务可根据自身演进节奏选择是否接入，未接入时现有 `node.Open`、`HTTPClient`、`GRPCDialOptions` 与 `Listen`/`Dial` 行为保持不变。

### 6.1 特性选择矩阵

| 阶段 | 特性 | 核心 API | 适用场景 | 接入方式 |
| --- | --- | --- | --- | --- |
| Phase 1 | 一站式托管入网与后台自动续期 | `node.OpenEnrolled`、`node.WithAutoRenew`、`node.AutoRenewConfig` | 替代手写 `Enroll` + 定时 `RenewEnrollment` 循环 | 可选替换 `Enroll`+`New`+`Start` |
| Phase 1 | 全网格 `*.mesh` HTTP 客户端 | `Node.MeshHTTPClient`、`Node.MeshRoundTripper` | 网关/反向代理（如 `httputil.ReverseProxy`）或跨多服务统一 HTTP 调用 | 按需替代逐服务 `HTTPClient(ref)` |
| Phase 1 | 原生 gRPC Resolver 与流式治理 | `Node.GRPCDialOptions(ref)`（自动启用 `fastmesh:///` 与 `round_robin`） | 多实例 gRPC 负载均衡、流式 RPC 超时/限流/异常摘除 | **自动生效**（使用 `grpc.NewClient("fastmesh:///...", n.GRPCDialOptions(ref)...)` 即可） |
| Phase 2 | 本地端点视图与精准实例拨号 | `Node.Endpoints`、`Node.WatchService`、`Node.DialInstance` | 一致性哈希、有状态分片路由、本地服务观测 | 按需调用（纯本地已验签计划快照，不访问控制面） |
| Phase 2 | 调用方身份上下文增强 | `node.CallerFromContext(ctx)`、`node.CallerInfo` | HTTP/gRPC 服务端审计日志、租户/信任域业务判定 | 按需替换或补充 `PeerFromContext` |
| Phase 2 | HTTP Header 泳道/灰度路由 | `model.TrafficConfig.HeaderRoutes`（`model.HeaderRoute`） | 按 `x-lane` / `x-canary` 等 Header 精准路由至指定 `Owner` 或 `MatchLabels` | 在 `TrafficPolicy` / `ServiceSpec.Traffic` 中按需配置 |
| Phase 2 | 节点级令牌桶限流 | `model.TrafficConfig.RateLimit`（`model.RateLimitPolicy`）、`node.ErrRateLimited` | 出站 HTTP / gRPC 保护下游防过载 | 在 `TrafficPolicy` / `ServiceSpec.Traffic` 中按需配置 |
| Phase 3 | 轻量本地 TCP 桥接 | `Node.ForwardInbound`、`Node.ForwardOutbound`、`node.Tunnel` | 将存量或非 Go TCP 服务（Redis/DB/Python 等）透明接入 SPIFFE mTLS | 按需启用，纳入 `Node.Close()` 自动排空 |
| Phase 3 | 控制面 App 扩展通道 | `controller.WithGRPCRegistrars`、`controller.PeerIDFromContext`、`(*Controller).AuthorizeNode`、`Node.ControlConn` / `InvokeControl` / `NewControlStream` | 宿主控制面（如 `fastgate`）复用 mTLS 会话承载业务配置、Feature Flag 或指令下发 | 按需注册自定义 gRPC 服务，不污染 `fastmesh.plan.v1` |
| Phase 3 | 可插拔底层传输抽象 | `node.Transport`、`Config.Transport`、`node.WithTransport` | 对接 WireGuard/Overlay、跨 NAT 中继或纯内存 `net.Pipe` 测试 | 按需注入，默认标准库 TCP；上层 mTLS/Owner/熔断 100% 强制执行 |

### 6.2 典型按需接入示例

**1. 托管入网一键启动并自动续期（Phase 1）**

```go
n, err := node.OpenEnrolled(ctx, node.EnrollmentOptions{
	URL:         enrollURL,
	Token:       token, // 重启时可留空，自动从 StateDir 离线重载
	StateDir:    stateDir,
	ServerRoots: serverRoots,
}, node.WithAutoRenew(node.AutoRenewConfig{
	OnRenew: func(err error) { /* 上报续期指标或日志 */ },
}))
```

**2. 全网格 `*.mesh` 统一 HTTP 客户端与调用方上下文（Phase 1 & 2）**

```go
// 消费方：同一客户端按域名路由到任意已授权服务
client := n.MeshHTTPClient(node.WithHTTPVersion(node.HTTP1))
defer client.CloseIdleConnections()
resp, err := client.Get("http://payments.mesh/pay/order-1") // 或 http://http.payments.mesh/... / http://payments.mesh:8443/...

// 提供方：在 ServeHTTP / ServeGRPC 中读取完整调用方元数据
if caller, ok := node.CallerFromContext(r.Context()); ok {
	log.Printf("caller=%s td=%s svc=%s/%s", caller.WorkloadID, caller.TrustDomain, caller.Service.Service, caller.Service.Port)
}
```

**3. 精准实例发现、Header 路由与出站限流（Phase 2）**

```go
// 在 TrafficPolicy 中按需追加 HeaderRoutes 与 RateLimit
traffic := &model.TrafficConfig{
	HeaderRoutes: []model.HeaderRoute{{
		Header:      "X-Lane",
		Exact:       "canary",
		MatchLabels: map[string]string{"lane": "canary"},
	}},
	RateLimit: &model.RateLimitPolicy{RequestsPerSecond: 100, Burst: 20},
}

// 本地监听端点变化并按实例 ID 精准拨号（例如一致性哈希）
eps := n.Endpoints(ref)
conn, err := n.DialInstance(ctx, ref, eps[0].InstanceID)
```

**4. 非 Go TCP 服务本地桥接（Phase 3）**

```go
// 提供方：将本机 127.0.0.1:5432 通过 SPIFFE mTLS 暴露为 Mesh 服务
inTunnel, err := serverNode.ForwardInbound(ctx, ref, "127.0.0.1:5432")
defer inTunnel.Close()

// 消费方：监听本机回环地址并经 SPIFFE mTLS 转发至远端 Mesh 服务
outTunnel, err := clientNode.ForwardOutbound(ctx, "127.0.0.1:15432", ref)
defer outTunnel.Close()
```

**5. 控制面宿主自定义 gRPC 扩展与可插拔传输（Phase 3）**

```go
// 控制面侧：挂载自定义 gRPC 服务并复用 FastMesh 节点会话校验
ctrl, err := controller.New(cfg, controller.WithGRPCRegistrars(func(gs *grpc.Server) {
	myconfigpb.RegisterAppConfigServer(gs, mySvc)
}))
// 在 mySvc handler 内：
peerID, err := controller.PeerIDFromContext(ctx)
nodeRec, err := ctrl.AuthorizeNode(ctx, req.GetNodeId())

// 节点侧：复用既有 SPIFFE mTLS 会话与多 Controller 故障切换（不暴露底层 Close）
appCfgClient := myconfigpb.NewAppConfigClient(n.ControlConn())
// 或直接调用 n.InvokeControl(ctx, "/pkg.AppConfig/GetFlag", req, &resp)

// 可插拔底层传输（如 WireGuard / Overlay / 跨 NAT 中继）
n, err := node.Open(ctx, identity, node.WithController(addr, ctrlID), node.WithTransport(myOverlayTransport))
```

## 7. 升级与验证步骤

1. **更新依赖并修改调用代码**：参照第 2–3 节更新 Go 导入路径、方法名、结构体字段与诊断码（并按第 6 节按需接入新特性），执行 `go vet ./...` 确认编译零错误。
2. **停止全部 `v0.3.0` 进程并强制清空状态**：
   - 停止所有 `v0.3.0` 节点与控制面。
   - **强制清空控制面存储**（导出声明式 `MeshSpec` 以便重建），确保升级后的 `v0.4.0` 控制面在空存储上初始化 `StoreSchema`。
   - **强制清空全部节点的 `StateDir`**（确认目录仅供对应 Node 独占，无残留文件）。
3. **启动 `v0.4.0` 控制面与节点**：启动控制面并通过 `Controller.Apply` 或 `Put*` 重建服务、主体组与策略；重新签发 `fmreg.*` 或 `fmenroll.*` 令牌并启动 `v0.4.0` 节点。
4. **运行完整校验**：

```bash
export GOPROXY=direct
GOWORK=off go vet ./...
GOWORK=off go test -race ./...
```
