# FastMesh

[English](README.md) · [中文](README.zh.md)

FastMesh 是可嵌入 Go 应用的通信 SDK，提供经过 SPIFFE 身份认证的 TCP、HTTP 和 gRPC。
Controller 下发签名的发现与授权计划；业务流量在 Node 之间直连。

当前版本为 **v0.4.0**，只提供一个计划协议：`fastmesh.plan.v1`（能力标识 `mesh.plan.v1`）。
从 `v0.3.0` 升级仅支持全新部署（强制清空控制面存储与全部节点 `StateDir`），详见
[v0.4.0 迁移指南](docs/migration-v0.4.0.md)。以当前源码为准，Go 工具链版本见
[go.mod](go.mod)，运行时可通过 `fastmesh.Version()` 查询 SDK 版本。

## 架构与适用范围

FastMesh 适合能够显式接入通信 SDK 的 Go 服务，提供 SPIFFE mTLS、服务发现、
服务发布与消费授权，以及签名策略的本地恢复。Controller 协调入网注册、端点租约和
策略更新；应用之间的业务流量直接通信。

### 五域正交架构

FastMesh 将全部核心概念、Go API 与线缆协议收敛至五个正交领域，对齐 Envoy xDS、
Istio、SPIFFE / SPIRE、Consul、OpenZiti 与 Kubernetes 行业共识
（完整分级术语对照见[权威词汇表](docs/glossary.md)）：

```mermaid
flowchart LR
    subgraph D1["1. Identity & Onboarding (身份与入网域)"]
        E["Managed Enrollment<br/>HTTPS CSR · fmenroll.*<br/>node.Enroll / RenewEnrollment"]
        R["Node Registration<br/>gRPC mTLS · fmreg.*<br/>registration.v1.RegistrationService"]
    end

    subgraph D2["2. Session Auth (控制面会话鉴权域)"]
        SA["internal/controller/sessionauth<br/>Authenticator (mTLS SVID · Key · Tenant · Cell)"]
    end

    subgraph D3["3. Topology & Policy (拓扑与策略域)"]
        T["Topology<br/>Service · TrustBundle"]
        P["Policy<br/>PrincipalGroup · BindPolicy · AuthorizationPolicy · TrafficPolicy"]
    end

    subgraph D4["4. Endpoint Registry (端点注册域)"]
        ER["endpoint.v1.EndpointRegistry<br/>Endpoint Lease & Lifecycle"]
    end

    subgraph D5["5. Compilation & Discovery (编译与分发域)"]
        C["internal/controller/compiler<br/>Plan (fastmesh.plan.v1) + DSSE Snapshot"]
        DS["discovery.v1.Discovery<br/>StreamAggregatedResources / FetchSnapshot"]
    end

    E --> SA
    R --> SA
    SA --> ER
    SA --> DS
    T --> C
    P --> C
    ER --> C
    C --> DS
```

### 运行时拓扑

```mermaid
flowchart LR
    subgraph Control["控制面（不经过业务流量）"]
        direction TB
        subgraph Write["写入与状态"]
            direction LR
            Admin["宿主 / 运维<br/>Apply · Put* · List* · ExplainAccess"] --> Ctrl["Controller<br/>选主 · 对账 · 入网 HTTP"] --> Store["存储后端<br/>memory · file · etcd"]
        end
        subgraph Serve["编译与分发"]
            direction LR
            Idx["物化索引<br/>TenantView · CoW 截止时间"] --> Cache["PlanCache<br/>TopologyEpoch · 1s 签名"] --> RPC["控制面 gRPC<br/>Discovery · Registration · EndpointRegistry"]
        end
        Store -- "WatchRevisions" --> Idx
        Ctrl --> RPC
    end

    subgraph Data["数据面（应用间 mTLS 直连）"]
        direction TB
        N1["Node A（消费方）<br/>ApplyPipeline · P2C · 熔断 · O(1) 鉴权"]
        N2["Node B（提供方）<br/>mTLS Listener · L7 鉴权 · 端点租约"]
        N1 <-- "直连 SPIFFE mTLS<br/>TCP / HTTP / gRPC" --> N2
    end

    RPC -- "签名 fastmesh.plan.v1" --> N1
    RPC -- "签名 fastmesh.plan.v1" --> N2
    N2 -- "端点租约" --> RPC
```

Node 在发布执行状态前检查原始签名字节、接收方、有效期和 revision。
重启恢复会重新认证保存的策略，并保留原始截止时间。控制面断连时可继续使用
尚未过期的 last-good；过期策略不能授权新连接或 HTTP/gRPC 请求。
已建立的原始 TCP 连接不逐次读写重新鉴权，策略更新时会重新检查其 owner 权限。

| 能力 | 当前行为 |
| --- | --- |
| 身份、联邦与自动续期 | SPIFFE X.509-SVID mTLS，支持多信任域联邦（`spiffe.BundleSet`、`FederatedBundles`、`TrustBundle` 最小权限投影）以及一站式 `node.OpenEnrolled` + `node.WithAutoRenew` 后台轮换 |
| TCP 与本地桥接 | 运行于可插拔 `node.Transport`（`WithTransport`）之上，支持 P2C 选点（Cell 亲和与灰度权重）、异常摘除/熔断、连接超时、排空回退，以及面向非 Go 服务的 `ForwardInbound` / `ForwardOutbound` 本地 TCP 桥接 |
| HTTP | `HTTPClient` 与全网格 `MeshHTTPClient` / `MeshRoundTripper`（`*.mesh` 逻辑域名）、方法/路径授权（`ALLOW` / `AUDIT` / `DENY`）、`CallerFromContext`、`HeaderRoutes` 泳道分流、`RateLimit` 限流、超时与幂等重试 |
| gRPC | 内置 `fastmesh:///` 原生 Resolver（`round_robin` 多 SubConn 实时同步）、一等 `GRPCMatch` 授权、unary/streaming 治理（超时、重试、`RateLimit`、异常摘除反馈）及控制面扩展通道（`WithGRPCRegistrars` ↔ `ControlConn` / `InvokeControl` / `NewControlStream`） |
| 发现 | 完整签名 `fastmesh.plan.v1` 计划、ACK/NACK（心跳跳过已 NACK 版本）、端点租约、本地 `Endpoints` / `WatchService` / `DialInstance`、Follower 可读查询（`ListServices`/`ListNodes`/`ListEndpoints`）与重连退避 |
| 存储 | memory 易失；file 由单个 Controller 独占；共享 etcd 用于 HA（`TransactionLimiter`、背压监听、`StoreSchema` 版本守卫） |
| 观测 | Status、`CallerFromContext`、`AuditObserver` 与 Observer 回调；exporter 由应用提供 |

协议采用 `fastmesh.plan.v1`，通过单一全量签名发现流（`StreamAggregatedResources`）
下发计划，并以 `FetchSnapshot` 作为拉取兜底；不支持的计划类型统一返回 `codes.Unimplemented`。
`node` 和 `controller` 的生产包编译依赖不包含 etcd，由宿主选择具体存储后端；
根 Go 模块目前仍包含 etcd 适配器及相关测试。

入网与注册在同一事务中提交令牌使用次数、完整 Node 与 `OnboardingResult` 重试结果。
通过已有证书注册（`RegistrationService`）时，Node 在请求前持久化 `RegistrationRequestID`，
并校验服务端返回的租户，租户配置不匹配时立即快速失败。托管入网续期（`node.RenewEnrollment`）
每次均轮换本地 P-256 私钥并校验信任包连续性。Controller 在启动参选前校验 `StoreSchema` 标记，
Node 在打开独占 `StateDir` 时校验 `layout.json` 标记，遇到无版本或不匹配格式立即以
`node.ErrUnsupportedStateFormat`（`clean reset required`）拒绝启动（同时提供 `node.ErrRecoveryRequired`
与 `node.ErrStateTooLarge` 恢复/大小守卫错误）。签名计划 body 上限为 3 MiB，完整 mesh protobuf 响应为 4 MiB，
本地 snapshot/journal 解压 JSON 为 64 MiB。超限会拒绝新计划，last-good 的原始过期时间保持不变。
编译缓存默认保留最多 64 MiB 序列化拓扑，非进程总内存上限。

## 核心概念与对象

| 概念 / 对象 | 作用域 | 职责与生命周期 |
| --- | --- | --- |
| **Tenant（租户）** | 命名空间 | 隔离服务、主体组、策略规则、端点与编译计划（默认 `default`；`system` 保留给控制面元数据）。 |
| **Cell（控制面单元）** | 控制面分区 | 标识一组 Controller 部署分区（`fastmesh.io/cell` 标签）。Node 绑定到其接入时的 Cell，跨 Cell 访问会被会话鉴权拒绝。 |
| **EnrollmentToken（`fmenroll.*`）** | `system` 租户 | 通过 `CreateEnrollmentToken(EnrollmentTokenRequest)` 签发的托管 HTTPS CSR 入网短时单次凭据（`node.Enroll`）。 |
| **RegistrationToken（`fmreg.*`）** | `system` 租户 | 通过 `CreateRegistrationToken(RegistrationTokenRequest)` 签发的预置 mTLS 节点注册凭据（`RegistrationService.RegisterNode`），支持次数与有效期限制。 |
| **Node（节点）** | `system` 租户 | 已注册的进程级 Mesh 客户端，绑定 `NodeID`、SPIFFE `WorkloadID`、`Tenant`、`Cell`、`Intent`（`active`/`disabled`）及托管公钥 `EnrollmentKey`（轮换期保留 `PreviousEnrollmentKey`）。 |
| **Service（服务）** | 租户内 | 逻辑服务定义，声明命名端口（`tcp`、`http`、`grpc`）、可选逻辑端口号 `Number`（`omitempty`）以及服务级或端口级 `RequiresL7`。 |
| **PrincipalGroup（主体组）** | 租户内 | 策略域中的具名 SPIFFE `WorkloadID` 显式集合，可供 `BindPolicy` 和 `AuthorizationPolicy` 引用，在计划编译期展开。 |
| **BindPolicy（发布策略）** | 租户内 | 授予指定 `Principal`（单个 `WorkloadID` 或 `PrincipalGroup`）发布某 `Service` 端点的权限；随 `DeleteService` 自动级联删除。 |
| **AuthorizationPolicy（授权策略）** | 租户内 | 对源 `Principal` 消费某 `Service` 的行为执行 `ALLOW` / `AUDIT` / `DENY`（可细化到端口、HTTP 方法/路径或一等 `GRPCMatch` `Service`/`Method`/`Methods`）。默认拒绝，显式 `DENY` 优先于 `ALLOW`，纯观测 `AUDIT` 通过 `node.AuditObserver` 上报，原始 TCP 监听器上的 L7-DENY 采用 fail-closed 拒绝；随 `DeleteService` 自动级联删除。 |
| **TrafficPolicy（流量策略）** | 租户内 | 正交的服务级/端口级数据面策略，覆盖 `Timeout`（`Connect`/`Request`/`PerTry`）、幂等 `Retry`（`MaxAttempts`、抖动退避、`RetryOn`、`IdempotentOnly` 默认 true）、参数化 `OutlierDetection`、`CellAffinity`（`PreferLocalCell`、`FailoverMinHealthy` P2C）、灰度 `Weights`、`HeaderRoutes`（HTTP 泳道路由）与节点级 `RateLimit`。 |
| **TrustBundle（联邦信任包）** | 控制面 | 通过 `PutTrustBundle` / `DeleteTrustBundle` 或 `MeshSpec.TrustBundles` 管理的远端 SPIFFE 信任域根证书，按最小权限投影至 `Plan.TrustBundles`，严格按信任域隔离 CA。 |
| **Endpoint（实例端点）** | 租户内 | 通过 `EndpointRegistry` 管理的独立租约化实例记录（`Owner`、`InstanceID`、`Generation`、`Address`、`Cell`、`Labels`、`Serving`、`Terminating`、`LeaseExpiresAt`）及保留代际墓碑；纯续期不推进 `TopologyEpoch`。 |
| **Plan（`fastmesh.plan.v1`）** | 单节点 | 按接收方编译的签名 JSON header/topology 投影，包含 `Cell`、最小权限 `TrustBundles`、入站规则、出站合法 Owner、流量策略与存活端点，执行前须经原始 DSSE 字节验签。 |

## 快速运行

```sh
GOWORK=off go build -o /tmp/fastmesh-config ./examples/app-config
/tmp/fastmesh-config -role setup -dir /tmp/fastmesh-demo
/tmp/fastmesh-config -role controller -dir /tmp/fastmesh-demo/controller
```

看到 `controller-ready` 后，交付注册令牌，并在新终端启动独立配置服务：

```sh
cp /tmp/fastmesh-demo/controller/registration-token /tmp/fastmesh-demo/config-server/registration-token
cp /tmp/fastmesh-demo/controller/registration-token /tmp/fastmesh-demo/app-1/registration-token
cp /tmp/fastmesh-demo/controller/registration-token /tmp/fastmesh-demo/app-2/registration-token

/tmp/fastmesh-config -role config-server -dir /tmp/fastmesh-demo/config-server
```

等待 `config-server-ready`，在另外两个终端分别运行：

```sh
/tmp/fastmesh-config -role app -name app-1 -dir /tmp/fastmesh-demo/app-1 -http 127.0.0.1:8081
/tmp/fastmesh-config -role app -name app-2 -dir /tmp/fastmesh-demo/app-2 -http 127.0.0.1:8082
curl -fsS http://127.0.0.1:8081/config
```

setup 需要新目录，为四个进程生成各自独立的部署目录及有效期 24 小时的演示凭据。更新和部署方法见
[应用配置示例](examples/app-config/README.zh.md)。发布标签后可用
`go get github.com/fastabc/fastmesh@v0.4.0` 安装。

## 接入

### 无需预装证书即可入网

1. Controller 通过 `controller.WithEnrollment` 接入受信任的 SVID 签发方，
   并在宿主应用的 HTTPS 服务上挂载 `EnrollmentHandler()`。
2. 在活动 Controller 上调用 `CreateEnrollmentToken(ctx, controller.EnrollmentTokenRequest{...})`，
   指定节点名、租户和 SPIFFE 工作负载 ID。返回的 `IssuedToken` 携带单次有效的
   `fmenroll.*` 令牌，默认有效期 15 分钟。
3. 新主机调用 `node.Enroll`，传入入网 HTTPS 地址和令牌。Node 在本机
   生成并保存私钥。Controller 验证证书签名请求并注册节点，返回 SVID、
   Mesh 信任包和 Controller 连接配置。

```go
cfg, err := node.Enroll(ctx, node.EnrollmentOptions{
    URL:      "https://control.example.org/mesh/enroll",
    Token:    token,
    StateDir: stateDir,
})
if err != nil {
    return err
}
```

如果首次响应丢失，使用原状态目录重试即可在令牌有效期内找回同一个 Node。
入网完成后，重启时仅用 `StateDir` 调用 `node.Enroll` 即可恢复配置。
应用在 SVID 到期前调度 `node.RenewEnrollment`，用现有证书续期，无需重新签发令牌。
[Controller 和 HTTPS 配置](docs/cookbook/zh/integration.md)

### 启动 Node

如果部署时已准备好预置证书，在 Leader 上调用
`CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{...})` 签发 `fmreg.*`
注册令牌，并为 `node.Config` 提供 SPIFFE 身份源、Controller 地址及身份白名单、
信任域、租户、注册令牌和独占状态目录。

使用统一的 `node.Option`（如 `node.WithController`、`node.WithRegistrationToken`）
调用 `node.Open`，或调用 `node.New` 和 `Start`，通过 SPIFFE mTLS 连接 Controller
并应用签名计划。服务端使用 `Listen`、`ServeHTTP`、`ServeGRPC` 或 `NewGRPCServer`，
客户端使用 `Dial`、`HTTPClient` 或 `GRPCDialOptions`，退出时调用 `Close`。

Controller 通过声明式 `Apply` 或细粒度 `Put*` / `Delete*` 接口管理 `Service`、`PrincipalGroup`、
`BindPolicy`、`AuthorizationPolicy`、`TrafficPolicy` 与联邦 `TrustBundle`，提供 Follower 可读查询
（`ListServices`、`ListNodes`、`ListEndpoints`）以及 `ExplainAccess` 权限诊断（含 `Audited` 与
`DeniedByPolicy` / `denied_by_policy`）；提供方通过认证后的 `EndpointRegistry` API 注册独立 `Endpoint` 租约。应用用完 HTTP 客户端后
关闭空闲连接，共享身份源在使用它的 Node 全部停止后关闭；Observer 回调需要及时返回。

## 文档

| 内容 | 入口 |
| --- | --- |
| 五域架构与 Phase 1–3 扩展总览 | [架构设计（总览）](docs/architecture.md) · [Cookbook 架构设计](docs/cookbook/zh/architecture.md) |
| 五域术语与分级词汇表 | [权威词汇表](docs/glossary.md) |
| 从 v0.3.0 升级与新特性按需接入 | [迁移指南（v0.4.0）](docs/migration-v0.4.0.md) |
| 示例总览 | [七场景示例矩阵](examples/README.zh.md) |
| 30 秒快速上手（`*.mesh` + `CallerFromContext`） | [Quickstart](examples/quickstart/README.zh.md) |
| 应用配置分发 | [配置示例](examples/app-config/README.zh.md) |
| HTTP + gRPC 微服务 | [多协议微服务示例](examples/microservices/README.zh.md) |
| 托管入网、`OpenEnrolled` 与吊销 | [托管入网示例](examples/managed-enrollment/README.zh.md) |
| 观测回调 | [观测示例](examples/observability/README.zh.md) |
| 非 Go 服务本地 TCP 桥接 | [TCP 桥接示例](examples/tcp-bridge/README.zh.md) |
| 控制面扩展通道、`WithTransport` 与流量治理 | [扩展特性综合示例](examples/extensions/README.zh.md) |
| 配置与生命周期 | [接入指南](docs/cookbook/zh/integration.md) |
| 身份、授权、恢复 | [安全模型](docs/cookbook/zh/security.md) |
| 协议与代码生成 | [API](api/README.md) |
| 测试与 CI | [测试指南](docs/cookbook/zh/testing.md) |
| 发布要求 | [v0.4.0](docs/cookbook/zh/release.md) |
| 审查与验证记录 | [审查记录](docs/cookbook/zh/review.md) |

## 适用边界

FastMesh 是可嵌入的 Go SDK（针对存量或非 Go TCP 服务提供显式的 `ForwardInbound` / `ForwardOutbound` 本地桥接，而非内核/iptables 透明流量劫持）。授权支持 HTTP 方法/路径（含按路径段匹配的前缀）与一等 gRPC 服务/方法匹配（`GRPCMatch`）；流量治理支持服务级/端口级超时、幂等重试、异常摘除、Cell 亲和、灰度权重、HTTP `HeaderRoutes` 与节点级 `RateLimit`；query/body 授权条件与内核透明拦截不属于当前范围。Controller 高可用使用共享 etcd；内存存储易失，文件存储仅允许单个独占持有者。业务配置的校验、持久化和发布确认由应用负责，宿主可通过 `WithGRPCRegistrars` 与 `Node.ControlConn` 复用控制面 mTLS 会话承载业务 RPC。部署验证见[测试指南](docs/cookbook/zh/testing.md)，发布条件见[发布指南](docs/cookbook/zh/release.md)。

## 验证

```sh
export GOPROXY=direct
GOWORK=off go test ./...
GOWORK=off go test -race ./...
GOWORK=off go vet ./...
GOWORK=off go test -tags=smoke -v ./test/smoke
```

真实 etcd、性能基准与 fuzz 检查见[测试指南](docs/cookbook/zh/testing.md)。[MIT](LICENSE)。
