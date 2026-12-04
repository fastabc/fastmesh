# FastMesh 架构设计（v0.4.0+）

> 双语延伸阅读：[Cookbook 架构设计（中文）](cookbook/zh/architecture.md) · [Architecture (English)](cookbook/en/architecture.md) · [权威词汇表](glossary.md)

FastMesh 是可嵌入 Go 应用的轻量级零信任通信 SDK，由两个运行时主体构成：嵌入在每个业务进程中的 **Node**，以及负责策略协调与计划分发的 **Controller**。Controller 始终位于业务数据路径之外，不转发应用流量。

## 1. 五域正交架构

FastMesh 将全部领域模型、Go API 与线缆协议收敛至五个正交域，并保持单一计划契约 `fastmesh.plan.v1`（能力标识 `mesh.plan.v1`）与节点状态布局 `{"layout":1}` 不受宿主扩展污染：

```mermaid
flowchart LR
    subgraph D1["1. Identity & Onboarding（身份与入网域）"]
        E["Managed Enrollment<br/>HTTPS CSR · fmenroll.*<br/>node.Enroll / OpenEnrolled / WithAutoRenew"]
        R["Node Registration<br/>gRPC mTLS · fmreg.*<br/>registration.v1.RegistrationService"]
    end

    subgraph D2["2. Session Auth（控制面会话鉴权域）"]
        SA["internal/controller/sessionauth<br/>Authenticator · PeerIDFromContext · AuthorizeNode"]
    end

    subgraph D3["3. Topology & Policy（拓扑与策略域）"]
        T["Topology<br/>Service · TrustBundle"]
        P["Policy<br/>PrincipalGroup · BindPolicy · AuthorizationPolicy · TrafficPolicy"]
    end

    subgraph D4["4. Endpoint Registry（端点注册域）"]
        ER["endpoint.v1.EndpointRegistry<br/>Endpoint Lease & Lifecycle"]
    end

    subgraph D5["5. Compilation & Discovery（编译与分发域）"]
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

## 2. 运行时拓扑与扩展层次

```mermaid
flowchart TB
    subgraph Control["控制面（不经过业务流量）"]
        Admin["宿主 / 运维<br/>Apply · Put* · List* · DeleteService · ExplainAccess"]
        Ctrl["Controller<br/>异步选主续约 · 过期对账 · 托管入网 HTTP"]
        Idx["内存物化索引<br/>TenantView · 按服务分片 CoW 截止时间 · NodeObject"]
        Cache["PlanCache<br/>TopologyEpoch · O(1) 按租户淘汰 · 1s 签名缓存"]
        RPC["控制面 gRPC<br/>Discovery · RegistrationService · EndpointRegistry<br/>+ 宿主自定义服务（WithGRPCRegistrars）"]
        Store["存储后端<br/>memory · file · etcd（TransactionLimiter + WatchRevisions）"]
        Admin --> Ctrl
        Ctrl --> Store
        Store -- "WatchRevisions（背压流控）" --> Idx
        Idx --> Cache
        Cache --> RPC
        Ctrl --> RPC
    end

    subgraph Data["数据面（应用间直连 SPIFFE mTLS）"]
        N1["Node A（消费方）<br/>MeshHTTPClient (*.mesh) · fastmesh:/// gRPC Resolver<br/>Endpoints / WatchService / DialInstance · ForwardOutbound<br/>P2C · HeaderRoutes · RateLimit · Breaker · WithTransport"]
        N2["Node B（提供方）<br/>mTLS Listener · CallerFromContext · ForwardInbound<br/>HTTP/gRPC L7 鉴权（ALLOW/AUDIT/DENY）· 端点租约 · WithTransport"]
        N1 <-- "可插拔底层传输（默认 TCP / Overlay）<br/>之上强制 SPIFFE mTLS" --> N2
    end

    RPC -- "签名 fastmesh.plan.v1" --> N1
    RPC -- "签名 fastmesh.plan.v1" --> N2
    N1 -. "ControlConn / InvokeControl / NewControlStream" .-> RPC
    N2 -- "Register / Renew / SetServing" --> RPC
```

## 3. 核心运行流程

1. **入网与自动续期（Onboarding & Auto-Renew）**：
   - 预置证书模式通过 `RegistrationService.RegisterNode`（`fmreg.*` 令牌）完成 mTLS 注册并校验租户一致性。
   - 托管入网模式通过 `node.Enroll` / `controller.WithEnrollment`（`fmenroll.*` 令牌）完成 HTTPS CSR 签发，并在每次 `node.RenewEnrollment` 时轮换本地 P-256 私钥。
   - 应用可直接调用 `node.OpenEnrolled(ctx, enrollOpts, opts...)` 一站式完成首次入网或离线重载、启动 Node 并自动开启后台 SVID 续期（可通过 `node.WithAutoRenew(AutoRenewConfig)` 自定义续期阈值、退避参数与 `OnRenew` 回调，或显式 `Disabled: true`）。
2. **一致索引与计划编译（Indexing & Compilation）**：
   - Controller 参选前先校验 `StoreSchema`（`system/StoreSchema/current`），通过 `WatchRevisions` 维护内存物化索引 `TenantView`；纯端点续期仅更新按服务分片的写时复制 `deadlineShards`，不推进 `TopologyEpoch`。
   - `PlanCache` 按接收方编译服务绑定、入站规则（`ALLOW` / `AUDIT` / `DENY`，含 HTTP 与 `GRPCMatch`）、合法 Owner、正交 `TrafficPolicy`（含超时、幂等重试、异常摘除、Cell 亲和、灰度权重、`HeaderRoutes` 与 `RateLimit`）、最小权限联邦 `TrustBundles` 与存活端点，并在 1 秒量化窗口内复用打包后的 `fastmesh.plan.v1` 与 DSSE 签名。
3. **验签与原子发布（Verification & Apply Pipeline）**：
   - Node 打开独占 `StateDir` 时校验 `layout.json`（`{"layout":1}`），解码前先验证原始签名字节（`internal/plansign`），持久化 prepare/commit 日志（`internal/node/pipeline`），同步联邦信任包（`spiffe.X509Source.SetFederatedBundles`），原子发布 `executionState`。
4. **多协议数据面与高级发现（Dataplane & Traffic Governance）**：
   - **HTTP**：支持单服务 `HTTPClient(ref)` 与全网格 `MeshHTTPClient()` / `MeshRoundTripper()`（支持 `http://<service>.mesh`、`http://<port>.<service>.mesh`、`http://<service>.mesh:<number>`，非 `.mesh` 主机 fail-closed 拒绝），自动执行 `HeaderRoutes` 泳道/灰度分流、令牌桶 `RateLimit`、请求/单次超时与幂等重试。
   - **gRPC**：`GRPCDialOptions(ref)` 内置 `fastmesh:///` 原生 Resolver（配合 `round_robin` 多 SubConn 实时同步与 `DialEndpoint`）及一元/流式双拦截器（限流、超时、幂等重试与异常摘除结果回传）。
   - **本地发现与上下文**：消费方可通过 `Endpoints(ref)`、`WatchService(ctx, ref)` 读取本地已验签端点快照并用 `DialInstance(ctx, ref, instanceID)` 实现一致性哈希/有状态路由；提供方可通过 `CallerFromContext(ctx)` 统一获取已验证的 `CallerInfo`（`WorkloadID`、`TrustDomain`、`Service`、`RemoteAddr`）。

## 4. 生态与拓扑扩展机制（Phase 3）

### 4.1 轻量本地 TCP 桥接（Local Tunnel / Bridge）

为使存量或非 Go TCP 服务（如 Python、Redis、PostgreSQL 等）在不引入外部 sidecar 代理的前提下接入 FastMesh：

- **入站桥接**：`Node.ForwardInbound(ctx, ref, localTarget)` 复用 `Node.Listen` 接收经过 SPIFFE mTLS 与 L4 策略校验的入站连接，并将其双向转发至本机 `localTarget`（如 `127.0.0.1:5432`）。
- **出站桥接**：`Node.ForwardOutbound(ctx, listenAddr, ref)` 仅允许监听本机回环地址（默认 `127.0.0.1:0`，非回环地址直接拒绝），将本机明文 TCP 连接通过 `Node.Dial` 透明转发至远端 Mesh 服务。
- **半关闭与优雅排空**：底层 `dataplane.Conn.CloseWrite()` 将 EOF 透传为 TLS `close_notify`，保证请求-响应半关闭协议正常工作；`Tunnel.Close()` 与 `Node.Close()` 均按 `DrainTimeout` 优雅排空活跃连接并在超时后强制回收，防止 goroutine 泄漏。

### 4.2 复用控制面会话的 App 扩展通道

宿主控制面（如 `fastgate`）可在不污染 `fastmesh.plan.v1` 拓扑契约的前提下构建业务配置、Feature Flag 或指令下发 RPC：

- **控制面侧**：通过 `controller.WithGRPCRegistrars(func(*grpc.Server))` 将自定义 gRPC 服务挂载到同一控制面端口；服务处理器可调用 `controller.PeerIDFromContext(ctx)` 获取已认证的 SPIFFE ID，或调用 `(*Controller).AuthorizeNode(ctx, nodeID)` 复用 FastMesh 的节点状态（含 `IntentDisabled`、租户与 Cell 隔离）校验。
- **节点侧**：通过 `Node.ControlConn() grpc.ClientConnInterface`、`Node.InvokeControl(...)` 或 `Node.NewControlStream(...)` 发起调用。该接口是只读且生命周期托管的视图（不暴露 `*grpc.ClientConn.Close()`），复用 Node 现有的 SPIFFE mTLS 凭据与多 Controller 地址列表，在 `codes.Unavailable` 时自动故障切换，并在 `Node.Close()` 时立即取消在途调用或流。

### 4.3 可插拔底层传输抽象（Pluggable Underlay Transport）

`node.Transport`（别名自 `internal/node/dataplane.Transport`）抽象了数据面的底层建连与监听能力：

```go
type Transport interface {
    DialContext(ctx context.Context, network, addr string) (net.Conn, error)
    Listen(ctx context.Context, network, addr string) (net.Listener, error)
}
```

- 默认使用标准库 `net.Dialer` 与 `net.ListenConfig`；可通过 `node.WithTransport(t)` 或 `Config.Transport` 替换为自定义传输（如内存 `net.Pipe`、WireGuard/Overlay 网络或跨 Cell / 跨 NAT 中继网关）。
- **安全不变量**：无论底层 `Transport` 返回何种 `net.Conn` 或 `net.Listener`，上层的 SPIFFE mTLS 握手（`tls.Client` / `tls.Server`）、对端 Owner 身份校验、熔断器与连接放行控制始终 100% 强制执行，底层实现无法绕过安全边界。

## 5. 公共包面与依赖边界

导出公共 Go 包面严格守卫为 16 个包（`test/release/packages_test.go`），`node` 与 `controller` 生产依赖均不包含 `etcd`：

| 包 | 职责 |
| --- | --- |
| `.`（`fastmesh`） | 顶层 SDK 元信息（`fastmesh.Version()`） |
| `node` | 应用通信客户端/服务端、`OpenEnrolled` / `WithAutoRenew`、`MeshHTTPClient`、`GRPCDialOptions`（原生 Resolver）、`Endpoints` / `WatchService` / `DialInstance`、`CallerFromContext`、`ForwardInbound` / `ForwardOutbound`、`ControlConn` / `InvokeControl` / `NewControlStream`、`WithTransport`、`AuditObserver` 与有界关闭 |
| `controller` | 异步选主续约、安全顺序 `commitChanges`、声明式 `Apply`、`Put*`/`Delete*`、Follower 可读查询（`ListServices`/`ListNodes`/`ListEndpoints`）、`WithGRPCRegistrars`、`PeerIDFromContext`、`AuthorizeNode`、`DiscoveryConfig` 与入网管理 |
| `model` | `Service`、`PrincipalGroup`、`BindPolicy`、`AuthorizationPolicy`（`GRPCMatch`、`Action`）、`TrafficPolicy`（含 `HeaderRoutes`、`RateLimit`）、`TrustBundle`、`Endpoint`、`Node` 与 `Plan`（`fastmesh.plan.v1`）契约 |
| `identity/spiffe` 与 `identity/spiffe/workloadapi` | SPIFFE 身份源、`X509Issuer`、`BundleSet` 与多信任域联邦校验 |
| `store`（含 `election`、`etcd`、`file`、`memory`、`storetest`） | 对象 CAS、`TransactionLimiter`、一致 `View`、修订监听与租约契约 |
| `devmesh` | 单进程内存集群、临时 CA 与本地开发/测试辅助工具 |
| `api/{discovery,endpoint,registration}/v1` | `Discovery`、`RegistrationService` 与 `EndpointRegistry` 的 Protobuf 契约 |
| `internal/*` | 内部实现（`plansign`、`node/{state,pipeline,control,breaker,dataplane}`、`controller/{onboarding,registration,sessionauth,endpoint,compiler,index,discovery,plancache,storeschema,grpcerr}`、`protocol/{enrollment,planwire}`、`fslock`、`backoff`） |

## 6. 持久化与故障边界

- **格式守卫**：控制面启动校验 `StoreSchema`（不兼容返回 `controller.ErrStoreSchema`），节点启动校验 `layout.json`（不兼容返回 `node.ErrUnsupportedStateFormat`）。
- **离线与过期语义**：控制面断连期间节点可继续使用尚未过期的 last-good 计划；过期计划不能放行新连接或 L7 请求，本地恢复也不会延长原始签名截止时间。
- **事务安全顺序**：当变更超出存储后端 `TransactionLimiter` 上限时，`Controller.commitChanges` 按“先撤权、再写基础对象、再授新权、最后退役旧对象”分批提交，确保任意中间态授予的权限不超过 `旧 ∪ 新`。
