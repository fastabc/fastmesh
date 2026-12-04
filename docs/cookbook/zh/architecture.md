# 架构设计

[English](../en/architecture.md) · [中文](architecture.md)

FastMesh 由两个运行时主体构成：嵌入在每个业务应用中的 **Node**，以及负责协调的
**Controller**。Controller 始终位于业务数据路径之外。

```mermaid
flowchart TB
    subgraph Control["控制面（不经过业务流量）"]
        Admin["宿主 / 运维<br/>Apply · Put* · DeleteService · ExplainAccess"]
        Ctrl["Controller<br/>异步选主续约 · 过期对账 · 托管入网 HTTP"]
        Idx["内存物化索引<br/>TenantView · 按服务分片 CoW 截止时间 · NodeObject"]
        Cache["PlanCache<br/>TopologyEpoch · O(1) 按租户淘汰 · 1s 签名缓存"]
        RPC["控制面 gRPC<br/>Discovery · RegistrationService · EndpointRegistry"]
        Store["存储后端<br/>memory · file · etcd（TransactionLimiter + WatchRevisions）"]
        Admin --> Ctrl
        Ctrl --> Store
        Store -- "WatchRevisions（背压流控）" --> Idx
        Idx --> Cache
        Cache --> RPC
        Ctrl --> RPC
    end

    subgraph Data["数据面（应用间 SPIFFE mTLS 直连）"]
        N1["Node A（消费方）<br/>ApplyPipeline · 持久化状态 · spiffe.X509Source<br/>P2C + 熔断 + 排空回退 · O(1) 放行"]
        N2["Node B（提供方）<br/>mTLS Listener（瞬时 Accept 退避）<br/>HTTP/gRPC L7 鉴权 · 独立端点租约"]
        N1 <-- "直连 SPIFFE mTLS<br/>TCP / HTTP / gRPC" --> N2
    end

    RPC -- "签名 fastmesh.plan.v2" --> N1
    RPC -- "签名 fastmesh.plan.v2" --> N2
    N2 -- "Register / Renew / SetServing" --> RPC
```

## 运行时流程

1. **入网绑定（Onboarding）**：将 `NodeID` 绑定到传输层认证的 SPIFFE `WorkloadID`、
   `Tenant` 与 `Cell`——既支持预置证书的 mTLS 节点注册（`RegistrationService.RegisterNode`
   配合 `fmreg.*` 令牌，返回 `tenant` 供节点快速校验租户配置），也支持托管 HTTPS CSR 入网
   （`node.Enroll` / `controller.WithEnrollment` 配合 `fmenroll.*` 令牌），签发短有效期
   SVID 并在每次 `node.RenewEnrollment` 时轮换本机 P-256 私钥。两条路径均写入
   `OnboardingResult` 幂等结果。
2. **一致索引**：Controller 启动时先校验 `StoreSchema` 标记，再读取一致对象快照 `View`
   并监听完整修订批次（etcd 后端支持阻塞背压，`Index.consume` 批量排空合并应用）。
   纯端点续期仅更新按服务分片的写时复制 `deadlineShards`，不克隆整张租户映射，也不推进
   `TopologyEpoch`。
3. **编译与缓存**：`PlanCache` 读取 `TenantView.DecodedState()`，在同一 `TopologyEpoch`
   内按接收方编译服务绑定、入站规则、合法 Owner 与存活端点，新纪元到来时以 O(1) 淘汰旧纪元
   条目；通过 1 秒时间量化在同秒内跨流与 `FetchSnapshot` 复用已打包 `fastmesh.plan.v2`
   计划体及 DSSE 签名。
4. **签名发现流**：Discovery 对原始 header/topology JSON 字节签名，并通过单一全量流
   （`StreamAggregatedResources`）下发完整 `fastmesh.plan.v2` 计划，不支持的计划类型统一
   返回 `codes.Unimplemented`。心跳会跳过节点已明确 NACK 的版本，但仍持续通过 `SessionAuth`
   执行会话重授权（缓存命中拒绝路径回源存储二次核验），确保节点吊销后及时断流。
5. **验签与原子发布**：Node 打开独占 `StateDir` 时校验 `layout.json`，解码前先验证原始
   签名字节，校验接收方、有效期与 revision，持久化 prepare/commit 日志后，原子发布
   `executionState`（预建按源索引的 L7 规则与 O(1) 出站端点索引）。单个由 Node 管理的
   `spiffe.X509Source` 同时服务控制面与数据面。
6. **直连数据面**：TCP、HTTP 和 gRPC 连接直接完成对端 mTLS 认证。入站监听器遇 `EMFILE`
   等瞬时 `Accept` 错误时按指数退避重试，不再永久关闭。出站拨号单次加锁快照熔断器，
   当不存在可尝试的非排空端点时自动回退至健康排空实例。

## 包职责划分

| 包 | 职责 |
| --- | --- |
| `.`（`fastmesh`） | 顶层 SDK 元信息（基于 `runtime/debug.ReadBuildInfo` 的 `fastmesh.Version()`） |
| `node` | 应用客户端、服务端处理器、托管入网与密钥轮换、生命周期、就绪控制与有界关闭 |
| `controller` | 异步选主续约、安全顺序 `commitChanges`、声明式 `Apply`、`DeleteService`、入网 API、对账与发现 |
| `model` | `Service`、`PrincipalGroup`、`BindPolicy`、`AuthorizationPolicy`、`Endpoint`、`Node` 与 `Plan`（`fastmesh.plan.v2`）契约 |
| `identity/spiffe` | 身份源、SVID 签发（`X509Issuer`）与信任包校验 |
| `policy` | 快照签名、验签、事务式应用与持久化状态（`layout.json` + 日志） |
| `store` | 对象 CAS、`TransactionLimiter`、一致 `View`、修订监听、租约与后端契约 |
| `internal/node/dataplane` | 对端传输、L7 授权、熔断感知排空回退与 O(1) 连接放行 |
| `internal/controller` | 五域内部实现：`onboarding`、`registration`、`sessionauth`、`endpoint`、`endpointrpc`、`compiler`、`index`、`expiry`、`plancache`、`storeschema`、`grpcerr` |
| `internal/protocol` | 托管 HTTPS 入网（`enrollment`）与计划线缆编解码（`planwire`） |
| `devmesh` | 用于本地开发与测试的进程内控制器、临时 CA 与节点辅助工具 |
| `api` | `Discovery`、`RegistrationService` 与 `EndpointRegistry` 的 Protobuf 契约 |

## 持久化与故障语义

端点租约与保留代际墓碑是独立对象（`internal/controller/endpoint` 拥有 `Record`、`Decode`、
`Deadline`，不依赖 `compiler`），`Service` 规格不内嵌端点状态。`DeleteService` 会级联
删除服务本身、关联端点以及引用该服务的 `BindPolicy` 和 `AuthorizationPolicy`。当变更数超过后端
`TransactionLimiter` 上限（例如 etcd 的 `--max-txn-ops`）时，`Controller.commitChanges`
按“先撤权、再写基础对象、再授新权、最后退役旧对象”的安全顺序分批提交，确保任意中间态
授予的权限均不超过 `旧 ∪ 新`。

`Controller.Serve` 与 `Controller.Run` 在参与选主前会校验 `StoreSchema`
（`system/StoreSchema/current`），遇到无版本或不匹配的旧存储立即返回
`controller.ErrStoreSchema`（`clean reset required`）。Leader 租约续约运行在独立
goroutine 中，与对账周期解耦，首轮选主遇瞬时存储抖动降级为 Standby 自动恢复。
`memory` 存储重启丢失状态；`file` 存储采用独占锁与原子落盘；共享 `etcd` 提供控制面 HA、
分批 fenced `DeleteObjects` 与背压修订监听。监听断开时索引失效，并按“先建立 Watch、
再读取 View”的顺序重建基线。

Node 重启会校验 `StateDir` 中的 `layout.json`，重新验证落盘的原始签名字节并恢复 revision
围栏，不会延长签名截止时间。过期策略不可放行新连接。业务 Schema、管理接口鉴权与监控导出器
由宿主应用负责。
