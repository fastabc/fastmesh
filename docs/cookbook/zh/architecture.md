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
        Disc["Discovery & Catalog gRPC<br/>StreamAggregatedResources · FetchSnapshot · Catalog"]
        Store["存储后端<br/>memory · file · etcd（TransactionLimiter + WatchRevisions）"]
        Admin --> Ctrl
        Ctrl --> Store
        Store -- "WatchRevisions（背压流控）" --> Idx
        Idx --> Cache
        Cache --> Disc
        Ctrl --> Disc
    end

    subgraph Data["数据面（应用间 SPIFFE mTLS 直连）"]
        N1["Node A（消费方）<br/>ApplyPipeline · 持久化状态 · spiffe.X509Source<br/>P2C + 熔断 + 排空回退 · O(1) 准入"]
        N2["Node B（提供方）<br/>mTLS Listener（瞬时 Accept 退避）<br/>HTTP/gRPC L7 鉴权 · 独立端点租约"]
        N1 <-- "直连 SPIFFE mTLS<br/>TCP / HTTP / gRPC" --> N2
    end

    Disc -- "签名 fastmesh.plan.v1" --> N1
    Disc -- "签名 fastmesh.plan.v1" --> N2
    N2 -- "Register / Renew / SetServing" --> Disc
```

## 运行时流程

1. **入网绑定**：将 Node ID 绑定到传输层认证的工作负载身份与租户——既支持预置证书的
   mTLS Bootstrap（返回 `tenant` 供节点快速校验租户配置），也支持托管 HTTPS CSR 入网
   （`node.Enroll` / `controller.WithEnrollment`），签发短有效期 SVID 并在每次
   `node.RenewEnrollment` 时轮换本机 P-256 私钥。
2. **一致索引**：Controller 读取一致对象快照 `View` 并监听完整修订批次（etcd 后端支持
   阻塞背压，`Index.consume` 批量排空合并应用）。纯端点续期仅更新按服务分片的写时复制
   `deadlineShards`，不克隆整张租户映射，也不推进 `TopologyEpoch`。
3. **编译与缓存**：`PlanCache` 在同一 `TopologyEpoch` 内按接收方编译服务绑定、入站规则、
   合法 Owner 与存活端点，新纪元到来时以 O(1) 淘汰旧纪元条目；通过 1 秒时间量化在同秒内
   跨流与 `FetchSnapshot` 复用已打包计划体及 DSSE 签名。
4. **签名发现流**：Discovery 对原始 header/topology JSON 字节签名，并通过单一全量流
   （`StreamAggregatedResources`）下发完整计划。心跳会跳过节点已明确 NACK 的版本，
   但仍持续执行会话重授权，确保节点吊销后及时断流。
5. **验签与原子发布**：Node 在解码前先验证原始签名字节，校验接收方、有效期与 revision，
   持久化 prepare/commit 日志后，原子发布 `executionState`（预建按源索引的 L7 规则与
   O(1) 出站端点索引）。单个由 Node 管理的 `spiffe.X509Source` 同时服务控制面与数据面。
6. **直连数据面**：TCP、HTTP 和 gRPC 连接直接完成对端 mTLS 认证。入站监听器遇 `EMFILE`
   等瞬时 `Accept` 错误时按指数退避重试，不再永久关闭。出站拨号单次加锁快照熔断器，
   当不存在可尝试的非排空端点时自动回退至健康排空实例。

## 包职责划分

| 包 | 职责 |
| --- | --- |
| `.`（`fastmesh`） | 顶层 SDK 元信息（基于 `runtime/debug.ReadBuildInfo` 的 `fastmesh.Version()`） |
| `node` | 应用客户端、服务端处理器、托管入网与密钥轮换、生命周期、就绪控制与有界关闭 |
| `controller` | 异步选主续约、安全顺序 `commitChanges`、声明式 `Apply`、`DeleteService`、入网、对账与发现 |
| `model` | Service、AuthorizationPolicy、WorkloadGroup、BindPolicy、Endpoint、Node 与 Plan 契约 |
| `identity/spiffe` | 身份源、SVID 签发（`X509Issuer`）与信任包校验 |
| `policy` | 快照签名、验签、事务式应用与持久化状态 |
| `store` | 对象 CAS、`TransactionLimiter`、一致 `View`、修订监听、租约与后端契约 |
| `internal/node/dataplane` | 对端传输、L7 授权、熔断感知排空回退与 O(1) 连接准入 |
| `internal/controller` | 目录编译、端点生命周期、分片索引、过期调度与计划缓存 |
| `internal/protocol` | 托管 HTTPS 入网（`bootstrap`）与计划线缆编解码（`planwire`） |
| `devmesh` | 用于本地开发与测试的进程内控制器、临时 CA 与节点辅助工具 |
| `api` | Discovery、Bootstrap 与 Catalog 的 Protobuf 契约 |

## 持久化与故障语义

端点租约与保留代际墓碑是独立对象，`Service` 规格不内嵌端点状态。`DeleteService` 会级联
删除服务本身、关联端点以及引用该服务的 `BindPolicy` 和 `AuthorizationPolicy`。当变更数超过后端
`TransactionLimiter` 上限（例如 etcd 的 `--max-txn-ops`）时，`Controller.commitChanges`
按“先撤权、再写基础对象、再授新权、最后退役旧对象”的安全顺序分批提交，确保任意中间态
授予的权限均不超过 `旧 ∪ 新`。

Leader 租约续约运行在独立 goroutine 中，与对账周期解耦，慢存储扫描不会导致误切主。
`memory` 存储重启丢失状态；`file` 存储采用独占锁与原子落盘；共享 `etcd` 提供控制面 HA、
分批 fenced `DeleteObjects` 与背压修订监听。监听断开时索引失效，并按“先建立 Watch、
再读取 View”的顺序重建基线。

Node 重启会重新验证落盘的原始签名字节并恢复 revision 围栏，不会延长签名截止时间。
过期策略不可准入新连接。业务 Schema、管理接口鉴权与监控导出器由宿主应用负责。
