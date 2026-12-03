# FastMesh

[English](README.md) · [中文](README.zh.md)

FastMesh 是可嵌入 Go 应用的通信 SDK，提供经过 SPIFFE 身份认证的 TCP、HTTP 和 gRPC。
Controller 下发签名的发现与授权计划；业务流量在 Node 之间直连。

当前发布版本为 **v0.3.0**，只提供一个计划协议：`fastmesh.plan.v1`。
以当前源码为准，Go 工具链版本见 [go.mod](go.mod)，运行时可通过 `fastmesh.Version()` 查询 SDK 版本。

## 架构与适用范围

FastMesh 适合能够显式接入通信 SDK 的 Go 服务，提供 SPIFFE mTLS、服务发现、
服务发布与消费授权，以及签名策略的本地恢复。Controller 协调注册、端点租约和
策略更新；应用之间的业务流量直接通信。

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

Node 在发布执行状态前检查原始签名字节、接收方、有效期和 revision。
重启恢复会重新认证保存的策略，并保留原始截止时间。控制面断连时可继续使用
尚未过期的 last-good；过期策略不能授权新连接或 HTTP/gRPC 请求。
已建立的原始 TCP 连接不逐次读写重新鉴权，策略更新时会重新检查其 owner 权限。

| 能力 | 当前行为 |
| --- | --- |
| TCP | 身份认证直连、P2C 端点选择、熔断与熔断感知排空回退 |
| HTTP | 每请求方法/路径授权，前缀按路径段匹配 |
| gRPC | unary 与 streaming RPC 的方法授权 |
| 发现 | 完整签名计划、ACK/NACK（心跳跳过已 NACK 版本）、端点租约与重连退避 |
| 存储 | memory 易失；file 由单个 Controller 独占；共享 etcd 用于 HA（`TransactionLimiter` + 背压监听） |
| 观测 | Status 与 Observer 回调；exporter 由应用提供 |

协议采用 `fastmesh.plan.v1`，通过单一全量签名发现流（`StreamAggregatedResources`）
下发计划；`DeltaAggregatedResources` 返回 `Unimplemented`。`node` 和 `controller`
的生产包编译依赖不包含 etcd，由宿主选择具体存储后端；根 Go 模块目前仍包含
etcd 适配器及相关测试。

注册在同一事务中提交 token 使用次数、完整 Node 与重试结果。通过已有证书注册时，
Node 在请求前持久化 request ID，并校验服务端返回的租户，租户配置不匹配时立即
快速失败。托管入网续期（`node.RenewEnrollment`）每次均轮换本地 P-256 私钥并
校验信任包连续性。签名计划 body 上限为 3 MiB，完整 mesh protobuf 响应为 4 MiB，
本地 snapshot/journal 解压 JSON 为 64 MiB。超限会拒绝新计划，last-good 的
原始过期时间保持不变。编译缓存默认保留最多 64 MiB 序列化拓扑，非进程总内存上限。

## 核心概念与对象

| 概念 / 对象 | 作用域 | 职责与生命周期 |
| --- | --- | --- |
| **Tenant（租户）** | 命名空间 | 隔离服务、工作负载组、授权规则、端点与编译计划（默认 `default`；`system` 保留给控制面元数据）。 |
| **Cell（控制面单元）** | 控制面分区 | 标识一组 Controller 部署分区（`fastmesh.io/cell` 标签）。Node 绑定到其入网时的 Cell，跨 Cell 访问会被拒绝。 |
| **JoinToken（入网令牌）** | `system` 租户 | 首次入网凭据，支持次数与有效期限制：`fmboot.*` 用于预置 mTLS Bootstrap，`fmjoin.*` 用于托管 HTTPS CSR 入网。 |
| **Node（节点）** | `system` 租户 | 已注册的工作负载代理，绑定 `NodeID`、SPIFFE 工作负载身份、`Tenant`、`Cell`、`Intent`（`active`/`disabled`）及托管公钥 `EnrollmentKey`（轮换期保留 `PreviousEnrollmentKey`）。 |
| **WorkloadGroup（工作负载组）** | 租户内 | 命名的 SPIFFE 工作负载 ID 集合，可供 `BindGrant` 和 `ServiceAccess` 引用，在计划编译期展开。 |
| **Service（服务）** | 租户内 | 逻辑服务定义，声明命名端口（`tcp`、`http`、`grpc`）及是否强制 L7 鉴权（`RequiresL7`）。 |
| **BindGrant（发布授权）** | 租户内 | 授予指定 SPIFFE 工作负载或 `WorkloadGroup` 发布某 `Service` 端点的权限；随 `DeleteService` 自动级联删除。 |
| **ServiceAccess（消费授权）** | 租户内 | 授予源工作负载或 `WorkloadGroup` 访问某 `Service` 的权限（可细化到端口与 HTTP 方法/路径），默认拒绝；随 `DeleteService` 自动级联删除。 |
| **Endpoint（实例端点）** | 租户内 | 独立的租约化实例记录（`Owner`、`InstanceID`、`Generation`、`Address`、`Serving`、`Terminating`、`LeaseExpiresAt`）及保留代际墓碑；纯续期不推进 `TopologyEpoch`。 |
| **Plan（`fastmesh.plan.v1`）** | 单节点 | 按接收方编译的签名 JSON header/topology 投影，包含入站允许规则、出站合法 Owner 与存活端点，执行前须经原始 DSSE 字节验签。 |

## 快速运行

```sh
GOWORK=off go build -o /tmp/fastmesh-config ./examples/app-config
/tmp/fastmesh-config -role setup -dir /tmp/fastmesh-demo
/tmp/fastmesh-config -role controller -dir /tmp/fastmesh-demo/controller
```

看到 `controller-ready` 后，交付 token，并在新终端启动独立配置服务：

```sh
cp /tmp/fastmesh-demo/controller/join-token /tmp/fastmesh-demo/config-server/join-token
cp /tmp/fastmesh-demo/controller/join-token /tmp/fastmesh-demo/app-1/join-token
cp /tmp/fastmesh-demo/controller/join-token /tmp/fastmesh-demo/app-2/join-token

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
`go get github.com/fastabc/fastmesh@v0.3.0` 安装。

## 接入

### 无需预装证书即可加入

1. Controller 通过 `controller.WithEnrollment` 接入受信任的 SVID 签发方，
   并在宿主应用的 HTTPS 服务上挂载 `EnrollmentHandler()`。
2. 在活动 Controller 上调用 `CreateEnrollmentToken`，指定节点名、租户和
   SPIFFE 工作负载 ID。每个 token 可成功加入一次，默认有效期 15 分钟。
3. 新主机调用 `node.Join`，传入加入用的 HTTPS 地址和 token。Node 在本机
   生成并保存私钥。Controller 验证证书签名请求并注册节点，返回 SVID、
   Mesh 信任包和 Controller 连接配置。

```go
cfg, err := node.Join(ctx, node.EnrollmentOptions{
    URL:      "https://control.example.org/mesh/enroll",
    Token:    token,
    StateDir: stateDir,
})
if err != nil {
    return err
}
```

如果首次响应丢失，使用原状态目录重试即可在 token 有效期内找回同一个 Node。
加入完成后，重启时仅用 `StateDir` 调用 `node.Join` 即可恢复配置。
应用在 SVID 到期前调度 `node.RenewEnrollment`，用现有证书续期，无需重新签发 token。
[Controller 和 HTTPS 配置](docs/cookbook/zh/integration.md)

### 启动 Node

如果部署时已准备好证书，可直接为 `node.Config` 提供 SPIFFE 身份源、Controller
地址及身份白名单、信任域、租户、首次注册 token 和独占状态目录。

使用统一的 `node.Option`（如 `node.WithController`）调用 `node.Open`，或调用
`node.New` 和 `Start`，通过 SPIFFE mTLS 连接 Controller 并应用签名计划。
服务端使用 `Listen`、`ServeHTTP`、`ServeGRPC` 或 `NewGRPCServer`，客户端使用
`Dial`、`HTTPClient` 或 `GRPCDialOptions`，退出时调用 `Close`。

Controller 通过声明式 `Apply` 或细粒度 `Put*` 接口管理 Service、BindGrant、
ServiceAccess 和 WorkloadGroup，并提供 `ExplainAccess` 权限诊断；提供方通过
认证后的 Catalog API 注册独立 Endpoint 租约。应用用完 HTTP 客户端后关闭空闲连接，
共享身份源在使用它的 Node 全部停止后关闭；Observer 回调需要及时返回。

## 文档

| 内容 | 入口 |
| --- | --- |
| 示例总览 | [五场景示例矩阵](examples/README.zh.md) |
| 30 秒快速上手 | [Quickstart](examples/quickstart/README.zh.md) |
| 应用配置分发 | [配置示例](examples/app-config/README.zh.md) |
| HTTP + gRPC 微服务 | [多协议微服务示例](examples/microservices/README.zh.md) |
| 托管入网与吊销 | [托管入网示例](examples/managed-enrollment/README.zh.md) |
| 观测回调 | [观测示例](examples/observability/README.zh.md) |
| 配置与生命周期 | [接入指南](docs/cookbook/zh/integration.md) |
| 模块边界与运行流程 | [架构设计](docs/cookbook/zh/architecture.md) |
| 身份、授权、恢复 | [安全模型](docs/cookbook/zh/security.md) |
| 协议与代码生成 | [API](api/README.md) |
| 测试与 CI | [测试指南](docs/cookbook/zh/testing.md) |
| 发布要求 | [v0.3.0](docs/cookbook/zh/release.md) |
| 审查与验证记录 | [审查记录](docs/cookbook/zh/review.md) |

## 适用边界

FastMesh 需要显式集成 Go SDK。HTTP 授权支持方法和路径（含按路径段匹配的前缀），
不支持 header/query/body 条件或透明拦截。Controller 高可用使用共享 etcd；
内存存储易失，文件存储仅允许单个独占持有者。业务配置的校验、持久化和发布确认
由应用负责。SDK 升级随应用发布；透明跨语言拦截、通用流量路由与 header/query/body
策略不属于当前范围。部署验证见[测试指南](docs/cookbook/zh/testing.md)，发布条件见[发布指南](docs/cookbook/zh/release.md)。

## 验证

```sh
export GOPROXY=direct
GOWORK=off go test ./...
GOWORK=off go test -race ./...
GOWORK=off go vet ./...
GOWORK=off go test -tags=smoke -v ./test/smoke
```

真实 etcd、性能基准与 fuzz 检查见[测试指南](docs/cookbook/zh/testing.md)。[MIT](LICENSE)。
