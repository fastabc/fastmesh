# FastMesh 示例

[English](README.md) · [中文](README.zh.md)

这些示例按由浅入深的学习路径组织，全部只使用公开 API，不需要运行额外的 fastmesh 守护进程，且编译依赖图均不包含 etcd。

| 顺序 | 示例 | 运行形态 | 核心 API 与验证目标 |
| :---: | --- | --- | --- |
| 1 | [quickstart](quickstart/README.zh.md) | 单进程零配置（`go run`） | `devmesh.Start`、`controller.Apply`（`PrincipalGroup` + L7 前缀）、`ServeHTTP`、`CallerFromContext`、`MeshHTTPClient`（`*.mesh`）、403 路径拒绝与 `ExplainAccess` 诊断 |
| 2 | [app-config](app-config/README.zh.md) | 4 独立进程与目录 | `store/file`、`controller.Apply`、`node.Open`、ETag 304 配置热分发、坏配置回退与离线韧性 |
| 3 | [microservices](microservices/README.zh.md) | 3 独立进程与目录 | 同一拓扑同时治理 HTTP（`/pay` 前缀）与 gRPC（`Health/Check` 放行、`Watch` 拒绝）、`ServeHTTP`、`ServeGRPC`、`HTTPClient(WithHTTPVersion)`、`GRPCDialOptions`（原生 `fastmesh:///` Resolver）、`WaitService` |
| 4 | [managed-enrollment](managed-enrollment/README.zh.md) | HTTPS 入网 + mTLS Mesh | `spiffe.X509Issuer`、`controller.WithEnrollment`、`EnrollmentHandler`、`CreateEnrollmentToken`、`node.OpenEnrolled` + `WithAutoRenew`、`node.Enroll`（CSR 签发与离线重载）、`node.RenewEnrollment`、`RevokeNode` 实时断开与排空 |
| 5 | [observability](observability/README.zh.md) | 宿主 Observer 适配器 + `devmesh` 实流演示 | `node.Observer`、`controller.Observer`、`node.WithObserver`、`controller.Config.Observer`、`node.Status`、`Inspect` |
| 6 | [tcp-bridge](tcp-bridge/README.zh.md) | 单进程本地 TCP 桥接（`go run`） | `Node.ForwardInbound`、`Node.ForwardOutbound`、`Tunnel` 半关闭（`CloseWrite`）与有界排空，演示存量/非 Go TCP 服务透明接入 |
| 7 | [extensions](extensions/README.zh.md) | 单进程 Phase 1–3 扩展综合（`go run`） | `controller.WithGRPCRegistrars`、`PeerIDFromContext`、`AuthorizeNode`、`Node.ControlConn` / `InvokeControl`、`node.WithTransport`、`MeshHTTPClient`、`HeaderRoutes`、`RateLimit`、`WatchService`、`DialInstance`、`CallerFromContext` |

## 离线身份供应与独立模块构建

多进程示例（`app-config`、`microservices`）中的 `setup` 是本地演示的离线身份供应步骤，输出根目录必须不存在，父目录须存在。
它为每个角色生成独立目录，其中只包含公共 CA 和该角色的证书、私钥（有效期 24 小时），不保存 CA 私钥；运行时的 `-dir` / `-state` 指向具体角色目录。
Controller 启动后生成演示注册令牌（`registration-token`），示例用 `cp` 模拟可信渠道交付；生产环境推荐使用 [managed-enrollment](managed-enrollment/README.zh.md) 或 Workload API 供应身份。

如需将任意示例复制为独立工程，复制对应目录的非测试 `.go` 文件即可：

```sh
go mod init example.org/demo
go mod edit -require=github.com/fastabc/fastmesh@v0.0.0 \
  -replace=github.com/fastabc/fastmesh=/absolute/path/to/fastmesh
GOWORK=off go mod tidy
GOWORK=off go build .
```

Go 版本见根目录 `go.mod`。从仓库根目录运行 `GOWORK=off go test -tags=smoke -v ./test/smoke`，会在 5 个临时独立 Go 模块中分别构建、校验零 etcd 依赖并端到端运行全部示例。
