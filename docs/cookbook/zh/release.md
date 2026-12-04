# v0.3.0 发布说明

[English](../en/release.md) · [中文](release.md)

本版本在 `v0.2.0` 基线上重点强化了生产存储事务边界、控制面规模化性能、托管入网密钥轮换
以及数据面可用性。唯一受支持的 Mesh 计划契约仍为原始字节签名的 v1 header/topology 协议
（`fastmesh.plan.v1`，入网能力标识 `mesh.plan.v1`）。

## 包含内容

- 嵌入式 SPIFFE mTLS TCP、HTTP 与 gRPC，以及基于 `runtime/debug.ReadBuildInfo` 的 `fastmesh.Version()`。
- 预置 mTLS 入网（支持租户不匹配快速失败）与托管 HTTPS CSR 入网（`node.Enroll`、每次续期轮换 P-256 私钥并校验信任包连续性的 `node.RenewEnrollment`、`spiffe.X509Issuer`）。
- Controller 目录管理（`Apply` 悬空引用校验与安全顺序 `commitChanges` 分批提交、`DeleteService` 级联清理授权与端点、`ExplainAccess` 诊断）、按服务分片 CoW 端点截止时间、节流 `PruneExpired`、与对账解耦的异步选主续约，以及 O(1) 纪元淘汰与 1 秒量化签名缓存的 `plancache`。
- 持久化 Node 应用与恢复、revision 围栏、尊重 `SetServing(false)` 的 `Listener.Close`、瞬时 `Accept` 错误退避、熔断感知排空回退以及 O(1) 出站端点准入。
- `memory`、独占 `file` 与共享 `etcd` 存储后端（`TransactionLimiter`、分批 fenced `DeleteObjects`、背压 `WatchRevisions`）。

本基线使用全新状态目录，不包含旧版计划投影、能力降级、内联端点迁移、无版本快照读取或 YAML
对象强转。协议版本 v1 与模块版本 v0.3.0 为相互独立的标识。

## 发版门禁

打标前需全部通过：单元与集成测试、竞态检测（`-race`）、`go vet`、独立消费模块冒烟测试、
无跳过的真实 etcd 测试、fuzz 种子用例、无漂移的 protobuf 重新生成以及 CI 漏洞扫描。请复核
变更 diff 与安全/恢复语义，并在 [审查记录](review.md) 中记录本地验证结果；Linux 环境仍需
由 CI 最终验证。

仅在通过上述门禁并创建 `v0.3.0` 标签后才视为发布完成。本文件与 `CHANGELOG.md` 本身不会自动
打标或发布模块。v0 阶段 Go API 仍可能演进，下游请固定具体发布标签。
