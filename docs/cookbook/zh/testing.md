# 测试指南

[English](../en/testing.md) · [中文](testing.md)

请在仓库根目录使用 [go.mod](../../../go.mod) 中声明的 Go 工具链执行：

```sh
export GOPROXY=direct
GOWORK=off go test -count=1 -timeout=180s ./...
GOWORK=off go test -race -count=1 -timeout=180s ./...
GOWORK=off go vet ./...
GOWORK=off go test -tags=smoke -v ./test/smoke
```

单元测试与集成测试覆盖接收方与签名字节校验、revision 围栏、apply 日志恢复、端点代际与过期、
授权校验、排空与熔断感知排空回退、监听器瞬时 `Accept` 错误退避、托管入网密钥轮换与信任包连续性、
Controller 主备切换、有界事务分批提交、计划缓存并发以及存储持久化。Go 冒烟套件（`test/smoke`，
构建标签 `smoke`）为全部五个场景（`quickstart`、`app-config`、`microservices` HTTP/gRPC、
`managed-enrollment` 与 `observability`）构建独立消费模块，断言零 etcd 传递依赖，并执行端到端
授权、续期/吊销与故障恢复验证。

## 关键性能基准

热路径扩展性基准测试命令：

```sh
GOWORK=off go test -bench=BenchmarkIndexLeaseRenewal10kEndpoints -benchmem -run='^$' ./internal/controller/index
GOWORK=off go test -bench=BenchmarkResourceSameSecond -benchmem -run='^$' ./internal/controller/plancache
GOWORK=off go test -bench=BenchmarkAdmit512Endpoints -benchmem -run='^$' ./internal/node/dataplane
```

## 真实 etcd 集成测试

请务必使用专用的临时 etcd 实例，切勿指向生产数据：

```sh
FASTMESH_ETCD_ENDPOINTS=http://127.0.0.1:2379 GOWORK=off \
  go test -race -count=1 -timeout=180s ./store/etcd ./controller ./internal/controller/onboarding
```

未设置该环境变量时，etcd 后端集成测试会自动跳过；发版门禁必须确保零跳过通过。CI 会保留
JSON 结果，要求大事务上限一致性、背压修订监听、分批 fenced 批量删除、注册原子性与服务端
租约过期等场景全部实际执行。发布守卫测试（`test/release`）同时禁止 `node`/`controller` 直接导入 etcd、约束 `model`
零仓库内依赖、守卫精确的 16 个公开导出包面（`TestPublicPackageSurface`），并校验文档链接、
中英文 README 章节对齐及陈旧术语规则。

## Fuzz 与生成代码检查

定时 fuzz 工作流覆盖计划解码、未知权限、可执行计划过滤、主体解析、HTTP 前缀匹配与原始字节
验签。本地边界快速检查：

```sh
GOWORK=off go test ./internal/protocol/planwire -run '^$' -fuzz '^FuzzDecodePlan$' -fuzztime=10s
```

Protobuf 生成说明见 [API 文档](../../../api/README.md)。CI 会重新生成 protobuf 并拒绝任何
未预期的差异，同时运行 `govulncheck` 漏洞扫描。
