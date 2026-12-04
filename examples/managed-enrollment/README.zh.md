# 托管入网（Managed Enrollment）

[English](README.md) · [中文](README.zh.md)

本例使用 FastMesh 公开 API 演示零预置证书的节点托管入网与全生命周期管理：

1. 通过 `controller.WithEnrollment` 配置 `spiffe.X509Issuer`，并将
   `Controller.EnrollmentHandler()` 挂载到宿主 HTTPS 监听器（`tls.RequestClientCert`）。
2. 通过 `Controller.CreateEnrollmentToken` 签发一次性入网令牌。
3. 使用 `node.Enroll` 完成节点入网（本机生成私钥、CSR 签发并在 `StateDir` 持久化），
   并通过 `node.Enroll(ctx, node.EnrollmentOptions{StateDir: ...})` 验证离线重载。
4. 在 `worker` 与 `echo` 之间建立实时 SPIFFE mTLS TCP 连接。
5. 使用 `node.RenewEnrollment` 在无需令牌的情况下轮换凭据。
6. 调用 `Controller.RevokeNode` 吊销节点并移除其访问规则，验证现有连接立即断开，
   以及后续续期请求被返回 `403` 拒绝。

## 运行

```sh
GOWORK=off go run ./examples/managed-enrollment
```
