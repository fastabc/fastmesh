# 安全模型

[English](../en/security.md) · [中文](security.md)

生产环境的所有对端均使用 SPIFFE X.509 身份与双向 TLS（mTLS），并对 Controller 身份进行
显式白名单校验。入网将 `NodeID` 绑定到传输层认证的 SPIFFE `WorkloadID`、`Tenant` 与
`Cell`，请求方无法用自称的 Node ID 或租户替换该绑定。`DevInsecure` 仅限本地开发使用。
入网在 Leader 围栏下原子比较令牌版本，并一次性创建完整 Node 与 `OnboardingResult` 重试记录。
`request_id` 与令牌 ID 和认证工作负载绑定；重放仍要求令牌有效、未吊销且目标 Node 仍处于
`active` 状态，已删除或已禁用的 Node 不会被复活。已耗尽使用次数的令牌可取回已提交的结果，
但无法注册新节点。跨 Cell 重放会因 Cell 绑定不匹配被拒绝，而不会将节点重定向到错误 Cell。

托管入网使用独立令牌前缀（`fmenroll.`），并在经过主机名与服务器证书校验的 HTTPS 连接上提交
签名 CSR。Controller 分配 SPIFFE URI 并在 Node 记录中保存公钥摘要绑定，令牌消耗、Node 注册、
`OnboardingResult` 与证书链在同一事务中提交；在令牌有效期内仅同一私钥持有者可重放取回结果。
托管节点的发现流与续期均校验已注册公钥；`SessionAuth` 在命中内存索引缓存但触发拒绝路径时，
会回源对象存储二次核验，避免密钥轮换后的写后读假拒绝。每次 `RenewEnrollment` 都会在本地轮换
全新的 ECDSA P-256 私钥（在网络 I/O 前落盘 `PendingKey`，保证响应丢失或崩溃后可安全重放）；
Controller 通过 CAS 原子更新 `EnrollmentKey`，并仅在旧叶证书 `NotAfter` 之前保留
`PreviousEnrollmentKey` 以便平滑切换。续期同时强制要求新旧信任包存在交集，防止中间人无连续性
替换信任根（除非显式开启 `AllowBundleReplacement`）。预置 mTLS 注册
`RegistrationService.RegisterNode` 使用 `fmreg.*` 令牌并返回令牌绑定的租户，租户配置不匹配
时节点立即快速失败。宿主应用必须在创建令牌前完成租户与工作负载身份授权；节点私钥始终在本地
生成并保存在受保护的状态目录中。

## 签名计划边界

唯一受支持的 Mesh 契约是 `fastmesh.plan.v1`（能力标识 `mesh.plan.v1`），不支持的发现类型
统一返回 `codes.Unimplemented`。DSSE PAE 绑定类型标识与接收到的原始 JSON 字节（`internal/plansign`）。
Node 在解码前先验证非对称 Controller 签名与当前信任链，再校验接收方租户/Node/工作负载、
截止时间与持久化 `input_revision` 水位线。未签名输入、纯摘要签名与不支持的计划类型均会被拒绝。
`topology_hash` 仅作为已认证声明，不可替代非对称签名。

## 多信任域 SPIFFE 联邦

节点可通过 `spiffe.BundleSet`、`spiffe.SVID.FederatedBundles` 与
`spiffe.X509Source.SetFederatedBundles`（以及静态 `workloadapi.FileSource.FederatedBundlePaths`
和 SPIRE `SPIRESource.FederatedTrustDomains`）跨远端 SPIFFE 信任域验证对端身份。校验采用按信任域
缓存的隔离 CA 池：远端信任域的 CA 根仅可验证属于该精确信任域的 SVID，本地信任域信任包不可变且
不可被联邦信任包覆盖。控制面通过 `model.TrustBundle`（`mesh.TrustBundle`，由 `PutTrustBundle` /
`DeleteTrustBundle` 或 `MeshSpec.TrustBundles` 管理）按最小权限投影至 `Plan.TrustBundles`——
节点仅接收其编译后入站或出站对端实际引用到的远端信任域根证书。

未知的执行要求不会放宽授权；无效条目会在执行前被过滤，有效兄弟条目可继续执行。原始签名字节
会被保留用于本地恢复，日志中的解析字段均从已验签字节重建。

## 授权与生命周期

`BindPolicy` 控制服务发布权限，`AuthorizationPolicy` 控制消费权限，支持可选 `Action`
（`ALLOW` / `AUDIT` / `DENY`）、HTTP 方法/路径条件、一等 `GRPCMatch`（`Service`、`Method`、`Methods`）
以及端口级 `ServicePort.RequiresL7`。策略求值始终默认拒绝，显式 `DENY` 优先于 `ALLOW`，`AUDIT`
规则仅作纯观测通过 `node.AuditObserver` 上报而不改变放行结论，原始 TCP 监听器上存在 L7 级 `DENY`
规则时按 fail-closed 拒绝。`PrincipalGroup`（主体组）成员在编译期展开。`DeleteService` 会级联删除
服务、关联端点及引用该服务的全部 `BindPolicy`、`AuthorizationPolicy` 和 `TrafficPolicy`，确保重建
同名服务不会静默复活旧权限。当大批量拓扑与策略变更超出后端
`TransactionLimiter` 容量上限时，`Controller.commitChanges` 按“先撤权、后扩权、最后退役”
的安全顺序分批提交，任意中间态授予的权限均不超过 `旧 ∪ 新`。已建立的出站连接持续遵循合法
Owner；新建连接还要求端点租约有效。代际墓碑可在保留期内阻止延迟到达的旧注册复活实例。HTTP
授权拒绝歧义路径、点段（`.`/`..`）及编码分隔符；`PathPrefix` 按路径段匹配（`/api` 匹配
`/api/x`，不匹配 `/apix`）。

## 持久化恢复

Node 独占其状态目录（`StateDir`）。`internal/node/state` 强制校验 `layout.json`
（`{"layout":1}`），遇到无版本或不匹配的非空目录立即以 `node.ErrUnsupportedStateFormat`
（`clean reset required`）拒绝启动，并提供 `node.ErrRecoveryRequired` 与 `node.ErrStateTooLarge`
恢复及大小守卫；Controller 参选前强制校验 `StoreSchema`（`controller.ErrStoreSchema`）。
Prepare/commit 日志与 last-good 状态共同维护 revision 围栏，仅接受带版本信封的 `fastmesh.plan.v1`
last-good。本地恢复会重新验证保存的原始签名
计划并校验接收方与 revision。仅在本地恢复场景下，允许按原有效期验证已过期的叶签发者证书，
但执行期仍受该证书原 `NotAfter` 约束，且不能用于接受新的网络下发或延长策略有效期；非叶信任链
必须仍然有效。

请妥善保护身份私钥、状态目录、Controller 存储后端与注册/入网令牌。计划有效期决定了离线授权
窗口，请按部署安全要求配置。

## 资源上限

签名/验签拷贝与解码前，Mesh JSON 计划体上限为 3 MiB；发现响应（`StreamAggregatedResources`
与 `FetchSnapshot`）作为完整 protobuf 消息（含签名链与元数据）上限为 4 MiB。超限的新策略
会被拒绝，last-good 保留其原签名截止时间，绝不截断权限。本地 snapshot/journal 编解码强制
64 MiB 解压 JSON 预算（含宿主状态与加密材料），超限历史状态恢复时 fail-closed。由于编码器
在检查预算前可能先分配缓冲，且解码对象与缓存快照会占用额外内存，这些上限并非进程 RSS 硬上限。
编译缓存 `TopologyBytes` 仅统计保留的序列化拓扑字节，`MaxTopologyBytes` 默认 64 MiB，并与
条目数和并发构建数上限共同生效。
