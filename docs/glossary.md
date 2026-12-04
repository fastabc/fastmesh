# FastMesh Glossary & Five-Domain Ubiquitous Language / 权威词汇表与五域统一语言

This glossary defines the authoritative terminology for FastMesh (`v0.4.0+`) aligned with Envoy xDS, Istio, SPIFFE / SPIRE, Consul, OpenZiti, and Kubernetes. Every term belongs to exactly one of the five orthogonal domains. For the full `v0.3.0` retired-symbol mapping table, see [docs/migration-v0.4.0.md](migration-v0.4.0.md).

本词汇表定义 FastMesh（`v0.4.0+`）的权威双语术语，对齐 Envoy xDS、Istio、SPIFFE / SPIRE、Consul、OpenZiti 与 Kubernetes 行业共识。每个术语仅在五个正交领域之一中具有唯一含义。完整的 `v0.3.0` 旧符号与旧前缀映射见[迁移指南](migration-v0.4.0.md)。

## 1. Five-Domain Orthogonal Architecture / 五域正交架构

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

## 2. Industry Alignment Grading / 行业对照分级说明

Every external comparison below carries an explicit fidelity grade so downstream integrations never over-extrapolate wire compatibility:

- **Standard Interface / 标准接口**: Directly implements or consumes the external public specification and interoperates on the wire.
- **Semantic Correspondence / 语义对应**: Rules or workflows map equivalently in meaning, but wire protocols are independent and non-interoperable.
- **Architectural Analogy / 架构类比**: Similar separation of responsibilities only; APIs and wire contracts must not be inferred from the external system.

## 3. Authoritative Terminology Matrix / 权威术语对照矩阵

| Domain / 领域 | Standard Term / 标准术语 | Unique Responsibility / 唯一职责定义 | Industry Alignment (Grade) / 行业对照（分级） | Key Differences / 不对应之处 |
| --- | --- | --- | --- | --- |
| Identity & Onboarding / 身份与入网 | `Enrollment` (`fmenroll.*`) | Cold-start HTTPS CSR exchange issuing an X.509-SVID and trust bundle (`node.Enroll`, `node.RenewEnrollment`, `Controller.CreateEnrollmentToken(EnrollmentTokenRequest)`). 无预置证书时经 HTTPS CSR 签发 SVID 证书与信任包。 | [EST RFC 7030](https://datatracker.ietf.org/doc/html/rfc7030) `simpleenroll` / `simplereenroll`, [OpenZiti OTT enrollment](https://openziti.io/docs/learn/core-concepts/security/enrollment/), [SPIRE `join_token` attestor](https://github.com/spiffe/spire/blob/main/doc/plugin_server_nodeattestor_jointoken.md) (**Semantic Correspondence / 语义对应**) | Issued by FastMesh's own JSON/HTTPS CSR handler (`Controller.EnrollmentHandler`), not the EST `application/pkcs10` / CMS wire format or OpenZiti JWT format. 由 FastMesh 自有 HTTPS CSR 端点签发，不实现 EST 线缆协议。 |
| Identity & Onboarding / 身份与入网 | `Registration` (`fmreg.*`) | Pre-provisioned mTLS node registration over `registration.v1.RegistrationService/RegisterNode` binding `NodeID`, `Tenant`, and `Cell` (`Controller.CreateRegistrationToken(RegistrationTokenRequest)`). 已持预置 SVID 的节点通过 gRPC mTLS 登记并绑定租户与 Cell。 | [Envoy `Node` metadata](https://www.envoyproxy.io/docs/envoy/latest/api-v3/config/core/v3/base.proto#config-core-v3-node), [Consul node registration (Catalog / Agent)](https://developer.hashicorp.com/consul/api-docs/catalog) (**Architectural Analogy / 架构类比**) | **Not** [SPIRE registration entries](https://spiffe.io/docs/latest/deploying/registering/): SPIRE creates entries *before* attestation and SVID issuance; FastMesh `Registration` binds an *already-issued* SVID to `NodeID`/`Tenant`/`Cell`. **不**对应 SPIRE registration entry（二者时序相反）。 |
| Identity / 身份 | `SVID` / `BundleSet` / `TrustBundle` (`mesh.TrustBundle`) | Cryptographic X.509-SVID identity, local & federated trust roots (`spiffe.SVID.FederatedBundles`, `spiffe.X509Source.SetFederatedBundles`, `workloadapi.FileSource.FederatedBundlePaths`, `SPIRESource.FederatedTrustDomains`), and control-plane `mesh.TrustBundle` projected with least privilege into `Plan.TrustBundles`. 节点与控制面使用的 SPIFFE 加密身份、多信任域联邦信任根与最小权限计划投影。 | [SPIFFE Workload API & Federation](https://spiffe.io/docs/latest/spiffe-about/spiffe-concepts/) (**Standard Interface / 标准接口** for X.509-SVID & bundle verification via `go-spiffe/v2`); control-plane `mesh.TrustBundle` distribution (**Architectural Analogy / 架构类比**) | Uses X.509-SVIDs and per-domain isolated CA pools (local trust domain is immutable); does not use JWT-SVIDs or HTTPS SPIFFE Bundle Endpoints directly on Nodes. 仅使用 X.509-SVID 并按信任域严格隔离 CA 池（本地信任域不可变），不使用 JWT-SVID。 |
| Session Auth / 会话鉴权 | `SessionAuth` (`Authenticator`) | Control-plane gRPC runtime mTLS session verification, enrollment-key rotation grace checks, authoritative store fallback on stale-cache denial, tenant/cell enforcement, and ephemeral liveness updates. 控制面 gRPC 运行期会话认证、密钥轮换宽限校验、租户/Cell 校验与活跃度记账。 | gRPC / Envoy peer authentication & authorization (**Architectural Analogy / 架构类比**) | [Kubernetes Admission](https://kubernetes.io/docs/reference/access-authn-authz/admission-controllers/) is reserved strictly for Kubernetes API configuration webhooks; never use it for runtime session auth or dataplane connection gating (中文数据面连接接纳统一使用“放行”). |
| Topology / 拓扑 | `Service` (`mesh.Service`) | Logical service definition declaring named ports (`tcp`, `http`, `grpc`), optional logical `Number` (`omitempty`), and service- or port-level `RequiresL7`. 逻辑服务定义，声明命名端口、可选逻辑端口号与服务/端口级 L7 标记。 | Kubernetes `Service`, Consul service definition (**Architectural Analogy / 架构类比**) | Declares named ports, optional logical port number, and L7 flag only; no label selectors or virtual ClusterIP allocation. 无 selector 或虚拟 ClusterIP 分配。 |
| Policy / 策略 | `PrincipalGroup` (`mesh.PrincipalGroup`) | Named explicit set of SPIFFE `WorkloadID`s referenced by `BindPolicy` or `AuthorizationPolicy` and expanded at compile time. 具名 SPIFFE ID 集合，仅供策略主体解析。 | [Istio `AuthorizationPolicy` `principals`](https://istio.io/latest/docs/reference/config/security/authorization-policy/) list, [OpenZiti identity role](https://openziti.io/docs/learn/core-concepts/authorization/policies/overview/) (**Semantic Correspondence / 语义对应**) | Explicit member list only (no dynamic role tags or wildcards); **not** [Istio `WorkloadGroup`](https://istio.io/latest/docs/reference/config/networking/workload-group/) (which is a VM auto-registration `WorkloadEntry` template). 只能显式列出成员；**不是** Istio `WorkloadGroup`。 |
| Policy / 策略 | `BindPolicy` (`mesh.BindPolicy`) | Authorizes a `Principal` (single `WorkloadID` or `PrincipalGroup`) to publish/bind endpoints for a `Service`. 授权指定主体发布/绑定服务端点。 | [OpenZiti Bind Service Policy](https://openziti.io/docs/learn/core-concepts/authorization/policies/overview/) (**Semantic Correspondence / 语义对应**) | Authorizes by explicit SPIFFE ID or `PrincipalGroup` only; no `#role` attribute selectors. 只按 SPIFFE ID 或主体组授权，不支持 role 属性。 |
| Policy / 策略 | `AuthorizationPolicy` (`mesh.AuthorizationPolicy`) | Authorizes, audits, or explicitly denies a source `Principal` consuming a `Service` (scoped by port, HTTP method/path, or first-class `GRPCMatch` `Service`/`Method`/`Methods`). Supports `Action` (`ALLOW` / `AUDIT` / `DENY`, default deny, explicit `DENY` > `ALLOW`, pure observation `AUDIT` via `node.AuditObserver`, fail-closed L7-DENY on raw TCP). 对源主体消费服务的行为执行 `ALLOW` / `AUDIT` / `DENY`，默认拒绝。 | [OpenZiti Dial Policy](https://openziti.io/docs/learn/core-concepts/authorization/policies/overview/); `ALLOW` / `DENY` / `AUDIT` subset of [Istio `AuthorizationPolicy`](https://istio.io/latest/docs/reference/config/security/authorization-policy/) and [Consul Service Intentions](https://developer.hashicorp.com/consul/docs/connect/intentions) (**Semantic Correspondence, subset / 语义对应，子集**) | Always default deny; no `CUSTOM` external-authorizer action, workload selectors, or header/query/body predicates. 默认拒绝，无 `CUSTOM`、selector 或 header/query/body 条件。 |
| Policy / 策略 | `TrafficPolicy` (`mesh.TrafficPolicy`) | Orthogonal per-service / per-port dataplane policy covering `Timeout` (`Connect`, `Request`, `PerTry`), idempotent `Retry` (`MaxAttempts`, jittered backoff, `RetryOn`, `IdempotentOnly` default true), parameterized `OutlierDetection` (`ConsecutiveErrors`, `BaseEjectionTime`, `MaxEjectionPercent`), `CellAffinity` (`PreferLocalCell`, `FailoverMinHealthy` P2C), and canary `Weights` (`Owner` / `MatchLabels`). 正交的服务级/端口级流量治理策略（超时、幂等重试、异常摘除、Cell 亲和与灰度权重）。 | Envoy Cluster/Route timeouts, retries, outlier detection, locality-weighted LB & Istio `VirtualService` / `DestinationRule` (**Architectural Analogy / 架构类比**) | Enforced in-process by the Go Node SDK over direct mTLS; does not implement Envoy xDS CDS/RDS/EDS or header/query-based routing. 由 Go Node SDK 在进程内执行，不实现 Envoy xDS 线缆协议或基于 header/query 的路由。 |
| Endpoint Registry / 端点注册 | `EndpointRegistry` / `Endpoint` (`mesh.Endpoint`) | Dynamic lease-backed service instance address, `Cell`, `Labels`, `Ready`/`Serving`/`Terminating` lifecycle state, and generation fence over `endpoint.v1.EndpointRegistry` (`internal/controller/endpoint`). 动态实例地址、Cell/标签、生命周期状态、代际栅栏与租约管理。 | [Kubernetes `EndpointSlice`](https://kubernetes.io/docs/concepts/services-networking/endpoint-slices/) conditions (`ready`/`serving`/`terminating`, typically `ready = serving && !terminating`) (**Semantic Correspondence / 语义对应**); [Consul TTL service registration](https://developer.hashicorp.com/consul/api-docs/agent/service) (**Architectural Analogy / 架构类比**) | Instances self-register and renew leases rather than being synthesized by a cluster controller; **opposite direction** from Envoy EDS (which pushes endpoints downward to proxies). 端点由实例自行注册并续租，与 Envoy EDS **方向相反**。 |
| Compilation & Discovery / 编译与分发 | `Plan` (`OutboundService.Endpoints`) | Per-node compiled execution plan (`fastmesh.plan.v1`) carrying `Cell`, least-privilege `TrustBundles`, inbound rules, authorized outbound owners, traffic policies, and live endpoints. 单节点预编译执行计划与出站端点投影。 | [Envoy EDS `ClusterLoadAssignment`](https://www.envoyproxy.io/docs/envoy/latest/api-v3/config/endpoint/v3/endpoint.proto) (**Architectural Analogy / 架构类比**) | Embedded inside a single per-node DSSE-signed JSON plan rather than streamed as standalone EDS resources. 嵌在单节点签名计划里整体下发。 |
| Compilation & Discovery / 编译与分发 | `Discovery` | Full signed snapshot distribution over `discovery.v1.Discovery` (`StreamAggregatedResources` and `FetchSnapshot`). 签名计划全量发现流与拉取分发入口。 | [Envoy xDS SotW ADS](https://www.envoyproxy.io/docs/envoy/latest/api-docs/xds_protocol) (`version_info` / `nonce` / ACK·NACK) (**Architectural Analogy / 架构类比**, borrowed protocol pattern) | Proprietary proto; stream `type_url` is pinned on the first request (`internal/controller/discovery`); `DiscoveryRequest` omits unused `resource_names`; `discovery.v1.Node` uses `workload_id`; detached DSSE signature; includes `FetchSnapshot` pull RPC. 自有 proto，不追求 xDS 线缆兼容。 |
| Runtime Entities / 运行时实体 | `Node` / `WorkloadID` / `Tenant` / `Cell` | Process-level embedded SDK client / logical SPIFFE ID / logical multi-tenant namespace / control-plane failure-domain partition. 进程级嵌入式客户端 / 逻辑 SPIFFE 身份 / 多租户命名空间 / 控制面故障域分片。 | Envoy xDS `Node`, Kubernetes `Namespace`, Cell-Based Architecture (**Architectural Analogy / 架构类比**) | A FastMesh `Node` is an application process embedding the SDK, not a host machine or shared per-node daemon. FastMesh 的 Node 是应用进程，不是宿主机。 |

## 4. Wire, Storage & Local State Reference / 线缆、存储与本地状态速查

- **gRPC Services (`api/`)**:
  - `fastmesh.registration.v1.RegistrationService` (`RegisterNode`)
  - `fastmesh.endpoint.v1.EndpointRegistry` (`RegisterEndpoint`, `SetEndpointServing`, `RenewEndpoint`, `DeregisterEndpoint`)
  - `fastmesh.discovery.v1.Discovery` (`StreamAggregatedResources`, `FetchSnapshot`)
- **HTTPS Managed Enrollment**:
  - `Controller.EnrollmentHandler()` (`fmenroll.*` bearer token for initial CSR; client mTLS cert for `node.RenewEnrollment`)
- **Plan Contract**:
  - `model.PlanTypeURL = "fastmesh.plan.v1"`, `model.PlanCapability = "mesh.plan.v1"` (DSSE PAE over type URL and raw JSON body, verified via `internal/plansign`)
- **System Tenant Store Kinds (`system`)**:
  - `Node`, `RegistrationToken` (`fmreg.*`), `EnrollmentToken` (`fmenroll.*`), `OnboardingResult`, `StoreSchema` (`system/StoreSchema/current`), `mesh.TrustBundle`
- **Application Tenant Store Kinds**:
  - `mesh.Service`, `mesh.PrincipalGroup`, `mesh.BindPolicy`, `mesh.AuthorizationPolicy`, `mesh.TrafficPolicy`, `mesh.Endpoint`
- **Local State Files (`internal/node/state`, dedicated per Node)**:
  - `layout.json`: state directory layout version marker (`{"layout":1}`, guarding with `node.ErrUnsupportedStateFormat`)
  - `state.json`: durable prepare/commit journal and last-good signed plan envelope (`node.ErrRecoveryRequired`, `node.ErrStateTooLarge`)
  - `node-id`: persisted local `NodeID`
  - `registration.json` (`internal/node/state/registration.go`): idempotent `RegistrationRequestID` for pre-provisioned mTLS registration
  - `enrollment-identity/credentials.json` (`internal/node/state/enrollment_identity.go`): managed enrollment key pair, `PendingKey`, and SVID response
- **ExplainAccess Diagnostic Codes**:
  - `allowed`, `denied_by_policy`, `missing_authorization_policy`, `missing_bind_policy`, `l7_rule_mismatch`, etc. (plus `Audited` and `DeniedByPolicy` result fields for HTTP and gRPC)
