# FastMesh Glossary & Five-Domain Ubiquitous Language / 权威词汇表与五域统一语言

This glossary defines the authoritative terminology for FastMesh (`v0.4.0+`) aligned with Envoy xDS, Istio / Ambient, SPIFFE / SPIRE, Consul, OpenZiti, and Kubernetes. Every term belongs to exactly one of the five orthogonal domains.

本词汇表定义 FastMesh（`v0.4.0+`）的权威双语术语，对齐 Envoy xDS、Istio / Ambient、SPIFFE / SPIRE、Consul、OpenZiti 与 Kubernetes 行业共识。每个术语仅在五个正交领域之一中具有唯一含义。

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
        T["Topology<br/>Service · WorkloadGroup"]
        P["Policy<br/>BindPolicy · AuthorizationPolicy"]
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

## 2. Authoritative Terminology Matrix / 权威术语对照矩阵

| Domain / 领域 | Standard Term / 标准术语 | Unique Responsibility / 唯一职责定义 | Industry Alignment / 行业对标 | Retired Terms / 已淘汰旧术语 |
| --- | --- | --- | --- | --- |
| Identity & Onboarding | `Enrollment` / `EnrollmentToken` (`fmenroll.*`) | Cold-start HTTPS CSR exchange issuing an SVID certificate and trust bundle (`node.Enroll`, `node.RenewEnrollment`). 无预置证书时提交 CSR 换取 SVID 证书与信任包。 | PKI (EST/ACME/CFSSL) Enrollment, OpenZiti Enroll | `node.Join`, `fmjoin.*`, `internal/protocol/bootstrap` |
| Identity & Onboarding | `Registration` / `RegistrationToken` (`fmreg.*`) | Pre-provisioned mTLS node registration over `registration.v1.RegistrationService/RegisterNode` binding `NodeID`, `Tenant`, and `Cell`. 已持预置 SVID 的节点通过 gRPC mTLS 登记节点并绑定租户与 Cell。 | SPIRE Node Registration, Consul Node Register | `Bootstrap.Register`, `CreateJoinToken`, `fmboot.*`, `JoinToken` |
| Session Auth | `SessionAuth` (`Authenticator`) | Control-plane gRPC runtime mTLS session verification, enrollment-key rotation grace checks, tenant/cell enforcement, and ephemeral liveness updates. 控制面 gRPC 运行期会话认证、密钥轮换宽限校验、租户/Cell 校验与活跃度记账。 | Envoy / gRPC Peer AuthN/AuthZ (reserving `Admission` for K8s config webhooks) | `controller/admission`, 运行时/数据面“准入” |
| Topology | `Service` / `WorkloadGroup` | Logical service definition (named ports, protocol, `RequiresL7`) and named SPIFFE `WorkloadID` group. 服务定义与 SPIFFE 身份分组。 | Kubernetes / Istio `Service` & `WorkloadGroup` | Static definitions mixed under `Catalog` |
| Policy | `BindPolicy` (`mesh.BindPolicy`) | Authorizes a `Principal` (single `WorkloadID` or `WorkloadGroup`) to publish/bind endpoints for a `Service`. 授权指定主体发布/绑定服务前端点。 | OpenZiti Bind Policy | `BindGrant` (`mesh.BindGrant`) |
| Policy | `AuthorizationPolicy` (`mesh.AuthorizationPolicy`) | Authorizes a source `Principal` to consume a `Service` (optionally scoped by port and L7 HTTP predicates). Default deny. 授权源主体消费指定服务（可选端口及 L7 HTTP 规则），默认拒绝。 | Istio `AuthorizationPolicy`, Consul `ServiceIntentions`, Kuma `MeshTrafficPermission` | `ServiceAccess` (`mesh.ServiceAccess`) |
| Endpoint Registry | `EndpointRegistry` / `Endpoint` | Dynamic lease-backed service instance address, `Ready`/`Serving`/`Terminating` lifecycle state, and generation fence over `endpoint.v1.EndpointRegistry`. 动态实例地址、生命周期状态、代际栅栏与租约管理。 | Kubernetes `EndpointSlice`, Envoy EDS, Consul Service Instance | `fastmesh.catalog.v1.Catalog`, `internal/controller/catalogrpc` |
| Compilation & Discovery | `Plan` / `Snapshot` / `Discovery` | Per-node compiled execution plan (`fastmesh.plan.v1`) and DSSE-signed distribution envelope over `StreamAggregatedResources` / `FetchSnapshot`. 单节点预编译执行计划与 DSSE 签名分发载体。 | Envoy xDS ADS / Snapshot, Istio Ambient ztunnel | `DeltaAggregatedResources` |
| Runtime Entities | `Node` / `WorkloadID` / `Tenant` / `Cell` | Process-level SDK client / logical SPIFFE ID / logical multi-tenant namespace / control-plane failure-domain partition. 进程级客户端 / 逻辑 SPIFFE 身份 / 多租户命名空间 / 控制面故障域分片。 | Envoy xDS `Node`, SPIFFE ID, K8s Namespace, Cell-Based Architecture | `Agent` / `AgentVersion`, bare `Workload` field omitting `ID` |

## 3. Wire & Storage Object Reference / 线缆与存储对象速查

- **gRPC Services**:
  - `fastmesh.registration.v1.RegistrationService` (`RegisterNode`)
  - `fastmesh.endpoint.v1.EndpointRegistry` (`RegisterEndpoint`, `SetEndpointServing`, `RenewEndpoint`, `DeregisterEndpoint`)
  - `fastmesh.discovery.v1.Discovery` (`StreamAggregatedResources`, `FetchSnapshot`)
- **System Tenant Store Kinds**:
  - `Node`, `RegistrationToken` (`fmreg.*`), `EnrollmentToken` (`fmenroll.*`), `NodeRegistration`
- **Application Tenant Store Kinds**:
  - `mesh.Service`, `mesh.WorkloadGroup`, `mesh.BindPolicy`, `mesh.AuthorizationPolicy`, `mesh.Endpoint`
- **Local State Files (`policy/state`)**:
  - `credentials.json` (`policy/state/enrollment_identity.go`): managed enrollment key and SVID response
  - `registration.json` (`policy/state/registration.go`): idempotent `RegistrationRequestID` for pre-provisioned mTLS registration
