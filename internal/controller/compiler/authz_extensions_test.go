package compiler

import (
	"net/netip"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestCompilePortRequiresL7AndActions(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	owner := spiffeid.RequireFromString("spiffe://test/payments")
	callerAllow := spiffeid.RequireFromString("spiffe://test/allow-only")
	callerAuditOnly := spiffeid.RequireFromString("spiffe://test/audit-only")
	callerL4Deny := spiffeid.RequireFromString("spiffe://test/l4-deny")
	callerL7Deny := spiffeid.RequireFromString("spiffe://test/l7-deny")

	ep := func(port string) model.Endpoint {
		return model.Endpoint{
			Tenant:         "acme",
			Service:        "payments",
			Port:           port,
			InstanceID:     "i-" + port,
			Owner:          owner,
			Address:        netip.MustParseAddrPort("127.0.0.1:8080"),
			Ready:          true,
			Serving:        true,
			Generation:     1,
			LeaseExpiresAt: now.Add(time.Minute),
		}
	}

	st := State{
		Services: map[string]CompiledService{
			"payments": {
				Spec: model.Service{
					Tenant: "acme",
					Name:   "payments",
					Ports: []model.ServicePort{
						{Name: "raw", Protocol: model.ProtocolTCP},
						{Name: "rpc", Protocol: model.ProtocolGRPC, RequiresL7: true},
					},
				},
				Endpoints: []model.Endpoint{ep("raw"), ep("rpc")},
			},
		},
		BindPolicies: []model.BindPolicy{
			{Tenant: "acme", Name: "bind", Service: "payments", Principal: model.Principal{ID: owner}},
		},
		AuthorizationPolicies: []model.AuthorizationPolicy{
			{Tenant: "acme", Name: "r1", Service: "payments", Source: model.Principal{ID: callerAllow}, Action: model.ActionAllow},
			{Tenant: "acme", Name: "r2", Service: "payments", Source: model.Principal{ID: callerAuditOnly}, Action: model.ActionAudit},
			{Tenant: "acme", Name: "r3a", Service: "payments", Source: model.Principal{ID: callerL4Deny}, Action: model.ActionAllow},
			{Tenant: "acme", Name: "r3b", Service: "payments", Source: model.Principal{ID: callerL4Deny}, Action: model.ActionDeny},
			{Tenant: "acme", Name: "r4a", Service: "payments", Port: "rpc", Source: model.Principal{ID: callerL7Deny}, Action: model.ActionAllow, GRPC: &model.GRPCMatch{Service: "acme.pay.v1.Pay"}},
			{Tenant: "acme", Name: "r4b", Service: "payments", Port: "rpc", Source: model.Principal{ID: callerL7Deny}, Action: model.ActionDeny, GRPC: &model.GRPCMatch{Service: "acme.pay.v1.Pay", Method: "Delete"}},
			{Tenant: "acme", Name: "r4c", Service: "payments", Port: "rpc", Source: model.Principal{ID: callerL7Deny}, Action: model.ActionAudit, GRPC: &model.GRPCMatch{Service: "acme.pay.v1.Pay", Method: "Get"}},
		},
	}
	st.buildIndexes("acme")

	// Owner receives both ports with port-level RequiresL7 propagated and all ALLOW/AUDIT/DENY rules.
	ownerPlan, err := Compile(st, 1, model.NodeIdentity{Tenant: "acme", NodeID: "owner-1", WorkloadID: owner}, now, time.Minute)
	if err != nil {
		t.Fatalf("Compile(owner) failed: %v", err)
	}
	if len(ownerPlan.Inbound) != 2 {
		t.Fatalf("ownerPlan.Inbound len=%d, want 2", len(ownerPlan.Inbound))
	}
	if ownerPlan.Inbound[0].RequiresL7 {
		t.Fatal("raw TCP port must have RequiresL7=false")
	}
	if !ownerPlan.Inbound[1].RequiresL7 {
		t.Fatal("rpc port with Port.RequiresL7=true must have InboundService.RequiresL7=true")
	}

	// Pure AUDIT must NOT leak outbound endpoints.
	auditPlan, err := Compile(st, 1, model.NodeIdentity{Tenant: "acme", NodeID: "n-audit", WorkloadID: callerAuditOnly}, now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(auditPlan.Outbound) != 0 {
		t.Fatalf("pure AUDIT leaked outbound endpoints: %+v", auditPlan.Outbound)
	}

	// Unconditional L4 DENY suppresses outbound projection even with ALLOW.
	l4DenyPlan, err := Compile(st, 1, model.NodeIdentity{Tenant: "acme", NodeID: "n-l4deny", WorkloadID: callerL4Deny}, now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(l4DenyPlan.Outbound) != 0 {
		t.Fatalf("unconditional L4 DENY leaked outbound endpoints: %+v", l4DenyPlan.Outbound)
	}

	// L7-scoped DENY still projects outbound for allowed methods.
	l7DenyPlan, err := Compile(st, 1, model.NodeIdentity{Tenant: "acme", NodeID: "n-l7deny", WorkloadID: callerL7Deny}, now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(l7DenyPlan.Outbound) != 1 || l7DenyPlan.Outbound[0].Port.Name != "rpc" || !l7DenyPlan.Outbound[0].RequiresL7 {
		t.Fatalf("expected rpc outbound with RequiresL7=true for L7-scoped DENY caller, got %+v", l7DenyPlan.Outbound)
	}

	// Explain checks: DENY > ALLOW > default deny + AUDIT observation.
	resGet := st.Explain(ExplainQuery{
		Tenant: "acme", Source: callerL7Deny, Service: "payments", Port: "rpc",
		GRPCService: "acme.pay.v1.Pay", GRPCMethod: "Get", Now: now,
	})
	if !resGet.Allowed || !resGet.Audited || resGet.DeniedByPolicy || resGet.Reason != "allowed" {
		t.Fatalf("Explain(Get) = %+v, want Allowed=true Audited=true", resGet)
	}

	resDel := st.Explain(ExplainQuery{
		Tenant: "acme", Source: callerL7Deny, Service: "payments", Port: "rpc",
		GRPCService: "acme.pay.v1.Pay", GRPCMethod: "Delete", Now: now,
	})
	if resDel.Allowed || !resDel.DeniedByPolicy || resDel.Reason != "denied_by_policy" {
		t.Fatalf("Explain(Delete) = %+v, want DeniedByPolicy=true reason=denied_by_policy", resDel)
	}

	resAuditOnly := st.Explain(ExplainQuery{
		Tenant: "acme", Source: callerAuditOnly, Service: "payments", Port: "rpc",
		GRPCService: "acme.pay.v1.Pay", GRPCMethod: "Get", Now: now,
	})
	if resAuditOnly.Allowed || !resAuditOnly.Audited || resAuditOnly.Reason != "missing_authorization_policy" {
		t.Fatalf("Explain(auditOnly) = %+v, want Allowed=false Audited=true reason=missing_authorization_policy", resAuditOnly)
	}

	// HTTP-style POST query on a gRPC port aligns with HTTPHandler GRPCMatch evaluation.
	resHTTPPostGet := st.Explain(ExplainQuery{
		Tenant: "acme", Source: callerL7Deny, Service: "payments", Port: "rpc",
		Method: "POST", Path: "/acme.pay.v1.Pay/Get", Now: now,
	})
	if !resHTTPPostGet.Allowed || !resHTTPPostGet.Audited || resHTTPPostGet.Reason != "allowed" {
		t.Fatalf("Explain(POST /acme.pay.v1.Pay/Get) = %+v, want Allowed=true Audited=true", resHTTPPostGet)
	}
	resHTTPPostDel := st.Explain(ExplainQuery{
		Tenant: "acme", Source: callerL7Deny, Service: "payments", Port: "rpc",
		Method: "POST", Path: "/acme.pay.v1.Pay/Delete", Now: now,
	})
	if resHTTPPostDel.Allowed || !resHTTPPostDel.DeniedByPolicy || resHTTPPostDel.Reason != "denied_by_policy" {
		t.Fatalf("Explain(POST /acme.pay.v1.Pay/Delete) = %+v, want DeniedByPolicy=true", resHTTPPostDel)
	}
}

func TestTopologyHashCanonicalizesGRPCMethodsAndAction(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	owner := spiffeid.RequireFromString("spiffe://test/payments")
	caller := spiffeid.RequireFromString("spiffe://test/orders")

	makePlan := func(methods []string, action model.PolicyAction) model.Plan {
		return model.Plan{
			Tenant:        "acme",
			NodeID:        "node-1",
			WorkloadID:    owner,
			InputRevision: 1,
			NotAfter:      now.Add(time.Minute),
			Inbound: []model.InboundService{{
				Service: "payments",
				Port:    model.ServicePort{Name: "rpc", Protocol: model.ProtocolGRPC},
				Allow: []model.InboundAllow{{
					Source: caller,
					Action: action,
					GRPC:   &model.GRPCMatch{Service: "acme.pay.v1.Pay", Methods: methods},
				}},
			}},
		}
	}

	h1 := ComputeTopologyHash(makePlan([]string{"Get", "List"}, model.ActionAllow))
	h2 := ComputeTopologyHash(makePlan([]string{"List", "Get"}, model.ActionAllow))
	if h1 != h2 {
		t.Fatalf("hash not order-independent for GRPC.Methods: %s != %s", h1, h2)
	}
	hDeny := ComputeTopologyHash(makePlan([]string{"Get", "List"}, model.ActionDeny))
	if h1 == hDeny {
		t.Fatal("hash did not distinguish ActionAllow vs ActionDeny")
	}
}
