package dataplane

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

type auditCaptureObserver struct {
	mu      sync.Mutex
	records []auditRecord
}

type auditRecord struct {
	dir     model.Direction
	svc     model.ServiceRef
	peer    spiffeid.ID
	allowed bool
	detail  string
}

func (a *auditCaptureObserver) PlanApplied(int64, time.Time, bool)                           {}
func (a *auditCaptureObserver) ConnDenied(model.Direction, model.ServiceRef, spiffeid.ID, string) {}
func (a *auditCaptureObserver) ConnRevoked(model.Direction, model.ServiceRef, spiffeid.ID)   {}
func (a *auditCaptureObserver) DialFailed(model.ServiceRef, netip.AddrPort, error)           {}
func (a *auditCaptureObserver) ControlContact(string, error)                                 {}
func (a *auditCaptureObserver) PolicyAudited(dir model.Direction, svc model.ServiceRef, peer spiffeid.ID, allowed bool, detail string) {
	a.mu.Lock()
	a.records = append(a.records, auditRecord{dir: dir, svc: svc, peer: peer, allowed: allowed, detail: detail})
	a.mu.Unlock()
}

func TestAuthorizeActionsTruthTableAndFailClosedTCP(t *testing.T) {
	t.Parallel()

	caller := spiffeid.RequireFromString("spiffe://test/caller")
	owner := spiffeid.RequireFromString("spiffe://test/server")
	ref := model.ServiceRef{Service: "orders", Port: "api"}

	makePlan := func(protocol string, portL7 bool, rules ...model.InboundAllow) *model.Plan {
		return &model.Plan{
			Tenant:        "default",
			NodeID:        "n1",
			WorkloadID:    owner,
			InputRevision: 1,
			NotAfter:      time.Now().Add(time.Minute),
			TopologyHash:  "sha256:test",
			Inbound: []model.InboundService{{
				Service: "orders",
				Port:    model.ServicePort{Name: "api", Protocol: protocol, RequiresL7: portL7},
				Allow:   rules,
			}},
		}
	}

	// 1. Pure AUDIT never grants access.
	pAuditOnly := makePlan(model.ProtocolHTTP, false,
		model.InboundAllow{Source: caller, Action: model.ActionAudit, L7: &model.HTTPMatch{Method: "GET", Path: "/items"}},
	)
	r := &Runtime{}
	r.plan.Store(pAuditOnly, pAuditOnly)
	dec := r.AuthorizeHTTP(pAuditOnly, ref, caller, "GET", "/items")
	if dec.Allowed || !dec.Audited {
		t.Fatalf("pure AUDIT decision = %+v, want Allowed=false Audited=true", dec)
	}

	// 2. DENY overrides ALLOW, AUDIT still observed.
	pDenyWins := makePlan(model.ProtocolHTTP, false,
		model.InboundAllow{Source: caller, Action: model.ActionAllow, L7: &model.HTTPMatch{PathPrefix: "/items"}},
		model.InboundAllow{Source: caller, Action: model.ActionDeny, L7: &model.HTTPMatch{Method: "DELETE", PathPrefix: "/items"}},
		model.InboundAllow{Source: caller, Action: model.ActionAudit, L7: &model.HTTPMatch{PathPrefix: "/items"}},
	)
	r.plan.Store(pDenyWins, pDenyWins)
	if dec := r.AuthorizeHTTP(pDenyWins, ref, caller, "GET", "/items/1"); !dec.Allowed || !dec.Audited {
		t.Fatalf("GET decision = %+v, want Allowed=true Audited=true", dec)
	}
	if dec := r.AuthorizeHTTP(pDenyWins, ref, caller, "DELETE", "/items/1"); dec.Allowed || !dec.Audited {
		t.Fatalf("DELETE decision = %+v, want Allowed=false Audited=true", dec)
	}

	// 3. CRITICAL fail-closed: L7/gRPC DENY on raw TCP (httpMode=false) MUST deny at L4!
	pL7DenyTCP := makePlan(model.ProtocolTCP, false,
		model.InboundAllow{Source: caller, Action: model.ActionAllow},
		model.InboundAllow{Source: caller, Action: model.ActionDeny, L7: &model.HTTPMatch{Method: "DELETE"}},
	)
	r.plan.Store(pL7DenyTCP, pL7DenyTCP)
	if dec := r.AuthorizeInbound(pL7DenyTCP, ref, caller, false, nil); dec.Allowed {
		t.Fatal("raw TCP must fail-closed when an L7 DENY rule exists for peer")
	}
	// On HTTP listener handshake (httpMode=true, no request yet), L7-scoped DENY is deferred to per-request L7.
	if dec := r.AuthorizeInbound(pL7DenyTCP, ref, caller, true, nil); !dec.Allowed {
		t.Fatal("HTTP listener L4 handshake should defer L7-scoped DENY to per-request evaluation")
	}

	// 4. Port-level RequiresL7 rejects raw TCP even when InboundService.RequiresL7 is false.
	pPortL7 := makePlan(model.ProtocolHTTP, true, model.InboundAllow{Source: caller, Action: model.ActionAllow})
	r.plan.Store(pPortL7, pPortL7)
	if dec := r.AuthorizeInbound(pPortL7, ref, caller, false, nil); dec.Allowed {
		t.Fatal("port-level RequiresL7 must deny raw TCP")
	}

	// 5. gRPC rules do NOT match plain HTTP; gRPC matches both GRPCMatch and legacy L7 HTTPMatch.
	pGRPC := makePlan(model.ProtocolGRPC, true,
		model.InboundAllow{Source: caller, Action: model.ActionAllow, GRPC: &model.GRPCMatch{Service: "acme.orders.v1.OrderService", Method: "GetOrder"}},
		model.InboundAllow{Source: caller, Action: model.ActionAllow, L7: &model.HTTPMatch{Method: "POST", Path: "/acme.orders.v1.OrderService/Legacy"}},
		model.InboundAllow{Source: caller, Action: model.ActionDeny, GRPC: &model.GRPCMatch{Service: "acme.orders.v1.OrderService", Method: "Legacy"}},
	)
	r.plan.Store(pGRPC, pGRPC)
	if dec := r.AuthorizeHTTP(pGRPC, ref, caller, "POST", "/acme.orders.v1.OrderService/GetOrder"); dec.Allowed {
		t.Fatal("plain HTTP must not match GRPC rule")
	}
	if dec := r.AuthorizeGRPC(pGRPC, ref, caller, "/acme.orders.v1.OrderService/GetOrder"); !dec.Allowed {
		t.Fatal("gRPC should match GRPCMatch ALLOW rule")
	}
	if dec := r.AuthorizeGRPC(pGRPC, ref, caller, "/acme.orders.v1.OrderService/Legacy"); dec.Allowed {
		t.Fatal("gRPC DENY should override legacy L7 ALLOW")
	}

	// 6. HTTPHandler invokes AuditObserver.
	obs := &auditCaptureObserver{}
	r.SetObserver(obs)
	r.plan.Store(pDenyWins, pDenyWins)
	handler := r.HTTPHandler(ref, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	req := httptest.NewRequest("DELETE", "http://orders/items/42", nil)
	req = req.WithContext(withTestPeer(req.Context(), caller))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", rec.Code)
	}
	obs.mu.Lock()
	defer obs.mu.Unlock()
	if len(obs.records) != 1 || obs.records[0].allowed || obs.records[0].detail != "DELETE /items/42" {
		t.Fatalf("unexpected audit records: %+v", obs.records)
	}

	// 7. HTTPHandler on a ProtocolGRPC port evaluates GRPCMatch rules for POST requests.
	r.plan.Store(pGRPC, pGRPC)
	grpcHTTPHandler := r.HTTPHandler(ref, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	allowReq := httptest.NewRequest(http.MethodPost, "http://orders/acme.orders.v1.OrderService/GetOrder", nil)
	allowReq = allowReq.WithContext(withTestPeer(allowReq.Context(), caller))
	allowRec := httptest.NewRecorder()
	grpcHTTPHandler.ServeHTTP(allowRec, allowReq)
	if allowRec.Code != http.StatusOK {
		t.Fatalf("HTTPHandler on gRPC port allow status = %d, want 200", allowRec.Code)
	}
	denyReq := httptest.NewRequest(http.MethodPost, "http://orders/acme.orders.v1.OrderService/Legacy", nil)
	denyReq = denyReq.WithContext(withTestPeer(denyReq.Context(), caller))
	denyRec := httptest.NewRecorder()
	grpcHTTPHandler.ServeHTTP(denyRec, denyReq)
	if denyRec.Code != http.StatusForbidden {
		t.Fatalf("HTTPHandler on gRPC port deny status = %d, want 403", denyRec.Code)
	}
}

func withTestPeer(ctx interface{ Value(any) any }, id spiffeid.ID) interface {
	Deadline() (time.Time, bool)
	Done() <-chan struct{}
	Err() error
	Value(any) any
} {
	return &testPeerContext{parent: ctx, id: id}
}

type testPeerContext struct {
	parent interface{ Value(any) any }
	id     spiffeid.ID
}

func (c *testPeerContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *testPeerContext) Done() <-chan struct{}       { return nil }
func (c *testPeerContext) Err() error                  { return nil }
func (c *testPeerContext) Value(k any) any {
	if _, ok := k.(peerContextKey); ok {
		return c.id
	}
	return c.parent.Value(k)
}
