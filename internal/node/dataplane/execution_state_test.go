package dataplane

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestExecutionIndexMatchesLinearAuthorization(t *testing.T) {
	peer := spiffeid.RequireFromString("spiffe://test/allowed")
	other := spiffeid.RequireFromString("spiffe://test/other")
	for _, count := range []int{1, 15, 16, 100} {
		p := &model.Plan{}
		r := New(nil, time.Second)
		for i := range count {
			p.Inbound = append(p.Inbound, model.InboundService{Service: fmt.Sprint(i), Port: model.ServicePort{Name: "api"}, RequiresL7: i%3 == 0, Allow: []model.InboundAllow{{Source: peer, L7: &model.HTTPMatch{Method: "GET", Path: "/ok"}}}})
		}
		r.plan.Store(p, p)
		for _, id := range []spiffeid.ID{peer, other} {
			for _, mode := range []bool{false, true} {
				for _, path := range []string{"/ok", "/no"} {
					for i := range count + 1 {
						ref := model.ServiceRef{Service: fmt.Sprint(i), Port: "api"}
						req := &http.Request{Method: "GET", URL: &url.URL{Path: path}}
						if got, want := r.AllowedInbound(p, ref, id, mode, req), AllowedInbound(p, ref, id, mode, req); got != want {
							t.Fatalf("count=%d service=%d: %v != %v", count, i, got, want)
						}
					}
				}
			}
		}
		old := p
		denied := *p
		denied.Inbound = nil
		r.plan.Store(&denied, &denied)
		// An old captured plan, or a composed host plan, must use its own rules.
		if got, want := r.AllowedInbound(old, model.ServiceRef{Service: "0", Port: "api"}, peer, true, nil), AllowedInbound(old, model.ServiceRef{Service: "0", Port: "api"}, peer, true, nil); got != want {
			t.Fatal("mixed publications")
		}
		if r.AllowedInbound(r.CurrentPlan(), model.ServiceRef{Service: "0", Port: "api"}, peer, true, nil) {
			t.Fatal("stale authorization after revoke")
		}
	}
}

func TestExecutionIndexLookupAndDuplicateSemantics(t *testing.T) {
	p := &model.Plan{}
	for i := range 100 {
		p.Inbound = append(p.Inbound, model.InboundService{Service: fmt.Sprint(i), Port: model.ServicePort{Name: "api"}})
		p.Outbound = append(p.Outbound, model.OutboundService{Service: fmt.Sprint(i), Port: model.ServicePort{Name: "api"}})
	}
	// Normal publication filters duplicates before indexing. Keep the lookup
	// primitive equivalent to the linear oracle even for unfiltered fixtures.
	p.Inbound = append(p.Inbound, p.Inbound[0])
	p.Outbound = append(p.Outbound, p.Outbound[0])
	r := New(nil, time.Second)
	r.plan.Store(p, p)
	for i := range 100 {
		ref := model.ServiceRef{Service: fmt.Sprint(i), Port: "api"}
		if r.Inbound(p, ref) != &p.Inbound[i] || r.outbound(p, ref) != &p.Outbound[i] {
			t.Fatalf("wrong entry for %v", ref)
		}
	}
	if r.outbound(p, model.ServiceRef{Service: "absent", Port: "api"}) != nil {
		t.Fatal("unknown service matched")
	}
	if ci, handled := r.lookupCompiledInbound(p, model.ServiceRef{Service: "absent", Port: "api"}); !handled || ci != nil {
		t.Fatalf("negative lookup fell through: ci=%v handled=%v", ci, handled)
	}
	r.plan.Store(nil, nil)
	if r.outbound(p, model.ServiceRef{Service: "0", Port: "api"}) != &p.Outbound[0] || r.CurrentPlan() != nil {
		t.Fatal("fallback or clear failed")
	}
}

func TestDialPlanDoesNotSignalAvailabilityOnHealthyClosedBreaker(t *testing.T) {
	p := &model.Plan{
		NotAfter: time.Now().Add(time.Minute),
		Outbound: []model.OutboundService{{
			Service: "svc",
			Port:    model.ServicePort{Name: "api", Protocol: model.ProtocolTCP},
		}},
	}
	r := New(nil, time.Second)
	r.plan.Store(p, p)

	r.mu.Lock()
	before := r.changed
	r.mu.Unlock()

	if _, err := r.DialPlan(t.Context(), model.ServiceRef{Service: "svc", Port: "api"}, p); err != model.ErrNoEndpoints {
		t.Fatalf("DialPlan err=%v want ErrNoEndpoints", err)
	}

	r.mu.Lock()
	after := r.changed
	r.mu.Unlock()
	if before != after {
		t.Fatal("DialPlan signaled availability without any breaker transition")
	}
}

func TestExecutionStateSourcePreservesPointerIdentityOnReapplication(t *testing.T) {
	r := New(nil, time.Second)
	input := &model.Plan{
		Tenant:        "default",
		NodeID:        "node-1",
		WorkloadID:    spiffeid.RequireFromString("spiffe://test/workload"),
		InputRevision: 1,
		NotAfter:      time.Now().Add(time.Minute),
	}
	exec1 := r.ExecutionPlan(input, time.Time{})
	r.plan.Store(input, exec1)

	exec2 := r.ExecutionPlan(input, time.Time{})
	if exec2 != exec1 {
		t.Fatal("reapplying identical input plan did not preserve execution plan pointer identity")
	}
}

func BenchmarkExecutionIndexBuild(b *testing.B) {
	for _, count := range []int{1, 100, 1000} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			p := &model.Plan{}
			for i := range count {
				p.Inbound = append(p.Inbound, model.InboundService{Service: fmt.Sprint(i), Port: model.ServicePort{Name: "api"}})
				p.Outbound = append(p.Outbound, model.OutboundService{Service: fmt.Sprint(i), Port: model.ServicePort{Name: "api"}})
			}
			var h planHolder
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				h.Store(p, p)
			}
		})
	}
}

func TestLocalDeadline(t *testing.T) {
	now := time.Now()
	for _, c := range []struct{ signed, previous, want time.Time }{
		{now.Add(time.Minute), time.Time{}, now.Add(time.Minute)},
		{now.Add(time.Minute), now.Add(time.Minute), now.Add(time.Minute)},
		{now.Add(30 * time.Second), now.Add(time.Minute), now.Add(30 * time.Second)},
		{now.Add(2 * time.Minute), now.Add(time.Minute), now.Add(2 * time.Minute)},
	} {
		if got := localDeadline(c.signed, c.previous, now); !got.Equal(c.want) {
			t.Errorf("deadline=%v want=%v", got, c.want)
		}
	}
}

func TestExecutablePlanDropsDuplicateServiceEntries(t *testing.T) {
	id := spiffeid.RequireFromString("spiffe://test/client")
	_, p := runtimePlans(id, spiffeid.RequireFromString("spiffe://test/server"))
	p.Inbound = append(p.Inbound, p.Inbound[0])
	if got := executablePlan(&p); len(got.Inbound) != 0 {
		t.Fatal("duplicate service retained")
	}
	if len(p.Inbound) != 2 {
		t.Fatal("signed input changed")
	}
}

func TestAllowedInboundRequiresHTTPForL7(t *testing.T) {
	id := spiffeid.RequireFromString("spiffe://test/client")
	_, p := runtimePlans(id, spiffeid.RequireFromString("spiffe://test/server"))
	in := &p.Inbound[0]
	in.RequiresL7 = true
	in.Allow[0].L7 = &model.HTTPMatch{Method: "GET", Path: "/allowed"}
	ref := model.ServiceRef{Service: "payments", Port: "api"}
	if AllowedInbound(&p, ref, id, false, nil) {
		t.Fatal("L7 rule admitted raw connection")
	}
	for _, path := range []string{"/allowed", "/denied"} {
		got := AllowedInbound(&p, ref, id, true, &http.Request{Method: "GET", URL: &url.URL{Path: path}})
		if got != (path == "/allowed") {
			t.Errorf("%s allowed=%v", path, got)
		}
	}
	in.Allow = nil
	if AllowedInbound(&p, ref, id, true, nil) {
		t.Fatal("empty allow granted access")
	}
	in.Allow = []model.InboundAllow{{Source: id}}
	if !AllowedInbound(&p, ref, id, true, nil) {
		t.Fatal("authorized L4 rule lost in HTTP mode")
	}
}

func TestExecutionDeadlinesPreserveSignedInputAndUnrenewedLeases(t *testing.T) {
	client := spiffeid.RequireFromString("spiffe://test/client")
	server := spiffeid.RequireFromString("spiffe://test/server")
	p, inbound := runtimePlans(client, server)
	p.NotAfter = p.NotAfter.UTC() // Wire times never carry a monotonic component.
	p.Outbound = []model.OutboundService{{Service: "payments", Port: inbound.Inbound[0].Port, Endpoints: []model.Endpoint{{Tenant: "default", Service: "payments", Port: "api", InstanceID: "one", Owner: server, Address: netip.MustParseAddrPort("127.0.0.1:8443"), Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: time.Now().Add(time.Minute).UTC()}}}}
	p.TopologyHash = compiler.ComputeTopologyHash(p)
	before, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	r := New(nil, time.Second)
	applyPlan := func(p *model.Plan) {
		t.Helper()
		if err := r.Publish(context.Background(), nil, p, time.Time{}); err != nil {
			t.Fatal(err)
		}
	}
	applyPlan(&p)
	first := r.CurrentPlan()
	lease := first.Outbound[0].Endpoints[0].LeaseExpiresAt
	if first.NotAfter == first.NotAfter.Round(0) || lease == lease.Round(0) {
		t.Fatal("wire deadlines were not anchored to the monotonic clock")
	}
	after, _ := json.Marshal(p)
	if string(before) != string(after) || !first.NotAfter.Equal(p.NotAfter) || compiler.ComputeTopologyHash(*first) != p.TopologyHash {
		t.Fatal("anchoring changed the signed input or content hash")
	}
	applyPlan(&p)
	if r.CurrentPlan() != first {
		t.Fatal("same input acquired new local deadlines")
	}
	renewed := p
	renewed.InputRevision++
	renewed.NotAfter = renewed.NotAfter.Add(time.Minute)
	applyPlan(&renewed)
	if got := r.CurrentPlan(); !got.NotAfter.After(first.NotAfter) || got.Outbound[0].Endpoints[0].LeaseExpiresAt != lease {
		t.Fatal("plan renewal extended an unrenewed endpoint lease")
	}
	// An unchanged signed expiry retains its original local anchor even if a
	// later input arrives after a backwards clock adjustment.
	if got := localDeadline(p.NotAfter, first.NotAfter, time.Now().Add(-time.Hour)); got != first.NotAfter {
		t.Fatal("unchanged expiry was reanchored after clock rollback")
	}
	expired := p
	expired.NotAfter = time.Now().Add(-time.Second).UTC()
	applyPlan(&expired)
	if Fresh(r.CurrentPlan()) {
		t.Fatal("an expired signed plan gained validity during anchoring")
	}
}
