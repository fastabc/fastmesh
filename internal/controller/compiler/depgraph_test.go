package compiler

import (
	"fmt"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestDepGraphReducesRecompileOver80PercentAt1000Nodes200Services(t *testing.T) {
	const (
		numServices = 200
		numNodes    = 1000
	)
	state := State{
		Services: make(map[string]CompiledService, numServices),
	}

	for s := range numServices {
		svcName := fmt.Sprintf("svc-%03d", s)
		state.Services[svcName] = CompiledService{
			Spec: model.Service{
				Tenant: "default",
				Name:   svcName,
				Ports:  []model.ServicePort{{Name: "http", Protocol: model.ProtocolHTTP}},
			},
		}
		// 1 provider + 4 consumers per service => 5 workloads out of 1000 affected per service change (99.5% reduction!).
		base := (s * 5) % numNodes
		providerID := spiffeid.RequireFromString(fmt.Sprintf("spiffe://example.org/ns/default/sa/node-%04d", base))
		state.BindPolicies = append(state.BindPolicies, model.BindPolicy{
			Tenant:    "default",
			Name:      "bind-" + svcName,
			Service:   svcName,
			Principal: model.Principal{ID: providerID},
		})
		for c := 1; c <= 4; c++ {
			consumerID := spiffeid.RequireFromString(fmt.Sprintf("spiffe://example.org/ns/default/sa/node-%04d", (base+c)%numNodes))
			state.AuthorizationPolicies = append(state.AuthorizationPolicies, model.AuthorizationPolicy{
				Tenant:  "default",
				Name:    fmt.Sprintf("allow-%s-%d", svcName, c),
				Service: svcName,
				Port:    "http",
				Source:  model.Principal{ID: consumerID},
				Action:  model.ActionAllow,
			})
		}
	}

	graph := BuildDepGraph("default", state)
	affected := graph.AffectedWorkloads([]string{"svc-042"})
	if len(affected) != 5 {
		t.Fatalf("AffectedWorkloads(svc-042) = %d workloads, want 5", len(affected))
	}
	reduction := float64(numNodes-len(affected)) / float64(numNodes)
	if reduction < 0.80 {
		t.Fatalf("recompilation reduction = %.2f%%, want >= 80%%", reduction*100)
	}
}

func BenchmarkDepGraphSingleServiceImpact1000Nodes200Services(b *testing.B) {
	const (
		numServices = 200
		numNodes    = 1000
	)
	state := State{Services: make(map[string]CompiledService, numServices)}
	now := time.Now().UTC()
	for s := range numServices {
		svcName := fmt.Sprintf("svc-%03d", s)
		state.Services[svcName] = CompiledService{
			Spec: model.Service{
				Tenant: "default",
				Name:   svcName,
				Ports:  []model.ServicePort{{Name: "http", Protocol: model.ProtocolHTTP}},
			},
		}
		base := (s * 5) % numNodes
		providerID := spiffeid.RequireFromString(fmt.Sprintf("spiffe://example.org/ns/default/sa/node-%04d", base))
		state.BindPolicies = append(state.BindPolicies, model.BindPolicy{
			Tenant:    "default",
			Name:      "bind-" + svcName,
			Service:   svcName,
			Principal: model.Principal{ID: providerID},
		})
		for c := 1; c <= 4; c++ {
			consumerID := spiffeid.RequireFromString(fmt.Sprintf("spiffe://example.org/ns/default/sa/node-%04d", (base+c)%numNodes))
			state.AuthorizationPolicies = append(state.AuthorizationPolicies, model.AuthorizationPolicy{
				Tenant:  "default",
				Name:    fmt.Sprintf("allow-%s-%d", svcName, c),
				Service: svcName,
				Port:    "http",
				Source:  model.Principal{ID: consumerID},
				Action:  model.ActionAllow,
			})
		}
	}
	state.buildIndexes("default")
	graph := BuildDepGraph("default", state)

	b.ResetTimer()
	for b.Loop() {
		for _, id := range graph.AffectedWorkloads([]string{"svc-042"}) {
			_, err := Compile(state, 1, model.NodeIdentity{
				Tenant:     "default",
				NodeID:     id.Path(),
				WorkloadID: id,
			}, now, time.Minute)
			if err != nil {
				b.Fatal(err)
			}
		}
	}
}
