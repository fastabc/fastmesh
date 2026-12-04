package controller

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestServiceDeletionCanResumeAfterPartialCommit(t *testing.T) {
	for _, operation := range []string{"DeleteService", "Apply"} {
		t.Run(operation, func(t *testing.T) {
			c, s, session := endpointTestController(t)
			backing := &boundedTxnStore{Store: s, limit: 1}
			c.objects = backing
			ctx := context.Background()
			manager := endpoint.Manager{Objects: s, CanBind: testCanBindFromViewer(s)}
			for _, id := range []string{"one", "two"} {
				if _, err := manager.Register(ctx, session, endpoint.Registration{
					Service: "payments", Port: "api", InstanceID: id, Generation: 1,
					Address: netip.MustParseAddrPort("127.0.0.1:8080"), Ready: true,
				}); err != nil {
					t.Fatal(err)
				}
			}
			if err := c.PutTrafficPolicy(ctx, model.TrafficPolicy{
				Tenant:  "acme",
				Name:    "payments-traffic",
				Service: "payments",
				TrafficConfig: model.TrafficConfig{
					Timeout: &model.TimeoutPolicy{Connect: time.Second},
				},
			}); err != nil {
				t.Fatal(err)
			}
			remove := func(ctx context.Context) error {
				if operation == "Apply" {
					return c.applyAtomic(ctx, backing, "acme", nil)
				}
				return c.DeleteService(ctx, "acme", "payments")
			}
			interrupted, cancel := context.WithCancel(ctx)
			defer cancel()
			backing.onBatch = func() {
				if backing.batches == 2 {
					cancel()
				}
			}
			if err := remove(interrupted); !errors.Is(err, context.Canceled) {
				t.Fatalf("interrupted %s: %v", operation, err)
			}
			if err := remove(ctx); err != nil {
				t.Fatalf("retry %s: %v", operation, err)
			}
			if eps, err := s.ListObjects(ctx, "acme", model.EndpointKind); err != nil || len(eps) != 0 {
				t.Fatalf("endpoints remaining after retry = %d, err=%v", len(eps), err)
			}
			if tps, err := s.ListObjects(ctx, "acme", model.TrafficPolicyKind); err != nil || len(tps) != 0 {
				t.Fatalf("traffic policies remaining after retry = %d, err=%v", len(tps), err)
			}
		})
	}
}

type boundedTxnStore struct {
	*memory.Store
	limit   int
	batches int
	onBatch func()
}

func (s *boundedTxnStore) MaxTransactionChanges() int { return s.limit }

func (s *boundedTxnStore) ApplyObjects(ctx context.Context, changes []store.ObjectChange) error {
	if len(changes) > s.limit {
		return fmt.Errorf("%w: %d > %d", store.ErrTransactionTooLarge, len(changes), s.limit)
	}
	if err := s.Store.ApplyObjects(ctx, changes); err != nil {
		return err
	}
	s.batches++
	if s.onBatch != nil {
		s.onBatch()
	}
	return nil
}

func (s *boundedTxnStore) ApplyObjectsFenced(ctx context.Context, changes []store.ObjectChange, token store.FenceToken) error {
	if len(changes) > s.limit {
		return fmt.Errorf("%w: %d > %d", store.ErrTransactionTooLarge, len(changes), s.limit)
	}
	if err := s.Store.ApplyObjectsFenced(ctx, changes, token); err != nil {
		return err
	}
	s.batches++
	if s.onBatch != nil {
		s.onBatch()
	}
	return nil
}

func TestApplyLargeSpecSplitsSafelyOnBoundedBackend(t *testing.T) {
	controllerID, _, _ := lifecycleIdentities(t)
	backing := &boundedTxnStore{Store: memory.New(), limit: 10}
	c, err := New(Config{
		ID:          "apply-bounded",
		Objects:     backing,
		Leases:      backing.Store,
		Identity:    controllerID,
		TrustDomain: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	})
	for !c.Active() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}

	providerOld := spiffeid.RequireFromString("spiffe://test/workload/provider-old")
	callerOld := spiffeid.RequireFromString("spiffe://test/workload/caller-old")
	callerNew := spiffeid.RequireFromString("spiffe://test/workload/caller-new")

	makeSpec := func(n int, caller spiffeid.ID) MeshSpec {
		svcs := make([]ServiceSpec, 0, n)
		for i := range n {
			svcs = append(svcs, ServiceSpec{
				Name:      fmt.Sprintf("svc-%02d", i),
				Ports:     []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
				Providers: []string{providerOld.String()},
				Allow:     []AllowRule{{From: caller.String(), Port: "http"}},
			})
		}
		return MeshSpec{Services: svcs}
	}

	if err := c.Apply(ctx, makeSpec(12, callerOld)); err != nil {
		t.Fatalf("initial Apply: %v", err)
	}
	if backing.batches < 3 {
		t.Fatalf("batches = %d, want split across multiple transactions", backing.batches)
	}

	// On update from callerOld -> callerNew, every intermediate state must only
	// grant permissions within old ∪ new.
	allowedSources := map[spiffeid.ID]bool{callerOld: true, callerNew: true}
	backing.onBatch = func() {
		view, err := backing.Store.View(ctx, compiler.Ranges(model.DefaultTenant))
		if err != nil {
			t.Errorf("intermediate View: %v", err)
			return
		}
		cat, err := compiler.Decode(view, model.DefaultTenant)
		if err != nil {
			t.Errorf("intermediate Decode: %v", err)
			return
		}
		plan, err := compiler.Compile(cat, view.Revision, model.NodeIdentity{
			Tenant: model.DefaultTenant, NodeID: "p", WorkloadID: providerOld,
		}, time.Now().UTC(), time.Minute)
		if err != nil {
			t.Errorf("intermediate Compile: %v", err)
			return
		}
		for _, in := range plan.Inbound {
			for _, allow := range in.Allow {
				if !allowedSources[allow.Source] {
					t.Errorf("unexpected intermediate source %s", allow.Source)
				}
			}
		}
	}
	if err := c.Apply(ctx, makeSpec(12, callerNew)); err != nil {
		t.Fatalf("update Apply: %v", err)
	}
	svcs, err := backing.ListObjects(ctx, model.DefaultTenant, model.ServiceKind)
	if err != nil || len(svcs) != 12 {
		t.Fatalf("services = %d (%v), want 12", len(svcs), err)
	}
}
