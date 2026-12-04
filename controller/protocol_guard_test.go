package controller

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/controller/storeschema"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/election"
	"github.com/fastabc/fastmesh/store/memory"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestServeRejectsUnversionedStore(t *testing.T) {
	ctx := context.Background()

	t.Run("unversioned-non-empty-store", func(t *testing.T) {
		backing := memory.New()
		if _, err := backing.PutObject(ctx, store.Object{
			Key:  store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "payments"},
			Data: []byte(`{}`),
		}); err != nil {
			t.Fatal(err)
		}
		c, err := New(Config{
			ID:          "ctrl-unversioned",
			Objects:     backing,
			Leases:      backing,
			DevInsecure: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		lis := bufconn.Listen(1 << 20)
		defer lis.Close()

		err = c.Serve(ctx, lis)
		if !errors.Is(err, storeschema.ErrStoreSchema) || !errors.Is(err, ErrStoreSchema) || !strings.Contains(err.Error(), "clean reset required") {
			t.Fatalf("Serve(unversioned) = %v, want ErrStoreSchema with clean reset required", err)
		}
		if c.Active() {
			t.Fatal("controller became active despite unversioned store")
		}
		if _, leaseErr := backing.GetLease(ctx, election.LeaseNameFor("")); !errors.Is(leaseErr, store.ErrNotFound) {
			t.Fatalf("lease acquired before schema check: %v", leaseErr)
		}
		if runErr := c.Run(ctx); !errors.Is(runErr, storeschema.ErrStoreSchema) {
			t.Fatalf("Run(unversioned) = %v, want ErrStoreSchema", runErr)
		}
	})

	t.Run("mismatched-schema-version", func(t *testing.T) {
		backing := memory.New()
		if _, err := backing.PutObject(ctx, store.Object{
			Key:  storekeys.StoreSchema(),
			Data: []byte(`{"version":99}`),
		}); err != nil {
			t.Fatal(err)
		}
		c, err := New(Config{
			ID:          "ctrl-bad-schema",
			Objects:     backing,
			Leases:      backing,
			DevInsecure: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		lis := bufconn.Listen(1 << 20)
		defer lis.Close()

		err = c.Serve(ctx, lis)
		if !errors.Is(err, storeschema.ErrStoreSchema) || !strings.Contains(err.Error(), "clean reset required") {
			t.Fatalf("Serve(mismatched schema) = %v, want ErrStoreSchema with clean reset required", err)
		}
	})
}

func TestDiscoveryUnsupportedPlanTypeUnimplemented(t *testing.T) {
	controllerID, workloadID, _ := lifecycleIdentities(t)
	backing := memory.New()

	c, err := New(Config{
		ID:          "ctrl-discovery-v2",
		Objects:     backing,
		Leases:      backing,
		Identity:    controllerID,
		TrustDomain: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lis := bufconn.Listen(1 << 20)
	done := make(chan error, 1)
	go func() { done <- c.Serve(ctx, lis) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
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

	n := model.Node{
		ID:         "node-v2",
		Name:       "payments",
		Tenant:     model.DefaultTenant,
		WorkloadID: workloadID.svid.ID,
		Intent:     model.IntentActive,
		Status: model.NodeStatus{
			ReportedCapabilities: []string{model.PlanCapability},
		},
	}
	nodeData, err := json.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := backing.PutObject(ctx, store.Object{Key: storekeys.Node(n.ID), Data: nodeData}); err != nil {
		t.Fatal(err)
	}

	tlsConfig, err := spiffe.ClientTLSConfig(ctx, workloadID, []string{controllerID.svid.ID.String()}, "test")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(
		"passthrough:///controller",
		grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	client := discoveryv1.NewDiscoveryClient(conn)
	v1TypeURL := strings.TrimSuffix(model.PlanTypeURL, ".v2") + ".v1"
	if v1TypeURL == model.PlanTypeURL {
		t.Fatalf("failed to derive legacy v1 typeURL from %q", model.PlanTypeURL)
	}

	// Positive control: current v2 plan type succeeds on the same node session.
	if _, err := client.FetchSnapshot(ctx, &discoveryv1.FetchSnapshotRequest{
		Node:    &discoveryv1.Node{Id: n.ID},
		TypeUrl: model.PlanTypeURL,
	}); err != nil {
		t.Fatalf("FetchSnapshot(%q) = %v, want nil", model.PlanTypeURL, err)
	}

	// Unary FetchSnapshot with legacy v1 typeURL must return Unimplemented.
	if _, err := client.FetchSnapshot(ctx, &discoveryv1.FetchSnapshotRequest{
		Node:    &discoveryv1.Node{Id: n.ID},
		TypeUrl: v1TypeURL,
	}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("FetchSnapshot(%q) = %v (code %s), want Unimplemented", v1TypeURL, err, status.Code(err))
	}

	// Streaming watch with legacy v1 typeURL must also return Unimplemented.
	stream, err := client.StreamAggregatedResources(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&discoveryv1.DiscoveryRequest{
		Node:    &discoveryv1.Node{Id: n.ID},
		TypeUrl: v1TypeURL,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.Unimplemented {
		t.Fatalf("StreamAggregatedResources(%q) = %v (code %s), want Unimplemented", v1TypeURL, err, status.Code(err))
	}
}
