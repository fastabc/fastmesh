package endpointrpc

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"testing"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	endpointv1 "github.com/fastabc/fastmesh/api/endpoint/v1"
	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/controller/grpcerr"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

var ctx = context.Background()

func put(t *testing.T, s store.ObjectStore, key store.ObjectKey, value any) store.Object {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	obj, err := s.PutObject(ctx, store.Object{Key: key, Data: data})
	if err != nil {
		t.Fatal(err)
	}
	return obj
}
func seed(t *testing.T, s store.ObjectStore) (model.NodeIdentity, endpoint.Registration) {
	t.Helper()

	session := model.NodeIdentity{Tenant: "acme", NodeID: "node-payments", WorkloadID: spiffeid.RequireFromString("spiffe://test/payments")}
	put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "payments"}, map[string]any{"spec": model.Service{Tenant: "acme", Name: "payments", Ports: []model.ServicePort{{Name: "api", Number: 8080, Protocol: "tcp"}}}})
	put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.BindPolicyKind, Name: "payments"}, map[string]any{"spec": model.BindPolicy{Tenant: "acme", Service: "payments", Principal: model.Principal{ID: session.WorkloadID}}})
	return session, endpoint.Registration{Service: "payments", Port: "api", InstanceID: "instance-1", Generation: 1, Address: netip.MustParseAddrPort("127.0.0.1:10001"), Ready: true}
}

func TestRPCErrorClassification(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"generation", endpoint.ErrGeneration, codes.FailedPrecondition},
		{"conflict", store.ErrConflict, codes.Aborted},
		{"not-leader", &store.NotLeaderError{Hint: "controller:9443"}, codes.Unavailable},
		{"not-leader-without-hint", &store.NotLeaderError{}, codes.Unavailable},
		{"denied", endpoint.ErrDenied, codes.PermissionDenied},
		{"invalid", model.ErrInvalid, codes.InvalidArgument},
		{"not-found", store.ErrNotFound, codes.NotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := grpcerr.FromError(fmt.Errorf("wrapped: %w", tc.err))
			if status.Code(err) != tc.code {
				t.Fatalf("code=%v, want %v: %v", status.Code(err), tc.code, err)
			}
			if tc.name == "not-leader" && !strings.Contains(status.Convert(err).Message(), "controller:9443") {
				t.Fatalf("missing leader hint: %v", err)
			}
		})
	}
}

func TestEndpointRPCSharesDiscoveryServerAndSessionAuth(t *testing.T) {
	backing := memory.New()
	session, req := seed(t, backing)
	rpc := &Server{Manager: &endpoint.Manager{Objects: backing, CanBind: func(ctx context.Context, tenant, service string, workload spiffeid.ID) (bool, error) {
		v, err := backing.View(ctx, compiler.Ranges(tenant))
		if err != nil {
			return false, err
		}
		c, err := compiler.Decode(v, tenant)
		if err != nil {
			return false, err
		}
		return c.CanBind(tenant, service, workload), nil
	}}, AuthorizeSession: func(_ context.Context, node string) (model.NodeIdentity, error) {
		if node != session.NodeID {
			return model.NodeIdentity{}, status.Error(codes.PermissionDenied, "node not bound to peer")
		}
		return session, nil
	}}
	server := grpc.NewServer()
	discoveryv1.RegisterDiscoveryServer(server, discoveryv1.UnimplementedDiscoveryServer{})
	endpointv1.RegisterEndpointRegistryServer(server, rpc)
	if len(server.GetServiceInfo()) != 2 {
		t.Fatal("endpoint registry did not share gRPC server")
	}
	lis := bufconn.Listen(1 << 20)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///catalog", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := endpointv1.NewEndpointRegistryClient(conn)
	register := &endpointv1.RegisterEndpointRequest{NodeId: "forged", Service: req.Service, Port: req.Port, InstanceId: req.InstanceID, Generation: req.Generation, Address: req.Address.String(), Ready: true}
	if _, err = client.RegisterEndpoint(ctx, register); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("forged register: %v", err)
	}
	register.NodeId = session.NodeID
	lease, err := client.RegisterEndpoint(ctx, register)
	if err != nil {
		t.Fatal(err)
	}
	if lease.OwnerWorkloadId != session.WorkloadID.String() {
		t.Fatalf("owner=%q", lease.OwnerWorkloadId)
	}
	update := &endpointv1.EndpointRequest{NodeId: "forged", Service: req.Service, InstanceId: req.InstanceID, Generation: 1}
	if _, err = client.RenewEndpoint(ctx, update); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("forged renew: %v", err)
	}
	if _, err = client.DeregisterEndpoint(ctx, update); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("forged deregister: %v", err)
	}
	update.NodeId = session.NodeID
	if _, err = client.RenewEndpoint(ctx, update); err != nil {
		t.Fatal(err)
	}
	if _, err = client.DeregisterEndpoint(ctx, update); err != nil {
		t.Fatal(err)
	}
	if _, err = client.RenewEndpoint(ctx, update); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("missing lease renewal: %v", err)
	}
}

func TestRegisterRPCAdditiveConditions(t *testing.T) {
	s := memory.New()
	session, req := seed(t, s)
	m := &endpoint.Manager{Objects: s, CanBind: func(ctx context.Context, tenant, service string, workload spiffeid.ID) (bool, error) {
		v, err := s.View(ctx, compiler.Ranges(tenant))
		if err != nil {
			return false, err
		}
		c, err := compiler.Decode(v, tenant)
		if err != nil {
			return false, err
		}
		return c.CanBind(tenant, service, workload), nil
	}}
	rpc := Server{Manager: m, AuthorizeSession: func(_ context.Context, _ string) (model.NodeIdentity, error) { return session, nil }}
	for _, terminating := range []bool{false, true} {
		_, err := rpc.RegisterEndpoint(ctx, &endpointv1.RegisterEndpointRequest{NodeId: session.NodeID, Service: req.Service, Port: req.Port, InstanceId: req.InstanceID, Generation: req.Generation, Address: req.Address.String(), Serving: true, Terminating: terminating})
		if err != nil {
			t.Fatal(err)
		}
		v, err := s.View(ctx, compiler.Ranges(session.Tenant))
		if err != nil {
			t.Fatal(err)
		}
		c, err := compiler.Decode(v, session.Tenant)
		if err != nil {
			t.Fatal(err)
		}
		e := c.Services[req.Service].Endpoints[0]
		if !e.Serving || e.Terminating != terminating || e.Ready == terminating {
			t.Fatalf("conditions=%+v", e)
		}
		req.Generation++
	}
}
