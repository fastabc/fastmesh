package registration

import (
	"context"
	"testing"

	registrationv1 "github.com/fastabc/fastmesh/api/registration/v1"
	"github.com/fastabc/fastmesh/internal/controller/onboarding"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store/memory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRegistrationChecksTenantBeforeConsumingToken(t *testing.T) {
	ctx := context.Background()
	objects := memory.New()
	tokens := onboarding.New(objects)
	token, err := tokens.CreateRegistration(ctx, onboarding.RegistrationTokenRequest{Tenant: "acme", MaxUses: 1})
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{Tokens: tokens, DevInsecure: true}
	req := &registrationv1.RegisterNodeRequest{
		RegistrationToken: token.Raw,
		RequestId:         "0123456789abcdef0123456789abcdef",
		ExpectedTenant:    "other",
	}
	if _, err := s.RegisterNode(ctx, req); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("register in wrong tenant: %v", err)
	}
	stored, err := tokens.Get(ctx, token.Token.ID)
	if err != nil || stored.Uses != 0 {
		t.Fatalf("token uses after rejection = %d, err=%v", stored.Uses, err)
	}
	if nodes, err := objects.ListObjects(ctx, model.SystemTenant, model.NodeKind); err != nil || len(nodes) != 0 {
		t.Fatalf("nodes after rejection = %d, err=%v", len(nodes), err)
	}
	req.ExpectedTenant = "acme"
	registered, err := s.RegisterNode(ctx, req)
	if err != nil || registered.GetTenant() != "acme" || registered.GetNodeId() == "" {
		t.Fatalf("register in correct tenant: %v, err=%v", registered, err)
	}
	req.ExpectedTenant = "other"
	if _, err := s.RegisterNode(ctx, req); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("replay in wrong tenant: %v", err)
	}
}

func TestRegistrationRetryPreservesControllerCell(t *testing.T) {
	ctx := context.Background()
	tokens := onboarding.New(memory.New())
	token, err := tokens.CreateRegistration(ctx, onboarding.RegistrationTokenRequest{MaxUses: 1})
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{Tokens: tokens, DevInsecure: true, Cell: "east", CellLabelKey: "deployment-cell", ControllerAddresses: func() []string { return []string{"east"} }}
	req := &registrationv1.RegisterNodeRequest{RegistrationToken: token.Raw, RequestId: "0123456789abcdef0123456789abcdef"}
	first, err := s.RegisterNode(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	other := *s
	other.Cell, other.ControllerAddresses = "west", func() []string { return []string{"west"} }
	if _, err := other.RegisterNode(ctx, req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("cross-cell retry redirected existing registration: %v", err)
	}
	again, err := s.RegisterNode(ctx, req)
	if err != nil || again.GetNodeId() != first.NodeId || again.GetControllerAddresses()[0] != "east" {
		t.Fatalf("same-cell recovery: %v %v", again, err)
	}
	tok, err := tokens.Get(ctx, token.Token.ID)
	if err != nil || tok.Uses != 1 {
		t.Fatalf("uses=%d err=%v", tok.Uses, err)
	}
}
