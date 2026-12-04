package registration

import (
	"context"
	"testing"

	registrationv1 "github.com/fastabc/fastmesh/api/registration/v1"
	"github.com/fastabc/fastmesh/controller/enrollment"
	"github.com/fastabc/fastmesh/store/memory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRegistrationRetryPreservesControllerCell(t *testing.T) {
	ctx := context.Background()
	tokens := enrollment.New(memory.New())
	token, err := tokens.Create(ctx, enrollment.CreateRequest{MaxUses: 1})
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
