package quota

import (
	"context"

	quotav1 "github.com/fastabc/fastmesh/internal/api/quota/v1"
	"github.com/fastabc/fastmesh/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Server implements quotav1.QuotaServiceServer on the controller's shared
// SPIFFE mTLS gRPC server.
type Server struct {
	quotav1.UnimplementedQuotaServiceServer
	Manager          *Manager
	AuthorizeSession func(ctx context.Context, nodeID string) (model.Node, error)
	AuthorizeLeader  func() error
}

// SyncQuota authenticates the calling node session, enforces leadership, and
// applies batched idempotent credit-lease syncs.
func (s *Server) SyncQuota(ctx context.Context, req *quotav1.SyncQuotaRequest) (*quotav1.SyncQuotaResponse, error) {
	if s.Manager == nil {
		return nil, status.Error(codes.Unavailable, "quota manager is not enabled")
	}
	if s.AuthorizeLeader != nil {
		if err := s.AuthorizeLeader(); err != nil {
			return nil, err
		}
	}
	if req == nil || req.GetNodeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "missing node_id")
	}
	if s.AuthorizeSession == nil {
		return nil, status.Error(codes.Internal, "quota session authorizer not configured")
	}
	node, err := s.AuthorizeSession(ctx, req.GetNodeId())
	if err != nil {
		return nil, err
	}
	grants, err := s.Manager.SyncQuota(node.ID, node.Tenant, req.GetDeltas())
	if err != nil {
		return nil, err
	}
	return &quotav1.SyncQuotaResponse{Grants: grants}, nil
}
