package telemetry

import (
	"context"

	telemetryv1 "github.com/fastabc/fastmesh/internal/api/telemetry/v1"
	"github.com/fastabc/fastmesh/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Server implements telemetryv1.TelemetryServiceServer and records validated
// host resource snapshots exclusively into the in-memory MemoryStore.
type Server struct {
	telemetryv1.UnimplementedTelemetryServiceServer
	Store            *MemoryStore
	AuthorizeSession func(ctx context.Context, nodeID string) (model.Node, error)
}

// ReportHostResources authenticates the calling node session, validates the
// snapshot, and stores it in the in-memory TTL ring buffer without touching
// store.ObjectStore.
func (s *Server) ReportHostResources(ctx context.Context, req *telemetryv1.ReportHostResourcesRequest) (*telemetryv1.ReportHostResourcesResponse, error) {
	if s.Store == nil {
		return nil, status.Error(codes.Unavailable, "host resource telemetry is not enabled")
	}
	if req == nil || req.GetNodeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "missing node_id")
	}
	if req.GetSnapshot() == nil {
		return nil, status.Error(codes.InvalidArgument, "missing snapshot")
	}
	if s.AuthorizeSession == nil {
		return nil, status.Error(codes.Internal, "telemetry session authorizer not configured")
	}
	node, err := s.AuthorizeSession(ctx, req.GetNodeId())
	if err != nil {
		return nil, err
	}
	snap := telemetryv1.FromProto(req.GetSnapshot())
	snap.NodeID = node.ID
	snap.Tenant = node.Tenant
	if err := snap.Validate(); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	s.Store.Record(node.Tenant, node.ID, snap)
	return &telemetryv1.ReportHostResourcesResponse{Accepted: true}, nil
}
