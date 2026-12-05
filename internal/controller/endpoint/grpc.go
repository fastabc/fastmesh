package endpoint

import (
	"context"
	"maps"
	"net/netip"

	endpointv1 "github.com/fastabc/fastmesh/api/endpoint/v1"
	"github.com/fastabc/fastmesh/internal/controller/grpcerr"
	"github.com/fastabc/fastmesh/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// SessionInfo carries the authenticated node identity plus authoritative
// control-plane cell and node-reported labels.
type SessionInfo struct {
	Identity model.NodeIdentity
	Cell     string
	Labels   map[string]string
}

// Server adapts Manager to the endpoint.v1.EndpointRegistry gRPC service.
type Server struct {
	endpointv1.UnimplementedEndpointRegistryServer
	Manager          *Manager
	AuthorizeSession func(context.Context, string) (SessionInfo, error)
}

func (s *Server) session(ctx context.Context, nodeID string) (SessionInfo, error) {
	if s.AuthorizeSession == nil {
		return SessionInfo{}, status.Error(codes.Unauthenticated, "endpoint registry unavailable")
	}
	return s.AuthorizeSession(ctx, nodeID)
}

func mergeEndpointLabels(nodeLabels, reqLabels map[string]string) map[string]string {
	if len(nodeLabels) == 0 && len(reqLabels) == 0 {
		return nil
	}
	merged := make(map[string]string, len(nodeLabels)+len(reqLabels))
	maps.Copy(merged, nodeLabels)
	maps.Copy(merged, reqLabels)
	return merged
}

func (s *Server) RegisterEndpoint(ctx context.Context, req *endpointv1.RegisterEndpointRequest) (*endpointv1.EndpointLease, error) {
	session, err := s.session(ctx, req.GetNodeId())
	if err != nil {
		return nil, err
	}
	var addr netip.AddrPort
	if raw := req.GetAddress(); raw != "" {
		addr, err = netip.ParseAddrPort(raw)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "invalid endpoint address")
		}
	}
	relayAddrs := req.GetRelayAddrs()
	relaySlot := req.GetRelaySlot()
	if !addr.IsValid() && (len(relayAddrs) == 0 || !model.ValidRelaySlot(relaySlot)) {
		return nil, status.Error(codes.InvalidArgument, "endpoint requires direct address or valid relay path")
	}
	ep, err := s.Manager.Register(ctx, session.Identity, Registration{
		Service:     req.GetService(),
		Port:        req.GetPort(),
		InstanceID:  req.GetInstanceId(),
		Generation:  req.GetGeneration(),
		Address:     addr,
		RelayAddrs:  relayAddrs,
		RelaySlot:   relaySlot,
		Ready:       req.GetReady(),
		Serving:     req.GetServing(),
		Terminating: req.GetTerminating(),
		Cell:        session.Cell,
		Labels:      mergeEndpointLabels(session.Labels, req.GetLabels()),
	})
	if err != nil {
		return nil, grpcerr.FromError(err)
	}
	return endpointLease(ep), nil
}

func (s *Server) RenewEndpoint(ctx context.Context, req *endpointv1.EndpointRequest) (*endpointv1.EndpointLease, error) {
	session, err := s.session(ctx, req.GetNodeId())
	if err != nil {
		return nil, err
	}
	ep, err := s.Manager.Renew(ctx, session.Identity, req.GetService(), req.GetInstanceId(), req.GetGeneration())
	if err != nil {
		return nil, grpcerr.FromError(err)
	}
	return endpointLease(ep), nil
}

func (s *Server) DeregisterEndpoint(ctx context.Context, req *endpointv1.EndpointRequest) (*emptypb.Empty, error) {
	session, err := s.session(ctx, req.GetNodeId())
	if err != nil {
		return nil, err
	}
	if err = s.Manager.Deregister(ctx, session.Identity, req.GetService(), req.GetInstanceId(), req.GetGeneration()); err != nil {
		return nil, grpcerr.FromError(err)
	}
	return &emptypb.Empty{}, nil
}

func endpointLease(e model.Endpoint) *endpointv1.EndpointLease {
	return &endpointv1.EndpointLease{OwnerWorkloadId: e.Owner.String(), Generation: e.Generation, ExpiresAt: timestamppb.New(e.LeaseExpiresAt)}
}

func (s *Server) SetEndpointServing(ctx context.Context, req *endpointv1.EndpointRequest) (*endpointv1.EndpointLease, error) {
	session, err := s.session(ctx, req.GetNodeId())
	if err != nil {
		return nil, err
	}
	ep, err := s.Manager.SetServing(ctx, session.Identity, req.GetService(), req.GetInstanceId(), req.GetGeneration(), req.GetServing())
	if err != nil {
		return nil, grpcerr.FromError(err)
	}
	return endpointLease(ep), nil
}
