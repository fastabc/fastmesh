package endpointrpc

import (
	"context"
	"net/netip"

	endpointv1 "github.com/fastabc/fastmesh/api/endpoint/v1"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/controller/grpcerr"
	"github.com/fastabc/fastmesh/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type Server struct {
	endpointv1.UnimplementedEndpointRegistryServer
	Manager          *endpoint.Manager
	AuthorizeSession func(context.Context, string) (model.NodeIdentity, error)
}

func (s *Server) session(ctx context.Context, nodeID string) (model.NodeIdentity, error) {
	if s.AuthorizeSession == nil {
		return model.NodeIdentity{}, status.Error(codes.Unauthenticated, "endpoint registry unavailable")
	}
	return s.AuthorizeSession(ctx, nodeID)
}

func (s *Server) RegisterEndpoint(ctx context.Context, req *endpointv1.RegisterEndpointRequest) (*endpointv1.EndpointLease, error) {
	session, err := s.session(ctx, req.GetNodeId())
	if err != nil {
		return nil, err
	}
	addr, err := netip.ParseAddrPort(req.GetAddress())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid endpoint address")
	}
	endpoint, err := s.Manager.Register(ctx, session, endpoint.Registration{Service: req.GetService(), Port: req.GetPort(), InstanceID: req.GetInstanceId(), Generation: req.GetGeneration(), Address: addr, Ready: req.GetReady(), Serving: req.GetServing(), Terminating: req.GetTerminating()})
	if err != nil {
		return nil, grpcerr.FromError(err)
	}
	return lease(endpoint), nil
}

func (s *Server) RenewEndpoint(ctx context.Context, req *endpointv1.EndpointRequest) (*endpointv1.EndpointLease, error) {
	session, err := s.session(ctx, req.GetNodeId())
	if err != nil {
		return nil, err
	}
	endpoint, err := s.Manager.Renew(ctx, session, req.GetService(), req.GetInstanceId(), req.GetGeneration())
	if err != nil {
		return nil, grpcerr.FromError(err)
	}
	return lease(endpoint), nil
}

func (s *Server) DeregisterEndpoint(ctx context.Context, req *endpointv1.EndpointRequest) (*emptypb.Empty, error) {
	session, err := s.session(ctx, req.GetNodeId())
	if err != nil {
		return nil, err
	}
	if err = s.Manager.Deregister(ctx, session, req.GetService(), req.GetInstanceId(), req.GetGeneration()); err != nil {
		return nil, grpcerr.FromError(err)
	}
	return &emptypb.Empty{}, nil
}

func lease(e model.Endpoint) *endpointv1.EndpointLease {
	return &endpointv1.EndpointLease{OwnerWorkloadId: e.Owner.String(), Generation: e.Generation, ExpiresAt: timestamppb.New(e.LeaseExpiresAt)}
}

func (s *Server) SetEndpointServing(ctx context.Context, req *endpointv1.EndpointRequest) (*endpointv1.EndpointLease, error) {
	session, err := s.session(ctx, req.GetNodeId())
	if err != nil {
		return nil, err
	}
	endpoint, err := s.Manager.SetServing(ctx, session, req.GetService(), req.GetInstanceId(), req.GetGeneration(), req.GetServing())
	if err != nil {
		return nil, grpcerr.FromError(err)
	}
	return lease(endpoint), nil
}
