package controller

import (
	"context"

	"github.com/fastabc/fastmesh/internal/controller/endpointrpc"
	"github.com/fastabc/fastmesh/internal/controller/registration"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	endpointv1 "github.com/fastabc/fastmesh/api/endpoint/v1"
	registrationv1 "github.com/fastabc/fastmesh/api/registration/v1"
	"github.com/fastabc/fastmesh/internal/controller/discovery"
	"github.com/fastabc/fastmesh/model"
	"google.golang.org/grpc"
)

// RegisterServices registers Discovery, RegistrationService and EndpointRegistry on one gRPC server.
func (c *Controller) RegisterServices(gs *grpc.Server) {
	dcfg := c.cfg.discovery
	dcfg.Authorize = c.authorizeDiscovery
	dcfg.Builder = discovery.BuilderFunc(c.build)
	dcfg.Watch = c.watch
	discoveryv1.RegisterDiscoveryServer(gs, discovery.New(dcfg))
	registrationv1.RegisterRegistrationServiceServer(gs, &registration.Server{Tokens: c.onboarding, DevInsecure: c.cfg.DevInsecure, Cell: c.cfg.Cell, TrustDomain: c.cfg.TrustDomain, ControllerAddresses: c.controllerAddresses, AuthorizeWrite: c.requireLeader, CellLabelKey: c.cfg.CellLabelKey})
	endpointv1.RegisterEndpointRegistryServer(gs, &endpointrpc.Server{Manager: c.endpoints, AuthorizeSession: func(ctx context.Context, id string) (model.NodeIdentity, error) {
		session, err := c.authorize(ctx, id, "")
		return session.Identity, err
	}})
	for _, register := range c.cfg.grpcRegistrars {
		register(gs)
	}
}
