package registration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"maps"
	"slices"
	"time"

	registrationv1 "github.com/fastabc/fastmesh/api/registration/v1"
	"github.com/fastabc/fastmesh/internal/controller/grpcerr"
	"github.com/fastabc/fastmesh/internal/controller/onboarding"
	"github.com/fastabc/fastmesh/internal/controller/sessionauth"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	registrationv1.UnimplementedRegistrationServiceServer
	Tokens              *onboarding.Manager
	DevInsecure         bool
	Cell, TrustDomain   string
	CellLabelKey        string
	ControllerAddresses func() []string
	Now                 func() time.Time
	AuthorizeWrite      func() error
}

// RegisterNode binds a pre-provisioned peer to a node record using a
// registration token and returns the node ID and controller addresses.
func (s *Server) RegisterNode(ctx context.Context, req *registrationv1.RegisterNodeRequest) (*registrationv1.RegisterNodeResponse, error) {
	if s.AuthorizeWrite != nil {
		if err := s.AuthorizeWrite(); err != nil {
			return nil, err
		}
	}
	if s.Tokens == nil {
		return nil, status.Error(codes.Unavailable, "registration not configured")
	}
	expectedTenant := req.GetExpectedTenant()
	if expectedTenant != "" && !model.ExactName(expectedTenant) {
		return nil, status.Error(codes.InvalidArgument, "invalid expected tenant")
	}
	var err error
	var peerID spiffeid.ID
	if !s.DevInsecure {
		peerID, _, err = sessionauth.PeerSVID(ctx)
		if err != nil {
			return nil, err
		}
	}
	id, err := newNodeID()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	label := s.CellLabelKey
	if label == "" {
		label = model.CellLabel
	}
	node, err := s.Tokens.Register(ctx, req.GetRegistrationToken(), peerID.String(), req.GetRequestId(), func(tok onboarding.Token) (model.Node, error) {
		if expectedTenant != "" && expectedTenant != tok.Tenant {
			return model.Node{}, status.Error(codes.PermissionDenied, "tenant does not match registration token")
		}
		node := model.Node{Ephemeral: tok.Ephemeral,
			ID:         id,
			WorkloadID: peerID,
			Name:       req.GetNodeName(),
			Tenant:     tok.Tenant,
			Intent:     model.IntentActive,
		}
		// Inherit authoritative labels from the registration token, then stamp
		// the controller's cell so cell binding cannot be overridden.
		if len(tok.Labels) > 0 || s.Cell != "" {
			node.ManagedLabels = make(map[string]string, len(tok.Labels)+1)
			maps.Copy(node.ManagedLabels, tok.Labels)
			if s.Cell != "" {
				node.ManagedLabels[label] = s.Cell
			}
		}
		capabilities := slices.Clone(req.GetCapabilities())
		if !slices.Contains(capabilities, model.PlanCapability) {
			capabilities = append(capabilities, model.PlanCapability)
		}
		node.Status = model.NodeStatus{
			ReportedLabels: req.GetLabels(), ReportedCapabilities: capabilities,
			NodeVersion: req.GetNodeVersion(), Runtime: req.GetRuntime(), OnboardedAt: s.now(), LastContact: s.now(),
		}
		return node, nil
	})
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Error(codes.PermissionDenied, err.Error())
		}
		return nil, grpcerr.FromError(err)
	}
	// A retry can return an existing node without calling the creation callback.
	if expectedTenant != "" && expectedTenant != node.Tenant {
		return nil, status.Error(codes.PermissionDenied, "tenant does not match registration token")
	}
	// A retry on another cell must not redirect the already-registered node to
	// addresses that cannot serve its committed cell binding.
	if node.ManagedLabels[label] != s.Cell {
		return nil, status.Error(codes.FailedPrecondition, "node is not registered in this controller cell")
	}
	var addrs []string
	if s.ControllerAddresses != nil {
		addrs = s.ControllerAddresses()
	}
	return &registrationv1.RegisterNodeResponse{
		NodeId:              node.ID,
		TrustDomain:         s.TrustDomain,
		ControllerAddresses: addrs,
		Tenant:              node.Tenant,
	}, nil
}

// newNodeID returns a random, collision-resistant node identifier.
func newNodeID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "node-" + hex.EncodeToString(b[:]), nil
}

func (s *Server) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now().UTC()
}
