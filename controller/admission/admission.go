package admission

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"time"

	"github.com/fastabc/fastmesh/internal/protocol/bootstrap"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/svid/x509svid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func peerSVID(ctx context.Context) (string, *x509.Certificate, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return "", nil, status.Error(codes.Unauthenticated, "missing mTLS peer")
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(info.State.PeerCertificates) == 0 {
		return "", nil, status.Error(codes.Unauthenticated, "missing peer SVID")
	}
	cert := info.State.PeerCertificates[0]
	id, err := x509svid.IDFromCert(cert)
	if err != nil {
		return "", nil, status.Error(codes.Unauthenticated, "invalid peer SVID")
	}
	return id.String(), cert, nil
}

type Admission struct {
	Objects         store.ObjectStore
	ContactInterval time.Duration
	DevInsecure     bool
	Region          string
	CellLabel       string
}

// AuthorizeSession binds discovery to the enrolled peer, never to a claimed
// Node.Id or tenant. All three discovery entry points use this gate.
func (s *Admission) AuthorizeSession(ctx context.Context, nodeID, requestedTenant string) (model.Node, error) {
	return s.authorizeSession(ctx, nodeID, requestedTenant, false)
}

// AuthorizeReadSession retains identity, tenant and region checks but cannot
// claim an unassigned node. Followers serve only the leader's enrolled region.
func (s *Admission) AuthorizeReadSession(ctx context.Context, nodeID, requestedTenant string) (model.Node, error) {
	return s.authorizeSession(ctx, nodeID, requestedTenant, true)
}

func (s *Admission) authorizeSession(ctx context.Context, nodeID, requestedTenant string, readOnly bool) (model.Node, error) {
	if nodeID == "" {
		return model.Node{}, status.Error(codes.InvalidArgument, "missing node id")
	}
	var node model.Node
	if s.DevInsecure {
		var err error
		node, err = s.readDevNode(ctx, nodeID, requestedTenant)
		if err != nil {
			return node, storeToGRPCError(err)
		}
	} else {
		id, cert, err := peerSVID(ctx)
		if err != nil {
			return node, err
		}
		obj, err := s.Objects.GetObject(ctx, model.NodeKey(nodeID))
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return node, status.Error(codes.PermissionDenied, "node is not enrolled")
			}
			return node, storeToGRPCError(err)
		}
		if err := json.Unmarshal(obj.Data, &node); err != nil {
			return node, status.Error(codes.Internal, "invalid node registration")
		}
		// SpiffeID is the bootstrap-owned binding, not reported status.
		if node.ID != nodeID || node.SpiffeID == "" || node.SpiffeID != id ||
			(node.EnrollmentKey != "" && node.EnrollmentKey != bootstrap.KeyID(cert.RawSubjectPublicKeyInfo)) {
			return node, status.Error(codes.PermissionDenied, "node does not belong to peer")
		}
	}
	if node.Intent == model.IntentDisabled {
		return node, status.Error(codes.PermissionDenied, "node is disabled")
	}
	if node.Tenant == "" {
		node.Tenant = model.DefaultTenant
	}
	if requestedTenant != "" && requestedTenant != node.Tenant {
		return node, status.Error(codes.PermissionDenied, "tenant does not match node registration")
	}
	if err := s.verifyRegion(node); err != nil {
		return node, err
	}
	if node.Ephemeral && !readOnly {
		if err := s.recordLastContact(ctx, nodeID, node.Status.LastContact); err != nil {
			return node, err
		}
	}
	return node, nil
}

func (s *Admission) recordLastContact(ctx context.Context, nodeID string, lastContact time.Time) error {
	interval := s.ContactInterval
	if interval <= 0 {
		interval = time.Second
	}
	now := time.Now().UTC()
	if now.Sub(lastContact) < interval {
		return nil
	}
	for range 8 {
		obj, err := s.Objects.GetObject(ctx, model.NodeKey(nodeID))
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return status.Error(codes.PermissionDenied, "node is not enrolled")
			}
			return nil
		}
		var current model.Node
		if err = json.Unmarshal(obj.Data, &current); err != nil {
			return status.Error(codes.Internal, "invalid node registration")
		}
		if current.Intent == model.IntentDisabled {
			return status.Error(codes.PermissionDenied, "node is disabled")
		}
		reported := current.Status
		reported.LastContact = now
		_, err = store.PutStatusIfVersion(ctx, s.Objects, model.NodeStatusOwner, obj.Key, obj.ResourceVersion, reported)
		if errors.Is(err, store.ErrConflict) {
			if _, fenced := store.LeaderHint(err); fenced {
				return nil
			}
			continue
		}
		return nil
	}
	return nil
}

func (s *Admission) readDevNode(ctx context.Context, nodeID, requestedTenant string) (model.Node, error) {
	obj, err := s.Objects.GetObject(ctx, model.NodeKey(nodeID))
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			tenant := requestedTenant
			if tenant == "" {
				tenant = model.DefaultTenant
			}
			var labels map[string]string
			if s.Region != "" {
				labels = map[string]string{s.cellLabel(): s.Region}
			}
			return model.Node{ID: nodeID, Tenant: tenant, ManagedLabels: labels, Intent: model.IntentActive}, nil
		}
		return model.Node{}, err
	}
	var node model.Node
	if err := json.Unmarshal(obj.Data, &node); err != nil {
		return model.Node{}, status.Error(codes.Internal, "invalid node registration")
	}
	if node.ID == "" {
		node.ID = nodeID
	}
	if node.Intent == "" {
		node.Intent = model.IntentActive
	}
	return node, nil
}

func storeToGRPCError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	default:
		return status.Error(codes.Unavailable, err.Error())
	}
}

func (s *Admission) verifyRegion(node model.Node) error {
	nodeRegion := node.ManagedLabels[s.cellLabel()]
	if nodeRegion != s.Region {
		return status.Errorf(codes.FailedPrecondition,
			"node %s belongs to region %q; this control plane is the cell for %q",
			node.ID, nodeRegion, s.Region)
	}
	return nil
}

func (s *Admission) cellLabel() string {
	if s.CellLabel != "" {
		return s.CellLabel
	}
	return model.CellLabel
}
