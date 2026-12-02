package admission

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/controller/grpcerr"
	"github.com/fastabc/fastmesh/internal/protocol/bootstrap"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func peerSVID(ctx context.Context) (spiffeid.ID, *x509.Certificate, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return spiffeid.ID{}, nil, status.Error(codes.Unauthenticated, "missing mTLS peer")
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return spiffeid.ID{}, nil, status.Error(codes.Unauthenticated, "missing peer SVID")
	}
	id, cert, err := spiffe.PeerIDFromTLS(info.State)
	if err != nil {
		return spiffeid.ID{}, nil, status.Error(codes.Unauthenticated, "invalid peer SVID")
	}
	return id, cert, nil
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
			return node, grpcerr.FromStoreError(err)
		}
	} else {
		id, cert, err := peerSVID(ctx)
		if err != nil {
			return node, err
		}
		obj, err := s.Objects.GetObject(ctx, storekeys.Node(nodeID))
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return node, status.Error(codes.PermissionDenied, "node is not enrolled")
			}
			return node, grpcerr.FromStoreError(err)
		}
		if err := json.Unmarshal(obj.Data, &node); err != nil {
			return node, status.Error(codes.Internal, "invalid node registration")
		}
		// Workload is the bootstrap-owned binding, not reported status.
		if node.ID != nodeID || node.Workload.IsZero() || node.Workload != id ||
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

var errNodeDisabled = errors.New("admission: node disabled")

func (s *Admission) recordLastContact(ctx context.Context, nodeID string, lastContact time.Time) error {
	interval := s.ContactInterval
	if interval <= 0 {
		interval = time.Second
	}
	now := time.Now().UTC()
	if now.Sub(lastContact) < interval {
		return nil
	}
	_, err := store.UpdateJSON(ctx, s.Objects, storekeys.Node(nodeID), 8, func(current *model.Node, exists bool) error {
		if !exists {
			return store.ErrNotFound
		}
		if current.Intent == model.IntentDisabled {
			return errNodeDisabled
		}
		current.Status.LastContact = now
		return nil
	})
	if err == nil {
		return nil
	}
	if errors.Is(err, store.ErrNotFound) {
		return status.Error(codes.PermissionDenied, "node is not enrolled")
	}
	if errors.Is(err, errNodeDisabled) {
		return status.Error(codes.PermissionDenied, "node is disabled")
	}
	var syntaxErr *json.SyntaxError
	var unmarshalErr *json.UnmarshalTypeError
	if errors.As(err, &syntaxErr) || errors.As(err, &unmarshalErr) {
		return status.Error(codes.Internal, "invalid node registration")
	}
	return nil
}

func (s *Admission) readDevNode(ctx context.Context, nodeID, requestedTenant string) (model.Node, error) {
	obj, err := s.Objects.GetObject(ctx, storekeys.Node(nodeID))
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
