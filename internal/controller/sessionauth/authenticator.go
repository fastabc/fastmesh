package sessionauth

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/controller/grpcerr"
	"github.com/fastabc/fastmesh/internal/protocol/enrollment"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func PeerSVID(ctx context.Context) (spiffeid.ID, *x509.Certificate, error) {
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

type Authenticator struct {
	Objects store.ObjectStore
	// NodeObject returns a materialized Node object from the controller's
	// in-memory index when available, avoiding a quorum read on hot RPCs.
	NodeObject      func(nodeID string) (store.Object, bool)
	ContactInterval time.Duration
	DevInsecure     bool
	Cell            string
	CellLabelKey    string
}

// AuthorizeSession verifies the peer against the node record and session scope.
func (s *Authenticator) AuthorizeSession(ctx context.Context, nodeID, requestedTenant string) (model.Node, error) {
	return s.authorizeSession(ctx, nodeID, requestedTenant, false)
}

// AuthorizeReadSession retains identity, tenant and cell checks but cannot
// claim an unassigned node. Followers serve only the leader's enrolled cell.
func (s *Authenticator) AuthorizeReadSession(ctx context.Context, nodeID, requestedTenant string) (model.Node, error) {
	return s.authorizeSession(ctx, nodeID, requestedTenant, true)
}

func (s *Authenticator) authorizeSession(ctx context.Context, nodeID, requestedTenant string, readOnly bool) (model.Node, error) {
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
		id, cert, err := PeerSVID(ctx)
		if err != nil {
			return node, err
		}
		var obj store.Object
		if s.NodeObject != nil {
			var ok bool
			if obj, ok = s.NodeObject(nodeID); !ok {
				obj, err = s.Objects.GetObject(ctx, storekeys.Node(nodeID))
			}
		} else {
			obj, err = s.Objects.GetObject(ctx, storekeys.Node(nodeID))
		}
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return node, status.Error(codes.PermissionDenied, "node is not enrolled")
			}
			return node, grpcerr.FromStoreError(err)
		}
		if err := json.Unmarshal(obj.Data, &node); err != nil {
			return node, status.Error(codes.Internal, "invalid node registration")
		}
		// Enrollment or Registration establishes the workload ID.
		if node.ID != nodeID || node.WorkloadID.IsZero() || node.WorkloadID != id {
			return node, status.Error(codes.PermissionDenied, "node does not belong to peer")
		}
		if node.EnrollmentKey != "" {
			peerKey := enrollment.KeyID(cert.RawSubjectPublicKeyInfo)
			prevValid := node.PreviousEnrollmentKey != "" &&
				node.PreviousEnrollmentKey == peerKey &&
				!node.PreviousEnrollmentKeyUntil.IsZero() &&
				time.Now().UTC().Before(node.PreviousEnrollmentKeyUntil)
			if node.EnrollmentKey != peerKey && !prevValid {
				return node, status.Error(codes.PermissionDenied, "node does not belong to peer")
			}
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
	if err := s.verifyCell(node); err != nil {
		return node, err
	}
	if node.Ephemeral && !readOnly {
		if err := s.recordLastContact(ctx, nodeID, node.Status.LastContact); err != nil {
			return node, err
		}
	}
	return node, nil
}

var (
	errNodeDisabled = errors.New("session auth: node disabled")
	errContactFresh = errors.New("session auth: recent contact already recorded")
)

func (s *Authenticator) recordLastContact(ctx context.Context, nodeID string, lastContact time.Time) error {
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
		if now.Sub(current.Status.LastContact) < interval {
			return errContactFresh
		}
		current.Status.LastContact = now
		return nil
	})
	if err == nil || errors.Is(err, errContactFresh) {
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

func (s *Authenticator) readDevNode(ctx context.Context, nodeID, requestedTenant string) (model.Node, error) {
	obj, err := s.Objects.GetObject(ctx, storekeys.Node(nodeID))
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			tenant := requestedTenant
			if tenant == "" {
				tenant = model.DefaultTenant
			}
			var labels map[string]string
			if s.Cell != "" {
				labels = map[string]string{s.cellLabel(): s.Cell}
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

func (s *Authenticator) verifyCell(node model.Node) error {
	nodeCell := node.ManagedLabels[s.cellLabel()]
	if nodeCell != s.Cell {
		return status.Errorf(codes.FailedPrecondition,
			"node %s belongs to cell %q; this control plane is the cell for %q",
			node.ID, nodeCell, s.Cell)
	}
	return nil
}

func (s *Authenticator) cellLabel() string {
	if s.CellLabelKey != "" {
		return s.CellLabelKey
	}
	return model.CellLabel
}
