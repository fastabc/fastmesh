package controller

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/controller/grpcerr"
	"github.com/fastabc/fastmesh/internal/controller/onboarding"
	eproto "github.com/fastabc/fastmesh/internal/protocol/enrollment"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// SVIDIssuer signs a leaf for the server-assigned ID and CSR public key.
// Implementations may be called concurrently and return a leaf-first DER chain.
type SVIDIssuer interface {
	IssueSVID(context.Context, spiffeid.ID, crypto.PublicKey) ([][]byte, error)
}

// EnrollmentConfig enables enrollment over a host-owned HTTPS listener.
type EnrollmentConfig struct {
	Issuer SVIDIssuer
	// Include every authorized Controller ID in HA deployments.
	// An empty list uses the serving Controller's ID.
	AllowedControllerIDs []string
}

// WithEnrollment enables managed enrollment. The embedding app owns the HTTPS
// listener and authorizes callers of the local token-creation API.
func WithEnrollment(cfg EnrollmentConfig) Option {
	cfg.AllowedControllerIDs = slices.Clone(cfg.AllowedControllerIDs)
	return func(c *Config) { c.enrollment = &cfg }
}

func validateEnrollmentConfig(cfg Config) error {
	if cfg.enrollment == nil {
		return nil
	}
	if cfg.DevInsecure || cfg.enrollment.Issuer == nil || cfg.TrustDomain == "" {
		return errors.New("controller: managed enrollment requires secure mode, trust domain and SVID issuer")
	}
	if td, err := spiffeid.TrustDomainFromString(cfg.TrustDomain); err != nil || td.String() != cfg.TrustDomain {
		return errors.New("controller: invalid enrollment trust domain")
	}
	for _, addr := range cfg.ControllerAddrs {
		if strings.TrimSpace(addr) == "" {
			return errors.New("controller: empty enrollment controller address")
		}
	}
	for _, raw := range cfg.enrollment.AllowedControllerIDs {
		id, err := spiffeid.FromString(raw)
		if err != nil || id.String() != raw || id.TrustDomain().String() != cfg.TrustDomain {
			return errors.New("controller: invalid enrollment controller identity")
		}
	}
	return nil
}

// CreateEnrollmentToken issues a short-lived, single-use enrollment token (fmenroll.*).
// Embedding applications must authorize the requested workload ID and tenant.
func (c *Controller) CreateEnrollmentToken(ctx context.Context, req EnrollmentTokenRequest) (IssuedToken, error) {
	if c.cfg.enrollment == nil {
		return IssuedToken{}, errors.New("controller: managed enrollment is disabled")
	}
	if err := c.requireLeader(); err != nil {
		return IssuedToken{}, err
	}
	svid, ids, err := c.enrollmentIdentity(ctx)
	if err != nil {
		return IssuedToken{}, err
	}
	if _, err := enrollmentWorkload(req.WorkloadID, svid, ids); err != nil {
		return IssuedToken{}, err
	}
	issued, err := c.onboarding.CreateEnrollment(ctx, onboarding.EnrollmentTokenRequest{
		Tenant:      req.Tenant,
		NodeName:    req.NodeName,
		WorkloadID:  req.WorkloadID,
		Description: req.Description,
		TTL:         req.TTL,
		Ephemeral:   req.Ephemeral,
	}, c.cfg.Cell)
	if err != nil {
		return IssuedToken{}, err
	}
	return issuedTokenFromOnboarding(issued), nil
}

// RevokeEnrollmentToken invalidates a token and prevents retrieval of a prior
// enrollment response. Use RevokeNode to remove an already enrolled workload.
func (c *Controller) RevokeEnrollmentToken(ctx context.Context, id string) error {
	if c.cfg.enrollment == nil {
		return errors.New("controller: managed enrollment is disabled")
	}
	if err := c.requireLeader(); err != nil {
		return err
	}
	return c.onboarding.RevokeEnrollment(ctx, id)
}

func (c *Controller) enrollmentIdentity(ctx context.Context) (spiffe.SVID, []string, error) {
	svid, err := c.cfg.Identity.GetSVID(ctx)
	if err != nil {
		return spiffe.SVID{}, nil, err
	}
	if svid.ID.TrustDomain().String() != c.cfg.TrustDomain || len(svid.Bundle) == 0 {
		return spiffe.SVID{}, nil, spiffe.ErrInvalidSVID
	}
	ids := c.cfg.enrollment.AllowedControllerIDs
	if len(ids) == 0 {
		ids = []string{svid.ID.String()}
	} else if !slices.Contains(ids, svid.ID.String()) {
		return spiffe.SVID{}, nil, errors.New("controller: serving identity missing from enrollment allowlist")
	}
	return svid, ids, nil
}

func enrollmentWorkload(raw string, svid spiffe.SVID, ids []string) (spiffeid.ID, error) {
	id, err := spiffeid.FromString(raw)
	if err != nil || id.String() != raw || id.TrustDomain() != svid.ID.TrustDomain() || slices.Contains(ids, raw) {
		return spiffeid.ID{}, model.ErrDenied
	}
	return id, nil
}

// EnrollmentHandler handles POST requests on a server-authenticated HTTPS
// listener. To support renewal, configure TLS to request client certificates
// (tls.RequestClientCert). This handler verifies the renewal peer against mesh
// roots itself, so it must receive the actual TLS handshake.
func (c *Controller) EnrollmentHandler() http.Handler {
	if c.cfg.enrollment == nil {
		return http.NotFoundHandler()
	}
	return http.HandlerFunc(c.serveEnrollment)
}

func (c *Controller) serveEnrollment(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.TLS == nil {
		http.Error(w, "TLS required", http.StatusBadRequest)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	addrs := c.controllerAddresses()
	if !c.Active() || len(addrs) == 0 {
		http.Error(w, "enrollment unavailable", http.StatusServiceUnavailable)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, eproto.MaxRequestSize)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	var req eproto.Request
	if err := dec.Decode(&req); err != nil || dec.Decode(new(any)) != io.EOF || (req.Token == "") == (req.NodeID == "") {
		http.Error(w, "invalid enrollment request", http.StatusBadRequest)
		return
	}
	csr, err := x509.ParseCertificateRequest(req.CSR)
	if err != nil {
		http.Error(w, "invalid certificate request", http.StatusBadRequest)
		return
	}
	key, ok := csr.PublicKey.(*ecdsa.PublicKey)
	if !ok || key.Curve != elliptic.P256() {
		http.Error(w, "invalid certificate request key", http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	svid, ids, err := c.enrollmentIdentity(ctx)
	if err != nil {
		http.Error(w, "enrollment unavailable", http.StatusServiceUnavailable)
		return
	}
	issue := func(ctx context.Context, raw string, key crypto.PublicKey) ([][]byte, error) {
		id, err := enrollmentWorkload(raw, svid, ids)
		if err != nil {
			return nil, err
		}
		chain, err := c.cfg.enrollment.Issuer.IssueSVID(ctx, id, key)
		if err != nil {
			return nil, err
		}
		_, issuedID, err := eproto.VerifyChain(chain, svid.Bundle, key, c.cfg.TrustDomain)
		if err != nil || issuedID != id {
			return nil, spiffe.ErrInvalidSVID
		}
		return chain, nil
	}
	var node model.Node
	var chain [][]byte
	if req.Token != "" {
		node, chain, err = c.registerEnrollment(ctx, req, csr, issue)
	} else {
		node, chain, err = c.renewEnrollment(r, req.NodeID, csr, svid.Bundle, issue)
	}
	if err != nil {
		http.Error(w, "enrollment failed", grpcerr.EnrollmentHTTPStatus(err))
		return
	}
	// A committed result remains bound to its original workload and cell.
	if _, err := enrollmentWorkload(node.WorkloadID.String(), svid, ids); err != nil || node.ManagedLabels[c.enrollmentCellLabel()] != c.cfg.Cell {
		http.Error(w, "enrollment failed", http.StatusForbidden)
		return
	}
	if !c.Active() {
		http.Error(w, "enrollment unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(eproto.Response{
		NodeID: node.ID, Tenant: node.Tenant, TrustDomain: c.cfg.TrustDomain,
		Controllers: addrs, AllowedControllerIDs: ids,
		Chain: chain, Bundle: svid.Bundle,
	})
}

func (c *Controller) registerEnrollment(ctx context.Context, req eproto.Request, csr *x509.CertificateRequest,
	issue func(context.Context, string, crypto.PublicKey) ([][]byte, error),
) (model.Node, [][]byte, error) {
	return c.onboarding.Enroll(ctx, req.Token, c.cfg.Cell, csr, func(tok onboarding.Token, identity onboarding.ManagedIdentity) (model.Node, error) {
		var id [16]byte
		if _, err := rand.Read(id[:]); err != nil {
			return model.Node{}, err
		}
		now := time.Now().UTC()
		capabilities := slices.Clone(req.Capabilities)
		if !slices.Contains(capabilities, model.PlanCapability) {
			capabilities = append(capabilities, model.PlanCapability)
		}
		workload, err := spiffeid.FromString(identity.WorkloadID)
		if err != nil {
			return model.Node{}, err
		}
		node := model.Node{
			ID: "node-" + hex.EncodeToString(id[:]), Name: identity.NodeName, Tenant: tok.Tenant,
			WorkloadID: workload, Ephemeral: tok.Ephemeral, Intent: model.IntentActive,
			Status: model.NodeStatus{OnboardedAt: now, LastContact: now, ReportedCapabilities: capabilities,
				ReportedLabels: req.Labels, NodeVersion: req.NodeVersion, Runtime: req.Runtime},
		}
		if c.cfg.Cell != "" {
			node.ManagedLabels = map[string]string{c.enrollmentCellLabel(): c.cfg.Cell}
		}
		return node, nil
	}, issue)
}

func (c *Controller) renewEnrollment(r *http.Request, nodeID string, csr *x509.CertificateRequest, bundle [][]byte,
	issue func(context.Context, string, crypto.PublicKey) ([][]byte, error),
) (model.Node, [][]byte, error) {
	peers := r.TLS.PeerCertificates
	if !model.ExactName(nodeID) || len(peers) == 0 || csr.CheckSignature() != nil {
		return model.Node{}, nil, model.ErrDenied
	}
	peerChain := make([][]byte, len(peers))
	for i, peer := range peers {
		peerChain[i] = peer.Raw
	}
	leaf, id, err := eproto.VerifyChain(peerChain, bundle, nil, c.cfg.TrustDomain)
	if err != nil {
		return model.Node{}, nil, model.ErrDenied
	}
	peerKey := eproto.KeyID(leaf.RawSubjectPublicKeyInfo)
	nextKey, err := eproto.KeyIDFromPublicKey(csr.PublicKey)
	if err != nil || nextKey == peerKey {
		return model.Node{}, nil, model.ErrDenied
	}
	ctx := r.Context()
	now := time.Now().UTC()
	var issuedChain [][]byte
	var updatedNode model.Node
	errReplay := errors.New("enrollment: renewal replay")
	_, err = store.UpdateJSON(ctx, c.objects, storekeys.Node(nodeID), 8, func(n *model.Node, exists bool) error {
		if !exists || n.ID != nodeID || n.Intent != model.IntentActive || n.WorkloadID != id ||
			n.ManagedLabels[c.enrollmentCellLabel()] != c.cfg.Cell {
			return model.ErrDenied
		}
		switch {
		case n.EnrollmentKey == peerKey:
			if issuedChain == nil {
				var issueErr error
				issuedChain, issueErr = issue(ctx, n.WorkloadID.String(), csr.PublicKey)
				if issueErr != nil {
					return issueErr
				}
			}
			n.PreviousEnrollmentKey = peerKey
			n.PreviousEnrollmentKeyUntil = leaf.NotAfter.UTC()
			n.EnrollmentKey = nextKey
			updatedNode = *n
			return nil
		case n.PreviousEnrollmentKey == peerKey && n.EnrollmentKey == nextKey && !n.PreviousEnrollmentKeyUntil.IsZero() && now.Before(n.PreviousEnrollmentKeyUntil):
			if issuedChain == nil {
				var issueErr error
				issuedChain, issueErr = issue(ctx, n.WorkloadID.String(), csr.PublicKey)
				if issueErr != nil {
					return issueErr
				}
			}
			updatedNode = *n
			return errReplay
		default:
			return model.ErrDenied
		}
	})
	if errors.Is(err, errReplay) {
		return updatedNode, issuedChain, nil
	}
	if err != nil {
		return model.Node{}, nil, err
	}
	return updatedNode, issuedChain, nil
}

func (c *Controller) enrollmentCellLabel() string {
	if c.cfg.CellLabelKey == "" {
		return model.CellLabel
	}
	return c.cfg.CellLabelKey
}
