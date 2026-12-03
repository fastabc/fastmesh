package control

import (
	"context"
	"errors"
	"sync"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/internal/protocol/planwire"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/policy/apply"
	"github.com/fastabc/fastmesh/policy/snapshot"
	"github.com/fastabc/fastmesh/policy/verify"
)

// PlanApplierConfig connects the independent signed plan envelope to the
// transactional pipeline. Verifier should read current identity roots on each
// call; HighWater reads the durable journal watermark, including after restart.
type PlanApplierConfig struct {
	Recipient model.NodeIdentity
	Pipeline  apply.Applier
	Verifier  func(context.Context) (verify.PayloadVerifier, error)
	HighWater func() (int64, error)
}

type PlanApplier struct {
	mu  sync.Mutex
	cfg PlanApplierConfig
}

func NewPlanApplier(cfg PlanApplierConfig) (*PlanApplier, error) {
	if cfg.Pipeline == nil || cfg.Verifier == nil || cfg.HighWater == nil || cfg.Recipient.NodeID == "" || !model.ExactName(cfg.Recipient.Tenant) || cfg.Recipient.Workload.IsZero() {
		return nil, errors.New("mesh: incomplete plan applier configuration")
	}
	return &PlanApplier{cfg: cfg}, nil
}

func (a *PlanApplier) CurrentTopologyHash() string {
	cur := a.cfg.Pipeline.Current()
	if cur == nil {
		return ""
	}
	return cur.TopologyHash
}

func (a *PlanApplier) AcceptFull(ctx context.Context, r *discoveryv1.DiscoveryResponse) error {
	return a.accept(ctx, r.GetTypeUrl(), r.GetVersionInfo(), r.GetResources(), r.GetSnapshotSignature())
}

func (a *PlanApplier) accept(ctx context.Context, typeURL, revision string, resources []*discoveryv1.Resource, signature *discoveryv1.SnapshotSignature) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if typeURL != model.PlanTypeURL || len(resources) != 1 || signature == nil || resources[0].GetResource().GetTypeUrl() != typeURL {
		return errors.New("mesh: missing signed plan envelope")
	}
	highWater, err := a.cfg.HighWater()
	if err != nil {
		return err
	}
	current := a.cfg.Pipeline.Current()
	if current != nil {
		highWater = max(highWater, current.InputRevision)
	}
	v, err := a.cfg.Verifier(ctx)
	if err != nil {
		return err
	}
	sig := snapshot.Signature{Algorithm: signature.Algorithm, KeyID: signature.KeyId, Value: signature.Value, CertChain: signature.CertChain}
	body := resources[0].GetResource().GetValue()
	if err := verify.PlanBody(ctx, typeURL, body, sig, v); err != nil {
		return err
	}
	p, err := planwire.DecodePlan(resources[0])
	if err != nil {
		return err
	}
	if err := verify.PlanRecipient(p, a.cfg.Recipient, highWater, time.Now()); err != nil {
		return err
	}
	if revision != p.TopologyHash {
		return errors.New("mesh: envelope revision mismatch")
	}
	sig.Value = append([]byte(nil), sig.Value...)
	chain := make([][]byte, len(sig.CertChain))
	for i, cert := range sig.CertChain {
		chain[i] = append([]byte(nil), cert...)
	}
	sig.CertChain = chain
	envelope := &snapshot.SignedEnvelope{
		Version:      snapshot.EnvelopeVersion,
		TypeURL:      typeURL,
		TopologyHash: p.TopologyHash,
		Body:         append([]byte(nil), body...),
		Signature:    sig,
	}
	if current != nil && current.Plan != nil {
		old := current.Plan
		if current.RestoreNotAfter.IsZero() && p.InputRevision == old.InputRevision && p.TopologyHash == old.TopologyHash && !p.NotAfter.After(old.NotAfter) {
			// ACK a verified duplicate without extending its signed deadline.
			return nil
		}
	}
	return a.cfg.Pipeline.Commit(ctx, envelope, &p)
}
