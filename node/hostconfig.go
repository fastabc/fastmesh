package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/node/control"
	"github.com/fastabc/fastmesh/internal/node/state"
	"github.com/fastabc/fastmesh/model"
)

// HostConfigUpdate carries one verified, merged HostConfig snapshot for a
// subscribed namespace.
type HostConfigUpdate struct {
	Namespace      string
	Revision       string
	InputRevision  int64
	ContentType    string
	Payload        []byte
	MatchedConfigs []string
	IssuedAt       time.Time
	// FromCache is true when this update was restored on startup from the local
	// StateDir/hostconfig/<namespace>.json Last-Known-Good cache.
	FromCache bool
}

// HostConfigHandler applies a verified HostConfig snapshot in the host
// application. Returning nil atomically persists the snapshot as
// Last-Known-Good and ACKs the controller; returning an error preserves the
// previously active config and NACKs the controller with the error detail.
type HostConfigHandler func(ctx context.Context, update HostConfigUpdate) error

// WithHostConfig subscribes the Node to scoped HostConfig snapshots under
// namespace over the shared SPIFFE mTLS ControlConn().
func WithHostConfig(namespace string, onUpdate HostConfigHandler) Option {
	return func(c *Config) error {
		if !model.ExactName(namespace) {
			return fmt.Errorf("node: invalid hostconfig namespace %q", namespace)
		}
		if onUpdate == nil {
			return fmt.Errorf("node: hostconfig handler required for namespace %q", namespace)
		}
		if c.HostConfigs == nil {
			c.HostConfigs = make(map[string]HostConfigHandler)
		}
		if _, dup := c.HostConfigs[namespace]; dup {
			return fmt.Errorf("node: duplicate hostconfig namespace %q", namespace)
		}
		c.HostConfigs[namespace] = onUpdate
		return nil
	}
}

// HostConfig returns the currently active (last-good) HostConfigUpdate for
// namespace, if one has been restored or applied.
func (n *Node) HostConfig(namespace string) (HostConfigUpdate, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	upd, ok := n.activeHostConfigs[namespace]
	if !ok {
		return HostConfigUpdate{}, false
	}
	upd.Payload = append([]byte(nil), upd.Payload...)
	upd.MatchedConfigs = slices.Clone(upd.MatchedConfigs)
	return upd, true
}

func (n *Node) setActiveHostConfig(namespace string, upd HostConfigUpdate) {
	upd.Payload = append([]byte(nil), upd.Payload...)
	upd.MatchedConfigs = slices.Clone(upd.MatchedConfigs)
	n.mu.Lock()
	if n.activeHostConfigs == nil {
		n.activeHostConfigs = make(map[string]HostConfigUpdate)
	}
	n.activeHostConfigs[namespace] = upd
	n.mu.Unlock()
}

func (n *Node) startHostConfigs(recipient model.NodeIdentity) {
	if len(n.cfg.HostConfigs) == 0 {
		return
	}
	namespaces := make([]string, 0, len(n.cfg.HostConfigs))
	for ns := range n.cfg.HostConfigs {
		namespaces = append(namespaces, ns)
	}
	slices.Sort(namespaces)

	for _, ns := range namespaces {
		applier := &hostConfigApplier{
			node:      n,
			namespace: ns,
			typeURL:   model.HostConfigTypeURL(ns),
			recipient: recipient,
			handler:   n.cfg.HostConfigs[ns],
		}
		// Restore Last-Known-Good synchronously before Start returns so offline
		// or cached startups immediately have their verified config active.
		_ = applier.restore(n.ctx)

		ctrlCfg := control.Config{
			TypeURL:  applier.typeURL,
			Receiver: applier,
			Conn:     n.ControlConn(),
			Node: func() *discoveryv1.Node {
				return &discoveryv1.Node{Id: recipient.NodeID}
			},
			DialOptions: n.dialOptions,
		}
		n.hcWG.Add(1)
		go func(cfg control.Config) {
			defer n.hcWG.Done()
			_ = control.New(cfg).Run(n.ctx, n.controllerAddrs())
		}(ctrlCfg)
	}
}

type hostConfigApplier struct {
	node      *Node
	namespace string
	typeURL   string
	recipient model.NodeIdentity
	handler   HostConfigHandler

	mu        sync.Mutex
	current   *HostConfigUpdate
	highWater int64
}

func (a *hostConfigApplier) CurrentTopologyHash() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.current == nil {
		return ""
	}
	return a.current.Revision
}

func (a *hostConfigApplier) restore(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	env, savedRev, err := a.node.state.LoadHostConfig(a.namespace)
	if err != nil {
		if errors.Is(err, state.ErrNotFound) {
			return nil
		}
		return err
	}
	var snap model.HostConfigSnapshot
	if err := json.Unmarshal(env.Payload, &snap); err != nil {
		return err
	}
	verifyOpts := spiffe.VerifyEnvelopeOptions{
		ExpectedPayloadType: a.typeURL,
		AllowedSignerIDs:    a.node.cfg.AllowedControllerIDs,
		Now:                 time.Now().UTC(),
	}
	if _, err := spiffe.VerifyEnvelope(ctx, a.node.cfg.Identity, env, verifyOpts); err != nil {
		// Allow offline Last-Known-Good restoration if the signer SVID rotated
		// or expired while the node was disconnected, provided the chain was
		// valid when the snapshot was issued.
		if !snap.IssuedAt.IsZero() {
			verifyOpts.Now = snap.IssuedAt
			if _, err2 := spiffe.VerifyEnvelope(ctx, a.node.cfg.Identity, env, verifyOpts); err2 != nil {
				return err2
			}
		} else {
			return err
		}
	}
	if err := a.validateSnapshot(snap, savedRev); err != nil {
		return err
	}
	upd := snapshotToUpdate(snap, true)
	if err := a.handler(ctx, upd); err != nil {
		return err
	}
	a.current = &upd
	a.highWater = max(a.highWater, savedRev)
	a.node.setActiveHostConfig(a.namespace, upd)
	return nil
}

func (a *hostConfigApplier) AcceptFull(ctx context.Context, resp *discoveryv1.DiscoveryResponse) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if resp == nil || resp.GetTypeUrl() != a.typeURL || len(resp.GetResources()) != 1 || resp.GetSnapshotSignature() == nil {
		return errors.New("node: missing signed hostconfig envelope")
	}
	res := resp.GetResources()[0].GetResource()
	if res == nil || res.GetTypeUrl() != a.typeURL {
		return errors.New("node: hostconfig resource type mismatch")
	}
	sig := resp.GetSnapshotSignature()
	body := res.GetValue()
	env := spiffe.Envelope{
		PayloadType: a.typeURL,
		Payload:     append([]byte(nil), body...),
		KeyID:       sig.GetKeyId(),
		Algorithm:   sig.GetAlgorithm(),
		Signature:   append([]byte(nil), sig.GetValue()...),
		CertChain:   spiffe.CloneCertChain(sig.GetCertChain()),
	}
	if _, err := spiffe.VerifyEnvelope(ctx, a.node.cfg.Identity, env, spiffe.VerifyEnvelopeOptions{
		ExpectedPayloadType: a.typeURL,
		AllowedSignerIDs:    a.node.cfg.AllowedControllerIDs,
		Now:                 time.Now().UTC(),
	}); err != nil {
		return err
	}
	var snap model.HostConfigSnapshot
	if err := json.Unmarshal(body, &snap); err != nil {
		return fmt.Errorf("node: decode hostconfig snapshot: %w", err)
	}
	if resp.GetVersionInfo() != snap.Revision {
		return errors.New("node: hostconfig revision mismatch")
	}
	if err := a.validateSnapshot(snap, a.highWater); err != nil {
		return err
	}
	if a.current != nil && a.current.Revision == snap.Revision {
		if snap.InputRevision > a.highWater {
			a.highWater = snap.InputRevision
		}
		return nil
	}
	upd := snapshotToUpdate(snap, false)
	if err := a.handler(ctx, upd); err != nil {
		return err
	}
	if err := a.node.state.SaveHostConfig(a.namespace, snap.InputRevision, env); err != nil {
		return err
	}
	a.current = &upd
	a.highWater = max(a.highWater, snap.InputRevision)
	a.node.setActiveHostConfig(a.namespace, upd)
	return nil
}

func (a *hostConfigApplier) validateSnapshot(snap model.HostConfigSnapshot, minRevision int64) error {
	if !snap.Valid() {
		return model.ErrInvalid
	}
	if snap.Tenant != a.recipient.Tenant || snap.Namespace != a.namespace || snap.NodeID != a.recipient.NodeID || snap.WorkloadID != a.recipient.WorkloadID {
		return errors.New("node: hostconfig recipient mismatch")
	}
	if snap.InputRevision < minRevision {
		return state.ErrRevisionRegression
	}
	return nil
}

func snapshotToUpdate(snap model.HostConfigSnapshot, fromCache bool) HostConfigUpdate {
	return HostConfigUpdate{
		Namespace:      snap.Namespace,
		Revision:       snap.Revision,
		InputRevision:  snap.InputRevision,
		ContentType:    snap.ContentType,
		Payload:        append([]byte(nil), snap.Payload...),
		MatchedConfigs: slices.Clone(snap.MatchedConfigs),
		IssuedAt:       snap.IssuedAt,
		FromCache:      fromCache,
	}
}
