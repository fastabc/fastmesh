package node

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store/memory"
	"google.golang.org/protobuf/types/known/anypb"
)

type planCompileCounter struct {
	compiles atomic.Int64
	signs    atomic.Int64
	nacks    atomic.Int64
	acks     atomic.Int64
}

func (p *planCompileCounter) DiscoveryStreamOpened() func()                                 { return func() {} }
func (p *planCompileCounter) RecordDiscoveryPush(string, error, time.Duration)              {}
func (p *planCompileCounter) RecordDiscoveryAck(ok bool) {
	if ok {
		p.acks.Add(1)
	} else {
		p.nacks.Add(1)
	}
}
func (p *planCompileCounter) RecordPlanCompile(time.Duration, error)   { p.compiles.Add(1) }
func (p *planCompileCounter) RecordPlanSignature(time.Duration, error) { p.signs.Add(1) }
func (p *planCompileCounter) RecordPlanApplied(string, int64)          {}

func TestHostConfigEndToEndMergeNACKOfflineLKGAndPlanIsolation(t *testing.T) {
	issue, _ := lifecycleIssuer(t)
	nodeIDCert, controllerID := issue("edge-gw", 2), issue("controller", 3)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	obs := &planCompileCounter{}
	backing := memory.New()
	c, err := controller.New(
		controller.Config{
			ID:                "hc-ctrl",
			Cell:              "us-west",
			Observer:          obs,
			Objects:           backing,
			Leases:            backing,
			Identity:          controllerID,
			TrustDomain:       "test",
			EndpointTTL:       3 * time.Second,
			PlanValidity:      5 * time.Second,
			ReconcileInterval: 10 * time.Millisecond,
		},
		controller.WithDiscovery(controller.DiscoveryConfig{
			HeartbeatInterval: 200 * time.Millisecond,
			CoalesceWindow:    10 * time.Millisecond,
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctrlCtx, stopCtrl := context.WithCancel(ctx)
	ctrlDone := make(chan error, 1)
	go func() { ctrlDone <- c.Serve(ctrlCtx, lis) }()
	ctrlStopped := false
	stopController := func() {
		if ctrlStopped {
			return
		}
		ctrlStopped = true
		stopCtrl()
		if err := <-ctrlDone; err != nil {
			t.Errorf("controller.Serve: %v", err)
		}
	}
	t.Cleanup(stopController)
	waitUntil(t, ctx, c.Active)

	// Provision node with Cell=us-west (via controller cell) and ManagedLabel tier=edge.
	token, err := c.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{
		Tenant: "default",
		Labels: map[string]string{"tier": "edge"},
	})
	if err != nil {
		t.Fatal(err)
	}

	const ns = "fastgate.proxy.v1"
	// Apply Tenant, Cell, and LabelSelector layers before node starts.
	for _, cfg := range []model.HostConfig{
		{
			Tenant:      "default",
			Namespace:   ns,
			Name:        "tenant-base",
			ContentType: "application/json",
			Payload:     []byte(`{"timeout_ms":3000,"rate_limit":100,"mode":"safe"}`),
		},
		{
			Tenant:      "default",
			Namespace:   ns,
			Name:        "cell-us-west",
			Cell:        "us-west",
			ContentType: "application/json",
			Payload:     []byte(`{"timeout_ms":1500,"region":"west"}`),
		},
		{
			Tenant:        "default",
			Namespace:     ns,
			Name:          "label-edge",
			LabelSelector: map[string]string{"tier": "edge"},
			ContentType:   "application/json",
			Payload:       []byte(`{"rate_limit":500}`),
		},
	} {
		if err := c.ApplyHostConfig(ctx, cfg); err != nil {
			t.Fatalf("ApplyHostConfig(%s): %v", cfg.Name, err)
		}
	}

	var mu sync.Mutex
	var received []HostConfigUpdate
	rejectInvalid := atomic.Bool{}

	stateDir := t.TempDir()
	n, err := Open(ctx, nodeIDCert,
		WithController(lis.Addr().String(), controllerID.svid.ID.String()),
		WithTenant("default"),
		WithRegistrationToken(token.Raw),
		WithStateDir(stateDir),
		WithTimeouts(300*time.Millisecond, 300*time.Millisecond, time.Second),
		WithHostConfig(ns, func(_ context.Context, upd HostConfigUpdate) error {
			var parsed map[string]any
			if len(upd.Payload) > 0 {
				if err := json.Unmarshal(upd.Payload, &parsed); err != nil {
					return err
				}
				if rejectInvalid.Load() && parsed["mode"] == "broken" {
					return errors.New("invalid proxy mode: broken")
				}
			}
			mu.Lock()
			received = append(received, upd)
			mu.Unlock()
			return nil
		}),
	)
	if err != nil {
		t.Fatalf("node.Open: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })

	// 1. Wait for initial merged HostConfig (Tenant + Cell + LabelSelector).
	waitUntil(t, ctx, func() bool {
		upd, ok := n.HostConfig(ns)
		return ok && len(upd.MatchedConfigs) == 3
	})
	upd, _ := n.HostConfig(ns)
	var m map[string]any
	if err := json.Unmarshal(upd.Payload, &m); err != nil {
		t.Fatalf("unmarshal initial payload: %v", err)
	}
	if m["timeout_ms"] != float64(1500) || m["rate_limit"] != float64(500) || m["region"] != "west" || m["mode"] != "safe" {
		t.Fatalf("unexpected initial merged payload: %v", m)
	}

	// Snapshot plan compile/sign counts right after initial mesh plan settles.
	time.Sleep(100 * time.Millisecond)
	compilesBefore := obs.compiles.Load()
	signsBefore := obs.signs.Load()

	// 2. DryRunHostConfig previews NodeID override without mutating store.
	nodeOverride := model.HostConfig{
		Tenant:      "default",
		Namespace:   ns,
		Name:        "node-override",
		NodeID:      n.Status().NodeID,
		ContentType: "application/json",
		Payload:     []byte(`{"rate_limit":999}`),
	}
	dryRes, err := c.DryRunHostConfig(ctx, nodeOverride)
	if err != nil {
		t.Fatalf("DryRunHostConfig: %v", err)
	}
	if !dryRes.Valid || len(dryRes.AffectedNodes) != 1 || dryRes.AffectedNodes[0].NodeID != n.Status().NodeID {
		t.Fatalf("unexpected DryRunHostConfig result: %+v", dryRes)
	}

	// 3. Apply NodeID override (level 4) and verify hot reload + zero plan recompilation.
	if err := c.ApplyHostConfig(ctx, nodeOverride); err != nil {
		t.Fatalf("ApplyHostConfig node-override: %v", err)
	}
	waitUntil(t, ctx, func() bool {
		cur, ok := n.HostConfig(ns)
		if !ok {
			return false
		}
		var doc map[string]any
		return json.Unmarshal(cur.Payload, &doc) == nil && doc["rate_limit"] == float64(999)
	})
	if obs.compiles.Load() != compilesBefore || obs.signs.Load() != signsBefore {
		t.Fatalf("HostConfig update polluted fastmesh.plan.v1: compiles %d->%d, signs %d->%d",
			compilesBefore, obs.compiles.Load(), signsBefore, obs.signs.Load())
	}

	// 4. NACK handling: push a broken config, verify NACK is recorded and old config stays active.
	rejectInvalid.Store(true)
	nacksBefore := obs.nacks.Load()
	goodRev := func() string { u, _ := n.HostConfig(ns); return u.Revision }()
	if err := c.ApplyHostConfig(ctx, model.HostConfig{
		Tenant:      "default",
		Namespace:   ns,
		Name:        "node-override",
		NodeID:      n.Status().NodeID,
		ContentType: "application/json",
		Payload:     []byte(`{"rate_limit":999,"mode":"broken"}`),
	}); err != nil {
		t.Fatalf("ApplyHostConfig broken: %v", err)
	}
	waitUntil(t, ctx, func() bool { return obs.nacks.Load() > nacksBefore })
	if cur, _ := n.HostConfig(ns); cur.Revision != goodRev {
		t.Fatalf("expected broken config to be NACKed and preserve revision %s, got %s", goodRev, cur.Revision)
	}

	// 5. Fix config and verify node accepts the recovery revision.
	if err := c.ApplyHostConfig(ctx, model.HostConfig{
		Tenant:      "default",
		Namespace:   ns,
		Name:        "node-override",
		NodeID:      n.Status().NodeID,
		ContentType: "application/json",
		Payload:     []byte(`{"rate_limit":1234,"mode":"fast"}`),
	}); err != nil {
		t.Fatalf("ApplyHostConfig fixed: %v", err)
	}
	waitUntil(t, ctx, func() bool {
		cur, ok := n.HostConfig(ns)
		if !ok {
			return false
		}
		var doc map[string]any
		return json.Unmarshal(cur.Payload, &doc) == nil && doc["rate_limit"] == float64(1234) && doc["mode"] == "fast"
	})

	// ListHostConfigs and DeleteHostConfig check.
	listed, err := c.ListHostConfigs(ctx, "default", ns)
	if err != nil || len(listed) != 4 {
		t.Fatalf("ListHostConfigs got (%d, %v), want 4", len(listed), err)
	}

	// 6. Offline Last-Known-Good recovery: close node AND stop controller, then
	// restart node with ControlOnly against the dead controller address.
	if err := n.Close(); err != nil {
		t.Fatalf("n.Close: %v", err)
	}
	stopController()

	var cachedUpd HostConfigUpdate
	var cachedCalled atomic.Bool
	offlineNode, err := Open(ctx, nodeIDCert,
		WithController(lis.Addr().String(), controllerID.svid.ID.String()),
		WithTenant("default"),
		WithStateDir(stateDir),
		WithControlOnly(),
		WithTimeouts(200*time.Millisecond, 200*time.Millisecond, time.Second),
		WithHostConfig(ns, func(_ context.Context, upd HostConfigUpdate) error {
			cachedUpd = upd
			cachedCalled.Store(true)
			return nil
		}),
	)
	if err != nil {
		t.Fatalf("offline Open: %v", err)
	}
	defer func() { _ = offlineNode.Close() }()

	if !cachedCalled.Load() || !cachedUpd.FromCache {
		t.Fatalf("expected offline LKG callback with FromCache=true, called=%v fromCache=%v", cachedCalled.Load(), cachedUpd.FromCache)
	}
	var cachedDoc map[string]any
	if err := json.Unmarshal(cachedUpd.Payload, &cachedDoc); err != nil {
		t.Fatalf("unmarshal cached payload: %v", err)
	}
	if cachedDoc["rate_limit"] != float64(1234) || cachedDoc["mode"] != "fast" {
		t.Fatalf("unexpected offline LKG payload: %v", cachedDoc)
	}
}

func TestHostConfigCrossNamespaceReplayRejected(t *testing.T) {
	issue, _ := lifecycleIssuer(t)
	nodeIDCert, controllerID := issue("edge-gw", 2), issue("controller", 3)
	ctx := context.Background()

	n, err := New(Config{
		Identity:             nodeIDCert,
		ControllerAddrs:      []string{"127.0.0.1:1"},
		AllowedControllerIDs: []string{controllerID.svid.ID.String()},
		TrustDomain:          "test",
		Tenant:               "default",
		StateDir:             t.TempDir(),
		ControlOnly:          true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	recipient := model.NodeIdentity{Tenant: "default", NodeID: "node-1", WorkloadID: nodeIDCert.svid.ID}
	snap := model.HostConfigSnapshot{
		Tenant:        "default",
		Namespace:     "ns-b",
		NodeID:        "node-1",
		WorkloadID:    nodeIDCert.svid.ID,
		InputRevision: 1,
		Revision:      "rev-1",
		Payload:       []byte(`{"k":"v"}`),
		IssuedAt:      time.Now().UTC(),
	}
	body, err := json.Marshal(snap)
	if err != nil {
		t.Fatal(err)
	}
	// Sign under ns-a's domain separation typeURL, then attempt to replay as ns-b.
	envA, err := spiffe.SignEnvelope(ctx, controllerID, model.HostConfigTypeURL("ns-a"), body)
	if err != nil {
		t.Fatal(err)
	}

	applierB := &hostConfigApplier{
		node:      n,
		namespace: "ns-b",
		typeURL:   model.HostConfigTypeURL("ns-b"),
		recipient: recipient,
		handler:   func(context.Context, HostConfigUpdate) error { return nil },
	}
	replayed := &discoveryv1.DiscoveryResponse{
		VersionInfo: snap.Revision,
		TypeUrl:     model.HostConfigTypeURL("ns-b"),
		Resources: []*discoveryv1.Resource{{
			Name:    "ns-b",
			Version: snap.Revision,
			Resource: &anypb.Any{
				TypeUrl: model.HostConfigTypeURL("ns-b"),
				Value:   body,
			},
		}},
		SnapshotSignature: &discoveryv1.SnapshotSignature{
			Algorithm: envA.Algorithm,
			KeyId:     envA.KeyID,
			Value:     envA.Signature,
			CertChain: envA.CertChain,
		},
	}
	if err := applierB.AcceptFull(ctx, replayed); !errors.Is(err, spiffe.ErrEnvelopeVerification) {
		t.Fatalf("cross-namespace replay err=%v, want spiffe.ErrEnvelopeVerification", err)
	}
}
