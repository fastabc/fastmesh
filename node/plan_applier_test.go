package node

import (
	"context"
	"testing"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/internal/controller/catalog"
	"github.com/fastabc/fastmesh/internal/protocol/planwire"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node/control"
	"github.com/fastabc/fastmesh/policy/apply"
	"github.com/fastabc/fastmesh/policy/snapshot"
	"github.com/fastabc/fastmesh/policy/verify"
	"github.com/fastabc/fastmesh/test/fixture"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestPlanApplierPersistsWatermarkAndRejectsInvalidEnvelopes(t *testing.T) {
	for _, typeURL := range []string{model.PlanTypeURL} {
		t.Run(typeURL, func(t *testing.T) { testPlanApplierPersistsWatermark(t, typeURL) })
	}
}

func testPlanApplierPersistsWatermark(t *testing.T, typeURL string) {
	ctx := context.Background()
	controllerID, workloadID, roots := lifecycleIdentities(t)
	recipient := model.NodeIdentity{Tenant: "default", NodeID: "node-payments", Workload: spiffeid.RequireFromString(workloadID.svid.ID.String())}
	st := fixture.OpenState(t, t.TempDir())
	verifier := func(context.Context) (verify.PayloadVerifier, error) {
		return verify.PayloadVerifier{Roots: roots, TrustDomain: spiffeid.RequireTrustDomainFromString("test"), AllowedControllerIDs: []string{controllerID.svid.ID.String()}}, nil
	}
	restoreVerify := func(ctx context.Context, env *snapshot.SignedEnvelope) (*model.Plan, time.Time, error) {
		v, err := verifier(ctx)
		if err != nil {
			return nil, time.Time{}, err
		}
		restoreNotAfter, err := verify.StoredPlanBody(ctx, env.TypeURL, env.Body, env.Signature, v)
		if err != nil {
			return nil, time.Time{}, err
		}
		decoded, err := planwire.DecodePlanBody(env.Body)
		if err != nil {
			return nil, time.Time{}, err
		}
		return &decoded, restoreNotAfter, nil
	}
	pipeline := apply.NewPipeline(st, restoreVerify, nil)
	newApplier := func(pipeline *apply.Pipeline) *control.PlanApplier {
		t.Helper()
		a, err := control.NewPlanApplier(control.PlanApplierConfig{Recipient: recipient, Pipeline: pipeline, Verifier: verifier, HighWater: st.InputRevision})
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	a := newApplier(pipeline)
	if a.CurrentTopologyHash() != "" {
		t.Fatal("unloaded plan reported topology hash")
	}
	p := model.Plan{Tenant: recipient.Tenant, NodeID: recipient.NodeID, Workload: recipient.Workload, InputRevision: 100, NotAfter: time.Now().Add(time.Minute)}
	response := func(p model.Plan) *discoveryv1.DiscoveryResponse {
		t.Helper()
		p.TopologyHash = catalog.ComputeTopologyHash(p)
		resource, err := planwire.PackPlan(p)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := verify.PlanBodySigningPayload(typeURL, resource.Resource.Value)
		if err != nil {
			t.Fatal(err)
		}
		sig, err := snapshot.SignPayload(ctx, controllerID, payload, nil)
		if err != nil {
			t.Fatal(err)
		}
		return &discoveryv1.DiscoveryResponse{TypeUrl: typeURL, VersionInfo: p.TopologyHash, Resources: []*discoveryv1.Resource{resource}, SnapshotSignature: &discoveryv1.SnapshotSignature{Algorithm: sig.Algorithm, KeyId: sig.KeyID, Value: sig.Value, CertChain: sig.CertChain}}
	}
	first := response(p)
	if err := a.AcceptFull(ctx, first); err != nil {
		t.Fatal(err)
	}
	if a.CurrentTopologyHash() != catalog.ComputeTopologyHash(p) {
		t.Fatal("loaded-empty plan lost")
	}
	if got, err := st.InputRevision(); err != nil || got != 100 {
		t.Fatalf("watermark=%d err=%v", got, err)
	}
	before := pipeline.Current()
	if err := a.AcceptFull(ctx, first); err != nil {
		t.Fatal(err)
	}
	if pipeline.Current() != before {
		t.Fatal("replay reapplied or extended deadline")
	}
	for name, mutate := range map[string]func(*model.Plan){
		"old revision":   func(p *model.Plan) { p.InputRevision = 99 },
		"wrong workload": func(p *model.Plan) { p.Workload = spiffeid.RequireFromString("spiffe://test/other") },
		"wrong node":     func(p *model.Plan) { p.NodeID = "other" },
		"wrong tenant":   func(p *model.Plan) { p.Tenant = "other" },
		"expired":        func(p *model.Plan) { p.NotAfter = time.Now().Add(-time.Second) },
	} {
		t.Run(name, func(t *testing.T) {
			bad := p
			mutate(&bad)
			if err := a.AcceptFull(ctx, response(bad)); err == nil {
				t.Fatal("invalid plan accepted")
			}
			if pipeline.Current() != before {
				t.Fatal("invalid plan reached pipeline")
			}
		})
	}
	if err := a.AcceptFull(ctx, &discoveryv1.DiscoveryResponse{TypeUrl: typeURL, VersionInfo: first.VersionInfo}); err == nil {
		t.Fatal("empty heartbeat accepted")
	}
	bad := response(p)
	bad.TypeUrl = "example.snapshot.v1"
	if err := a.AcceptFull(ctx, bad); err == nil {
		t.Fatal("wrong type accepted")
	}
	bad = response(p)
	bad.SnapshotSignature.Value[0] ^= 1
	if err := a.AcceptFull(ctx, bad); err == nil {
		t.Fatal("forged signature accepted")
	}
	p.InputRevision++
	p.NotAfter = p.NotAfter.Add(time.Minute)
	renewal := response(p)
	if err := a.AcceptFull(ctx, renewal); err != nil {
		t.Fatal(err)
	}
	if !pipeline.Current().Plan.NotAfter.Equal(p.NotAfter) {
		t.Fatal("signed renewal lost")
	}
	restarted := apply.NewPipeline(st, restoreVerify, nil)
	if _, err := restarted.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	a = newApplier(restarted)
	if err := a.AcceptFull(ctx, first); err == nil {
		t.Fatal("restart forgot durable watermark")
	}
	if a.CurrentTopologyHash() == "" || restarted.Current().InputRevision != 101 {
		t.Fatal("restart lost plan")
	}
	if !restarted.Current().Plan.NotAfter.Equal(p.NotAfter) {
		t.Fatal("restart changed signed expiry")
	}
}
