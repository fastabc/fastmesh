package node

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/internal/controller/catalog"
	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/internal/protocol/planwire"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node/control"
	"github.com/fastabc/fastmesh/policy/apply"
	"github.com/fastabc/fastmesh/policy/snapshot"
	"github.com/fastabc/fastmesh/policy/verify"
	"github.com/fastabc/fastmesh/test/fixture"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestSignedUnknownEntriesFailClosedAfterVerification(t *testing.T) {
	controllerID, identity, roots := lifecycleIdentities(t)
	workload := spiffeid.RequireFromString(identity.svid.ID.String())
	_, p := runtimePlans(spiffeid.RequireFromString(controllerID.svid.ID.String()), workload)
	good := p.Inbound[0]
	unknown := good
	unknown.Service = "future"
	unknown.Port.Protocol = "future-protocol"
	malformed := good
	malformed.Service = "invalid"
	malformed.Allow = []model.InboundAllow{{Source: controllerIDToID(controllerID), L7: &model.HTTPMatch{Path: "no-leading-slash"}}}
	p.Inbound = append(p.Inbound, unknown, malformed)
	p.Outbound = []model.OutboundService{{Service: "future", Port: unknown.Port}}
	p.TopologyHash = catalog.ComputeTopologyHash(p)
	body, err := json.Marshal(planwire.FromPlan(p))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := verify.PlanBodySigningPayload(model.PlanTypeURL, body)
	if err != nil {
		t.Fatal(err)
	}
	sig, err := snapshot.SignPayload(context.Background(), controllerID, payload, nil)
	if err != nil {
		t.Fatal(err)
	}
	response := &discoveryv1.DiscoveryResponse{TypeUrl: model.PlanTypeURL, VersionInfo: p.TopologyHash, Resources: []*discoveryv1.Resource{{Name: p.NodeID, Version: p.TopologyHash, Resource: &anypb.Any{TypeUrl: model.PlanTypeURL, Value: body}}}, SnapshotSignature: &discoveryv1.SnapshotSignature{Algorithm: sig.Algorithm, KeyId: sig.KeyID, Value: sig.Value, CertChain: sig.CertChain}}
	st := fixture.OpenState(t, t.TempDir())
	runtime := dataplane.New(testX509Source(identity), time.Second)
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
	pipeline := apply.NewPipeline(st, restoreVerify, runtime.Publish)
	config := control.PlanApplierConfig{Recipient: model.NodeIdentity{Tenant: p.Tenant, NodeID: p.NodeID, Workload: p.Workload}, Pipeline: pipeline, HighWater: st.InputRevision, Verifier: verifier}
	applier, err := control.NewPlanApplier(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := applier.AcceptFull(context.Background(), response); err != nil {
		t.Fatal(err)
	}
	if applier.CurrentTopologyHash() == "" {
		t.Fatal("accepted plan not loaded")
	}
	serving := runtime.CurrentPlan()
	if len(serving.Inbound) != 2 || serving.Inbound[0].Service != "payments" || len(serving.Inbound[1].Allow) != 0 || len(serving.Outbound) != 0 {
		t.Fatalf("unsafe serving plan: %+v", serving)
	}
	if !dataplane.AllowedInbound(serving, ServiceRef{Service: "payments", Port: "api"}, controllerIDToID(controllerID), false, nil) {
		t.Fatal("valid sibling denied")
	}
	if len(pipeline.Current().Plan.Inbound) != 2 || pipeline.Current().TopologyHash != p.TopologyHash || string(pipeline.Current().Envelope.Body) != string(body) {
		t.Fatal("signed journal envelope was altered or unknown protocol was not filtered")
	}
	restoredRuntime := dataplane.New(testX509Source(identity), time.Second)
	restored := apply.NewPipeline(st, restoreVerify, restoredRuntime.Publish)
	if _, err := restored.Restore(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(restoredRuntime.CurrentPlan().Inbound) != 2 || len(restoredRuntime.CurrentPlan().Inbound[1].Allow) != 0 {
		t.Fatal("restart restored unsafe entries")
	}
	response.SnapshotSignature.Value[0] ^= 1
	before := pipeline.Current()
	if err := applier.AcceptFull(context.Background(), response); err == nil {
		t.Fatal("forged signature accepted")
	}
	if pipeline.Current() != before {
		t.Fatal("forged plan changed journal")
	}
}

func controllerIDToID(identity lifecycleIdentity) spiffeid.ID {
	return spiffeid.RequireFromString(identity.svid.ID.String())
}
