package controller

import (
	"context"
	"encoding/json"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
)

// PlanExplanation describes the exact effective fastmesh.plan.v1 compiled for a
// node together with this replica's local discovery stream diagnostics.
type PlanExplanation struct {
	NodeID        string                `json:"node_id"`
	Tenant        string                `json:"tenant"`
	WorkloadID    string                `json:"workload_id"`
	Cell          string                `json:"cell,omitempty"`
	TopologyEpoch uint64                `json:"topology_epoch"`
	Plan          model.Plan            `json:"plan"`
	LocalStream   *NodeStreamDiagnostic `json:"local_stream,omitempty"`
}

// NodeStreamDiagnostic reports the process-local discovery stream state for one node.
type NodeStreamDiagnostic struct {
	Connected       bool      `json:"connected"`
	LastSentVersion string    `json:"last_sent_version,omitempty"`
	LastAckVersion  string    `json:"last_ack_version,omitempty"`
	LastNACKMessage string    `json:"last_nack_message,omitempty"`
	LastAckAt       time.Time `json:"last_ack_at,omitempty"`
}

// ExplainPlan compiles the effective fastmesh.plan.v1 for nodeID and attaches
// this controller replica's local discovery stream state if present.
func (c *Controller) ExplainPlan(ctx context.Context, nodeID string) (PlanExplanation, error) {
	if nodeID == "" {
		return PlanExplanation{}, model.ErrInvalid
	}
	objects, err := c.readObjects()
	if err != nil {
		return PlanExplanation{}, err
	}
	obj, err := objects.GetObject(ctx, storekeys.Node(nodeID))
	if err != nil {
		return PlanExplanation{}, err
	}
	var n model.Node
	if err := json.Unmarshal(obj.Data, &n); err != nil {
		return PlanExplanation{}, err
	}
	if n.ID == "" {
		return PlanExplanation{}, model.ErrInvalid
	}
	if n.Tenant == "" {
		n.Tenant = model.DefaultTenant
	}

	var (
		decoded  compiler.State
		revision int64
		epoch    uint64
		deadline func(service string, key store.ObjectKey) (time.Time, bool)
	)
	if c.index != nil {
		if captured, ok := c.index.CachedTenantView(n.Tenant); ok && captured != nil {
			decoded, err = captured.DecodedState()
			if err != nil {
				return PlanExplanation{}, err
			}
			revision = captured.Revision
			epoch = captured.TopologyEpoch
			deadline = captured.EndpointDeadline
		}
	}
	if deadline == nil {
		viewer, ok := c.storeViewer()
		if !ok {
			return PlanExplanation{}, store.ErrViewUnsupported
		}
		view, err := viewer.View(ctx, compiler.Ranges(n.Tenant))
		if err != nil {
			return PlanExplanation{}, err
		}
		decoded, err = compiler.Decode(view, n.Tenant)
		if err != nil {
			return PlanExplanation{}, err
		}
		revision = view.Revision
	}

	cell := n.ManagedLabels[c.enrollmentCellLabel()]
	identity := model.NodeIdentity{
		Tenant:     n.Tenant,
		NodeID:     n.ID,
		WorkloadID: n.WorkloadID,
	}
	now := time.Now().UTC().Truncate(time.Second)
	plan, err := compiler.CompileWithOptions(decoded, revision, identity, now, c.cfg.PlanValidity, compiler.CompileOptions{
		Cell:     cell,
		Deadline: deadline,
	})
	if err != nil {
		return PlanExplanation{}, err
	}

	out := PlanExplanation{
		NodeID:        n.ID,
		Tenant:        n.Tenant,
		WorkloadID:    n.WorkloadID.String(),
		Cell:          cell,
		TopologyEpoch: epoch,
		Plan:          plan,
	}
	if ds := c.discoverySrv.Load(); ds != nil {
		if diag := ds.NodeDiagnostic(n.ID); diag != nil {
			out.LocalStream = &NodeStreamDiagnostic{
				Connected:       diag.Connected,
				LastSentVersion: diag.LastSentVersion,
				LastAckVersion:  diag.LastAckVersion,
				LastNACKMessage: diag.LastNACKMessage,
				LastAckAt:       diag.LastAckAt,
			}
		}
	}
	return out, nil
}
