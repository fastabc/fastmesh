package model

import (
	"maps"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

const NodeKind = "Node"

const (
	IntentActive   = "active"
	IntentDisabled = "disabled"
)

// DefaultTenant is the default namespace; SystemTenant owns control-plane records.
const (
	DefaultTenant = "default"
	SystemTenant  = "system"
)

// CellLabel is the managed label selecting a controller cell. It is separate
// from operator-defined region labels used for workload placement.
const CellLabel = "fastmesh.io/cell"

// NodeIdentity is the static three-part identity of a registered node.
// The value itself does not assert authentication; controller session auth
// establishes it from the verified mTLS peer and node record.
type NodeIdentity struct {
	Tenant     string
	NodeID     string
	WorkloadID spiffeid.ID
}

// Valid reports whether all three components of the identity are populated and valid.
func (id NodeIdentity) Valid() bool {
	return ExactName(id.Tenant) && ExactName(id.NodeID) && !id.WorkloadID.IsZero()
}

// Node is a registered process-level mesh client with desired intent and reported status.
type Node struct {
	Ephemeral bool   `json:"ephemeral,omitempty"`
	ID        string `json:"id"`
	Name      string `json:"name"`
	Tenant    string `json:"tenant"`
	// EnrollmentKey is the SHA-256 digest of the managed identity public key.
	EnrollmentKey string `json:"enrollment_key,omitempty"`
	// PreviousEnrollmentKey retains the immediately prior key during managed
	// renewal until PreviousEnrollmentKeyUntil (the prior certificate's NotAfter).
	PreviousEnrollmentKey      string            `json:"previous_enrollment_key,omitempty"`
	PreviousEnrollmentKeyUntil time.Time         `json:"previous_enrollment_key_until,omitempty"`
	WorkloadID                 spiffeid.ID       `json:"workload_id,omitzero"`
	ManagedLabels              map[string]string `json:"managed_labels,omitempty"`
	Intent                     string            `json:"intent,omitempty"`
	Generation                 uint64            `json:"generation,omitempty"`
	Status                     NodeStatus        `json:"status,omitempty"`
}

type NodeStatus struct {
	LastContact          time.Time         `json:"last_contact,omitempty"`
	ReportedLabels       map[string]string `json:"reported_labels,omitempty"`
	ReportedCapabilities []string          `json:"reported_capabilities,omitempty"`
	NodeVersion          string            `json:"node_version,omitempty"`
	Runtime              string            `json:"runtime,omitempty"`
	OnboardedAt          time.Time         `json:"onboarded_at,omitempty"`
	ObservedIntent       string            `json:"observed_intent,omitempty"`
	ObservedGeneration   uint64            `json:"observed_generation,omitempty"`
	ObservedAt           time.Time         `json:"observed_at,omitempty"`
}

// ApplyNodeIntent applies the operator-owned part of a Node patch without
// disturbing registration or observed status fields.
func ApplyNodeIntent(node Node, intent string, managedLabels map[string]string) Node {
	if intent != "" {
		node.Intent = intent
	}
	if managedLabels != nil {
		node.ManagedLabels = maps.Clone(managedLabels)
	}
	node.Generation++
	return node
}
