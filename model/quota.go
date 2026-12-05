package model

import (
	"errors"
	"maps"
	"math"
	"slices"
	"time"
)

const (
	// QuotaPolicyKind is the store.ObjectStore kind for persisted QuotaPolicy objects.
	QuotaPolicyKind = "mesh.QuotaPolicy"
	// QuotaCheckpointKind is the store.ObjectStore kind for periodic UsageQuota checkpoints.
	QuotaCheckpointKind = "mesh.QuotaCheckpoint"
	// QuotaTypeURL is the domain-separated Discovery TypeURL and spiffe.Envelope
	// payloadType used to broadcast quota policies and global exhausted sets.
	QuotaTypeURL = "fastmesh.quota.v1"

	// QuotaOnUnreachableDeny fails closed when local credit is exhausted and the
	// control plane is unreachable (default).
	QuotaOnUnreachableDeny = "deny"
	// QuotaOnUnreachableAllowGrace permits local consumption (optionally bounded
	// by GraceAllowance) while disconnected and reconciles usage on reconnect.
	QuotaOnUnreachableAllowGrace = "allow_grace"
)

var (
	// ErrQuotaExceeded is returned when a tenant metric has exhausted its
	// cumulative quota, been suspended, or exceeded its local rate/concurrency cap.
	ErrQuotaExceeded = errors.New("mesh: quota exceeded")
	// ErrQuotaUnreachable is returned when local credit is depleted, the control
	// plane cannot be reached to renew the lease, and OnUnreachable is "deny".
	ErrQuotaUnreachable = errors.New("mesh: quota control plane unreachable")
)

// QuotaPolicy declares distributed usage quota, lease sizing, and optional
// local rate/concurrency bounds for one (Tenant, Metric) pair.
type QuotaPolicy struct {
	Tenant string `json:"tenant"`
	Metric string `json:"metric"`

	// Limit is the cumulative budget for this metric (e.g. bytes or requests).
	// Zero disables cumulative credit leasing (useful when only rate/concurrency
	// limits or suspension are configured).
	Limit int64 `json:"limit,omitempty"`

	// Instantaneous rate and concurrency limits enforced locally via pushed
	// fastmesh.quota.v1 snapshots without synchronous RPC round-trips.
	RateLimitPerSecond float64 `json:"rate_limit_per_second,omitempty"`
	Burst              int64   `json:"burst,omitempty"`
	MaxConcurrent      int64   `json:"max_concurrent,omitempty"`

	// Adaptive credit lease parameters. Zero values select controller defaults.
	DefaultChunk int64         `json:"default_chunk,omitempty"`
	MinChunk     int64         `json:"min_chunk,omitempty"`
	LeaseTTL     time.Duration `json:"lease_ttl,omitempty"`
	MinLeaseTTL  time.Duration `json:"min_lease_ttl,omitempty"`

	// OnUnreachable controls behavior when local credit runs out while the
	// controller is unreachable: "" / "deny" (strict) or "allow_grace".
	OnUnreachable  string `json:"on_unreachable,omitempty"`
	GraceAllowance int64  `json:"grace_allowance,omitempty"`

	// Suspended immediately marks the metric exhausted across all nodes.
	Suspended bool `json:"suspended,omitempty"`

	// CheckpointEvery optionally overrides the controller's default checkpoint
	// flush interval for high-value tenants (e.g. 10s).
	CheckpointEvery time.Duration `json:"checkpoint_every,omitempty"`
}

// Validate checks static invariants of a QuotaPolicy.
func (p QuotaPolicy) Validate() error {
	if !ExactName(p.Tenant) || !ExactName(p.Metric) {
		return ErrInvalid
	}
	if p.Limit < 0 || p.Burst < 0 || p.MaxConcurrent < 0 || p.DefaultChunk < 0 || p.MinChunk < 0 || p.GraceAllowance < 0 {
		return ErrInvalid
	}
	if math.IsNaN(p.RateLimitPerSecond) || math.IsInf(p.RateLimitPerSecond, 0) || p.RateLimitPerSecond < 0 {
		return ErrInvalid
	}
	if p.DefaultChunk > 0 && p.MinChunk > p.DefaultChunk {
		return ErrInvalid
	}
	if p.LeaseTTL < 0 || p.MinLeaseTTL < 0 || p.CheckpointEvery < 0 {
		return ErrInvalid
	}
	if p.LeaseTTL > 0 && p.MinLeaseTTL > p.LeaseTTL {
		return ErrInvalid
	}
	switch p.OnUnreachable {
	case "", QuotaOnUnreachableDeny, QuotaOnUnreachableAllowGrace:
	default:
		return ErrInvalid
	}
	return nil
}

// EffectiveOnUnreachable returns the normalized unreachable fallback policy.
func (p QuotaPolicy) EffectiveOnUnreachable() string {
	if p.OnUnreachable == QuotaOnUnreachableAllowGrace {
		return QuotaOnUnreachableAllowGrace
	}
	return QuotaOnUnreachableDeny
}

// Clone returns a copy of p.
func (p QuotaPolicy) Clone() QuotaPolicy {
	return p
}

// QuotaUsageSummary is the read-only control-plane view of live usage, active
// leases, and checkpoint state for one (Tenant, Metric).
type QuotaUsageSummary struct {
	Tenant         string    `json:"tenant"`
	Metric         string    `json:"metric"`
	Limit          int64     `json:"limit"`
	Used           int64     `json:"used"`
	Leased         int64     `json:"leased"`
	Remaining      int64     `json:"remaining"`
	Exhausted      bool      `json:"exhausted"`
	Suspended      bool      `json:"suspended"`
	ActiveLeases   int       `json:"active_leases"`
	UpdatedAt      time.Time `json:"updated_at"`
	LastCheckpoint time.Time `json:"last_checkpoint,omitempty"`
}

// QuotaCheckpoint is the periodically persisted cold-storage snapshot of a
// (Tenant, Metric) bucket, enabling lossless Leader failover together with
// node idempotent seq_id replay.
type QuotaCheckpoint struct {
	Tenant         string           `json:"tenant"`
	Metric         string           `json:"metric"`
	Used           int64            `json:"used"`
	Exhausted      bool             `json:"exhausted"`
	NodeLastSeq    map[string]int64 `json:"node_last_seq,omitempty"`
	CheckpointedAt time.Time        `json:"checkpointed_at"`
}

// Validate checks static invariants of a QuotaCheckpoint.
func (c QuotaCheckpoint) Validate() error {
	if !ExactName(c.Tenant) || !ExactName(c.Metric) {
		return ErrInvalid
	}
	if c.Used < 0 {
		return ErrInvalid
	}
	for nodeID, seq := range c.NodeLastSeq {
		if nodeID == "" || seq < 0 {
			return ErrInvalid
		}
	}
	return nil
}

// Clone returns a deep copy of c.
func (c QuotaCheckpoint) Clone() QuotaCheckpoint {
	out := c
	if c.NodeLastSeq != nil {
		out.NodeLastSeq = maps.Clone(c.NodeLastSeq)
	}
	return out
}

// QuotaStateSnapshot is the signed per-tenant payload pushed over discoveryv1
// under TypeURL fastmesh.quota.v1. It carries active policies and the globally
// exhausted/suspended metric set for sub-second fleet cutoff.
type QuotaStateSnapshot struct {
	Tenant        string        `json:"tenant"`
	InputRevision int64         `json:"input_revision"`
	Revision      string        `json:"revision"`
	IssuedAt      time.Time     `json:"issued_at"`
	Policies      []QuotaPolicy `json:"policies,omitempty"`
	Exhausted     []string      `json:"exhausted,omitempty"`
}

// Valid checks the authenticated QuotaStateSnapshot invariants.
func (s QuotaStateSnapshot) Valid() bool {
	if !ExactName(s.Tenant) || s.InputRevision < 0 || s.Revision == "" {
		return false
	}
	for _, p := range s.Policies {
		if err := p.Validate(); err != nil || p.Tenant != s.Tenant {
			return false
		}
	}
	for _, m := range s.Exhausted {
		if !ExactName(m) {
			return false
		}
	}
	return true
}

// Clone returns a deep copy of s.
func (s QuotaStateSnapshot) Clone() QuotaStateSnapshot {
	out := s
	if s.Policies != nil {
		out.Policies = slices.Clone(s.Policies)
	}
	if s.Exhausted != nil {
		out.Exhausted = slices.Clone(s.Exhausted)
	}
	return out
}
