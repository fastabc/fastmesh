package model

import (
	"math"
	"testing"
	"time"
)

func TestQuotaPolicyValidate(t *testing.T) {
	valid := QuotaPolicy{
		Tenant:             "acme",
		Metric:             "relay.bytes",
		Limit:              100 << 20,
		RateLimitPerSecond: 1000,
		Burst:              200,
		MaxConcurrent:      64,
		DefaultChunk:       16 << 20,
		MinChunk:           256 << 10,
		LeaseTTL:           30 * time.Second,
		MinLeaseTTL:        2 * time.Second,
		OnUnreachable:      QuotaOnUnreachableAllowGrace,
		GraceAllowance:     1 << 20,
		CheckpointEvery:    10 * time.Second,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid policy, got %v", err)
	}
	if got := valid.EffectiveOnUnreachable(); got != QuotaOnUnreachableAllowGrace {
		t.Fatalf("EffectiveOnUnreachable = %q, want %q", got, QuotaOnUnreachableAllowGrace)
	}
	if got := (QuotaPolicy{Tenant: "acme", Metric: "relay.bytes"}).EffectiveOnUnreachable(); got != QuotaOnUnreachableDeny {
		t.Fatalf("default EffectiveOnUnreachable = %q, want %q", got, QuotaOnUnreachableDeny)
	}

	cases := []struct {
		name   string
		mutate func(*QuotaPolicy)
	}{
		{"empty_tenant", func(p *QuotaPolicy) { p.Tenant = "" }},
		{"empty_metric", func(p *QuotaPolicy) { p.Metric = "" }},
		{"negative_limit", func(p *QuotaPolicy) { p.Limit = -1 }},
		{"nan_rate", func(p *QuotaPolicy) { p.RateLimitPerSecond = math.NaN() }},
		{"inf_rate", func(p *QuotaPolicy) { p.RateLimitPerSecond = math.Inf(1) }},
		{"min_chunk_gt_default", func(p *QuotaPolicy) { p.DefaultChunk = 100; p.MinChunk = 200 }},
		{"min_ttl_gt_ttl", func(p *QuotaPolicy) { p.LeaseTTL = time.Second; p.MinLeaseTTL = 2 * time.Second }},
		{"bad_on_unreachable", func(p *QuotaPolicy) { p.OnUnreachable = "drop" }},
		{"negative_checkpoint", func(p *QuotaPolicy) { p.CheckpointEvery = -time.Second }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := valid.Clone()
			tc.mutate(&p)
			if err := p.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestQuotaCheckpointAndSnapshotValidation(t *testing.T) {
	cp := QuotaCheckpoint{
		Tenant:         "acme",
		Metric:         "relay.bytes",
		Used:           4096,
		Exhausted:      false,
		NodeLastSeq:    map[string]int64{"node-1": 7},
		CheckpointedAt: time.Now().UTC(),
	}
	if err := cp.Validate(); err != nil {
		t.Fatalf("valid checkpoint failed: %v", err)
	}
	cloned := cp.Clone()
	cloned.NodeLastSeq["node-1"] = 99
	if cp.NodeLastSeq["node-1"] != 7 {
		t.Fatalf("Clone did not deep copy NodeLastSeq")
	}

	cp.Used = -1
	if err := cp.Validate(); err == nil {
		t.Fatalf("expected error for negative Used")
	}

	snap := QuotaStateSnapshot{
		Tenant:        "acme",
		InputRevision: 1,
		Revision:      "rev-1",
		IssuedAt:      time.Now().UTC(),
		Policies:      []QuotaPolicy{{Tenant: "acme", Metric: "relay.bytes", Limit: 1024}},
		Exhausted:     []string{"relay.bytes"},
	}
	if !snap.Valid() {
		t.Fatalf("expected valid QuotaStateSnapshot")
	}
	snap.Policies[0].Tenant = "other"
	if snap.Valid() {
		t.Fatalf("expected invalid QuotaStateSnapshot when policy tenant mismatches")
	}
}
