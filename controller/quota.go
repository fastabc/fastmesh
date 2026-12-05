package controller

import (
	"context"
	"time"

	"github.com/fastabc/fastmesh/model"
)

// QuotaConfig tunes the controller's distributed UsageQuota credit-lease manager.
// Zero fields select safe defaults (64 MiB default chunk, 256 KiB min chunk,
// 30s default lease TTL, 2s min lease TTL, 30s checkpoint interval).
type QuotaConfig struct {
	DefaultChunk       int64
	MinChunk           int64
	DefaultLeaseTTL    time.Duration
	MinLeaseTTL        time.Duration
	CheckpointInterval time.Duration
}

// QuotaObserver receives optional callbacks for quota lease syncs, TTL lease
// expirations, and periodic checkpoints. Implementations must be concurrency
// safe and return promptly.
type QuotaObserver interface {
	RecordQuotaSync(tenant, metric string, consumed, granted int64, exhausted bool, elapsed time.Duration)
	RecordQuotaLeaseExpired(tenant, metric string, reclaimed int64)
	RecordQuotaCheckpoint(tenant, metric string, err error)
}

// WithQuotaConfig configures the controller's UsageQuota credit-lease manager.
func WithQuotaConfig(cfg QuotaConfig) Option {
	return func(c *Config) {
		if cfg.DefaultChunk > 0 {
			c.quota.DefaultChunk = cfg.DefaultChunk
		}
		if cfg.MinChunk > 0 {
			c.quota.MinChunk = cfg.MinChunk
		}
		if cfg.DefaultLeaseTTL > 0 {
			c.quota.DefaultLeaseTTL = cfg.DefaultLeaseTTL
		}
		if cfg.MinLeaseTTL > 0 {
			c.quota.MinLeaseTTL = cfg.MinLeaseTTL
		}
		if cfg.CheckpointInterval > 0 {
			c.quota.CheckpointInterval = cfg.CheckpointInterval
		}
	}
}

// WithQuotaObserver attaches an optional observer for quota sync, lease expiry,
// and checkpoint telemetry.
func WithQuotaObserver(obs QuotaObserver) Option {
	return func(c *Config) {
		c.quota.Observer = obs
	}
}

// ApplyQuotaPolicy validates and persists a QuotaPolicy to ObjectStore, updates
// Leader hot state, and broadcasts fastmesh.quota.v1 to subscribed tenant nodes.
func (c *Controller) ApplyQuotaPolicy(ctx context.Context, policy model.QuotaPolicy) error {
	if err := c.requireLeader(); err != nil {
		return err
	}
	return c.quotas.ApplyPolicy(ctx, policy)
}

// DeleteQuotaPolicy removes a QuotaPolicy from ObjectStore and notifies
// subscribed tenant nodes.
func (c *Controller) DeleteQuotaPolicy(ctx context.Context, tenant, metric string) error {
	if err := c.requireLeader(); err != nil {
		return err
	}
	return c.quotas.DeletePolicy(ctx, tenant, metric)
}

// ListQuotaPolicies returns all persisted QuotaPolicies for tenant sorted by Metric.
func (c *Controller) ListQuotaPolicies(ctx context.Context, tenant string) ([]model.QuotaPolicy, error) {
	return c.quotas.ListPolicies(ctx, tenant)
}

// GetQuotaUsage returns the live Leader usage summary for (tenant, metric).
func (c *Controller) GetQuotaUsage(tenant, metric string) (model.QuotaUsageSummary, bool) {
	if c.quotas == nil {
		return model.QuotaUsageSummary{}, false
	}
	return c.quotas.GetUsage(tenant, metric)
}

// ListQuotaUsage returns live Leader usage summaries for tenant (or all tenants
// when tenant is empty), sorted by (Tenant, Metric).
func (c *Controller) ListQuotaUsage(tenant string) []model.QuotaUsageSummary {
	if c.quotas == nil {
		return nil
	}
	return c.quotas.ListUsage(tenant)
}

// ResetQuotaUsage resets cumulative usage and active leases for (tenant, metric),
// persists a fresh checkpoint, and clears global exhaustion if applicable.
func (c *Controller) ResetQuotaUsage(ctx context.Context, tenant, metric string) error {
	if err := c.requireLeader(); err != nil {
		return err
	}
	return c.quotas.ResetUsage(ctx, tenant, metric)
}
