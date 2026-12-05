package relay

import (
	"context"
	"errors"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

const (
	// DefaultRelayQuotaMetric is the default UsageQuota metric name metered by
	// UsageQuotaHook when UsageQuotaHookConfig.Metric is empty.
	DefaultRelayQuotaMetric = "relay.bytes"
)

// QuotaConsumer is the minimal metering interface satisfied by *node.QuotaClient.
type QuotaConsumer interface {
	Consume(ctx context.Context, tenant, metric string, amount int64) error
}

// TenantResolver maps a relayed stream's consumer and provider SPIFFE IDs to
// the tenant credited for forwarded bytes.
type TenantResolver func(consumer, provider spiffeid.ID) string

// UsageQuotaHookConfig configures UsageQuotaHook.
type UsageQuotaHookConfig struct {
	// Metric is the quota metric name to charge (defaults to "relay.bytes").
	Metric string
	// DefaultTenant is used when TenantResolver is nil or returns empty.
	// Defaults to model.DefaultTenant.
	DefaultTenant string
	// TenantResolver optionally resolves the tenant dynamically from the stream
	// peer SPIFFE IDs.
	TenantResolver TenantResolver
}

// UsageQuotaHook adapts a fastmesh QuotaConsumer (such as node.Node.Quota())
// to relay.ByteQuotaHook for real-time byte metering and sub-second dual-end
// stream cutoff upon global quota exhaustion.
type UsageQuotaHook struct {
	consumer      QuotaConsumer
	metric        string
	defaultTenant string
	resolve       TenantResolver
}

// NewUsageQuotaHook constructs a ByteQuotaHook backed by consumer.
func NewUsageQuotaHook(consumer QuotaConsumer, cfg UsageQuotaHookConfig) (*UsageQuotaHook, error) {
	if consumer == nil {
		return nil, errors.New("relay: quota consumer required")
	}
	metric := cfg.Metric
	if metric == "" {
		metric = DefaultRelayQuotaMetric
	}
	if !model.ExactName(metric) {
		return nil, model.ErrInvalid
	}
	tenant := cfg.DefaultTenant
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	if !model.ExactName(tenant) {
		return nil, model.ErrInvalid
	}
	return &UsageQuotaHook{
		consumer:      consumer,
		metric:        metric,
		defaultTenant: tenant,
		resolve:       cfg.TenantResolver,
	}, nil
}

// ConsumeBytes meters forwarded bytes against the distributed UsageQuota client.
// Returning a non-nil error (such as model.ErrQuotaExceeded) immediately aborts
// both directions of the relayed HTTP/2 stream.
func (h *UsageQuotaHook) ConsumeBytes(ctx context.Context, consumer, provider spiffeid.ID, bytes int64) error {
	if h == nil || h.consumer == nil {
		return nil
	}
	tenant := h.defaultTenant
	if h.resolve != nil {
		if resolved := h.resolve(consumer, provider); resolved != "" {
			tenant = resolved
		}
	}
	return h.consumer.Consume(ctx, tenant, h.metric, bytes)
}
