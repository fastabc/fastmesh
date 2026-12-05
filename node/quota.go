package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/identity/spiffe"
	quotav1 "github.com/fastabc/fastmesh/internal/api/quota/v1"
	"github.com/fastabc/fastmesh/internal/node/control"
	"github.com/fastabc/fastmesh/internal/node/state"
	"github.com/fastabc/fastmesh/model"
)

const (
	defaultQuotaSyncInterval      = 5 * time.Second
	defaultQuotaRenewWatermark    = 0.30
	defaultQuotaRPCTimeout        = 3 * time.Second
	defaultQuotaCloseFlushTimeout = 2 * time.Second
)

// QuotaClientConfig tunes the node-side distributed UsageQuota credit-lease
// client over the Node's shared SPIFFE mTLS ControlConn().
type QuotaClientConfig struct {
	// SyncInterval is the periodic background sync cadence for reporting
	// consumed deltas and renewing active leases. Defaults to 5s.
	SyncInterval time.Duration
	// RenewWatermark triggers asynchronous background lease renewal when local
	// remaining credit drops to or below this fraction of the granted lease
	// (0 < RenewWatermark < 1). Defaults to 0.30 (30%).
	RenewWatermark float64
	// RPCTimeout bounds each SyncQuota unary RPC. Defaults to 3s.
	RPCTimeout time.Duration
	// CloseFlushTimeout bounds the final best-effort usage flush and lease
	// release executed during Node.Close(). Defaults to 2s.
	CloseFlushTimeout time.Duration
	// DefaultRequestCredit optionally hints the credit chunk size requested
	// from the controller. Zero lets the controller choose via Adaptive Chunking.
	DefaultRequestCredit int64
}

// DefaultQuotaClientConfig returns the recommended QuotaClient configuration
// (5s sync interval, 30% async renewal watermark, 3s RPC timeout, 2s close flush).
func DefaultQuotaClientConfig() QuotaClientConfig {
	return QuotaClientConfig{
		SyncInterval:      defaultQuotaSyncInterval,
		RenewWatermark:    defaultQuotaRenewWatermark,
		RPCTimeout:        defaultQuotaRPCTimeout,
		CloseFlushTimeout: defaultQuotaCloseFlushTimeout,
	}
}

// WithQuotaClient enables the node-side distributed UsageQuota credit-lease
// client and subscribes to fastmesh.quota.v1 over the Node's shared ControlConn().
func WithQuotaClient(cfg QuotaClientConfig) Option {
	return func(c *Config) error {
		if math.IsNaN(cfg.RenewWatermark) || math.IsInf(cfg.RenewWatermark, 0) || cfg.RenewWatermark < 0 || cfg.RenewWatermark >= 1 {
			return fmt.Errorf("node: invalid quota renew_watermark %v", cfg.RenewWatermark)
		}
		if cfg.DefaultRequestCredit < 0 {
			return errors.New("node: quota default_request_credit must be nonnegative")
		}
		norm := normalizeQuotaClientConfig(cfg)
		c.quotaClient = &norm
		return nil
	}
}

func normalizeQuotaClientConfig(cfg QuotaClientConfig) QuotaClientConfig {
	if cfg.SyncInterval <= 0 {
		cfg.SyncInterval = defaultQuotaSyncInterval
	}
	if cfg.RenewWatermark == 0 {
		cfg.RenewWatermark = defaultQuotaRenewWatermark
	}
	if cfg.RPCTimeout <= 0 {
		cfg.RPCTimeout = defaultQuotaRPCTimeout
	}
	if cfg.CloseFlushTimeout <= 0 {
		cfg.CloseFlushTimeout = defaultQuotaCloseFlushTimeout
	}
	return cfg
}

// Quota returns the Node's distributed UsageQuota client if enabled via
// WithQuotaClient, or nil otherwise.
func (n *Node) Quota() *QuotaClient {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.quota
}

type localTokenBucket struct {
	mu       sync.Mutex
	rate     float64
	burst    float64
	tokens   float64
	lastFill time.Time
}

func (tb *localTokenBucket) configure(rate float64, burst int64) {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	if rate <= 0 {
		tb.rate = 0
		tb.burst = 0
		tb.tokens = 0
		return
	}
	b := float64(burst)
	if b <= 0 {
		b = math.Max(rate, 1)
	}
	if tb.rate == 0 {
		tb.tokens = b
		tb.lastFill = time.Now()
	} else if tb.tokens > b {
		tb.tokens = b
	}
	tb.rate = rate
	tb.burst = b
}

func (tb *localTokenBucket) allow(cost int64) bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	if tb.rate <= 0 {
		return true
	}
	now := time.Now()
	if tb.lastFill.IsZero() {
		tb.lastFill = now
		tb.tokens = tb.burst
	} else {
		elapsed := now.Sub(tb.lastFill).Seconds()
		if elapsed > 0 {
			tb.tokens = math.Min(tb.burst, tb.tokens+elapsed*tb.rate)
			tb.lastFill = now
		}
	}
	need := float64(cost)
	if tb.tokens < need {
		return false
	}
	tb.tokens -= need
	return true
}

type localQuotaBucket struct {
	metric string

	// Hot-path lock-free atomics.
	credit         atomic.Int64
	pendingDelta   atomic.Int64
	renewThreshold atomic.Int64
	exhausted      atomic.Bool
	limit          atomic.Int64
	defaultChunk   atomic.Int64
	maxConcurrent  atomic.Int64
	inFlight       atomic.Int64
	allowGrace     atomic.Bool
	graceAllowance atomic.Int64
	graceUsed      atomic.Int64
	unlimited      atomic.Bool
	hasRateLimit   atomic.Bool

	rateLimiter localTokenBucket

	// Per-metric sync serialization and idempotent seq_id state.
	syncMu        sync.Mutex
	nextSeq       int64
	inflightSeq   int64
	inflightDelta int64
	inflightReq   int64
	inflightRel   bool
}

func newLocalQuotaBucket(metric string) *localQuotaBucket {
	return &localQuotaBucket{
		metric:  metric,
		nextSeq: 1,
	}
}

func (b *localQuotaBucket) applyPolicy(p model.QuotaPolicy) {
	b.limit.Store(p.Limit)
	b.defaultChunk.Store(p.DefaultChunk)
	b.maxConcurrent.Store(p.MaxConcurrent)
	b.allowGrace.Store(p.EffectiveOnUnreachable() == model.QuotaOnUnreachableAllowGrace)
	b.graceAllowance.Store(p.GraceAllowance)
	b.unlimited.Store(p.Limit == 0)
	if p.RateLimitPerSecond > 0 {
		b.rateLimiter.configure(p.RateLimitPerSecond, p.Burst)
		b.hasRateLimit.Store(true)
	} else {
		b.hasRateLimit.Store(false)
		b.rateLimiter.configure(0, 0)
	}
	if p.Suspended {
		b.exhausted.Store(true)
		b.credit.Store(0)
	}
}

// QuotaClient executes lock-free local credit deductions, asynchronous 30%
// watermark lease renewals, idempotent seq_id retries, and sub-second hard
// cutoffs driven by signed fastmesh.quota.v1 snapshots.
type QuotaClient struct {
	node      *Node
	recipient model.NodeIdentity
	cfg       QuotaClientConfig
	rpcClient quotav1.QuotaServiceClient

	buckets          sync.Map // map[string]*localQuotaBucket
	snapshotReceived atomic.Bool
	syncWake         chan struct{}

	snapMu        sync.Mutex
	currentRev    string
	highWater     int64
	knownPolicies map[string]model.QuotaPolicy
}

func newQuotaClient(n *Node, recipient model.NodeIdentity, cfg QuotaClientConfig) *QuotaClient {
	return &QuotaClient{
		node:          n,
		recipient:     recipient,
		cfg:           cfg,
		rpcClient:     quotav1.NewQuotaServiceClient(n.ControlConn()),
		syncWake:      make(chan struct{}, 1),
		knownPolicies: make(map[string]model.QuotaPolicy),
	}
}

// Consume deducts amount from the local credit lease for (tenant, metric).
// The hot path uses atomic.Int64 with zero mutex or network blocking, triggers
// async renewal at the configured watermark (default 30%), and immediately
// returns model.ErrQuotaExceeded when globally exhausted or suspended.
func (c *QuotaClient) Consume(ctx context.Context, tenant, metric string, amount int64) error {
	if c == nil {
		return nil
	}
	if amount < 0 || !model.ExactName(metric) {
		return model.ErrInvalid
	}
	if tenant == "" {
		tenant = c.recipient.Tenant
	}
	if tenant != c.recipient.Tenant {
		return model.ErrInvalid
	}

	b := c.bucketFor(metric)
	if b.exhausted.Load() {
		return model.ErrQuotaExceeded
	}
	if amount == 0 {
		return nil
	}
	if b.hasRateLimit.Load() && !b.rateLimiter.allow(amount) {
		return model.ErrQuotaExceeded
	}
	if b.unlimited.Load() {
		return nil
	}
	if b.limit.Load() == 0 && c.snapshotReceived.Load() {
		// Snapshot received and no cumulative policy exists for this metric.
		return nil
	}

	// Fast path: lock-free atomic credit deduction.
	if rem := b.credit.Add(-amount); rem >= 0 {
		b.pendingDelta.Add(amount)
		if rem <= b.renewThreshold.Load() {
			c.triggerSync()
		}
		return nil
	}
	// Restore failed fast-path deduction and enter slow path.
	b.credit.Add(amount)

	if b.exhausted.Load() {
		return model.ErrQuotaExceeded
	}

	reqCredit := c.desiredRequestCredit(b, amount)
	if err := c.syncBucket(ctx, b, false, reqCredit); err != nil {
		// Control plane unreachable while local credit is depleted.
		if b.exhausted.Load() {
			return model.ErrQuotaExceeded
		}
		if b.allowGrace.Load() {
			graceCap := b.graceAllowance.Load()
			if graceCap == 0 {
				b.pendingDelta.Add(amount)
				return nil
			}
			if b.graceUsed.Add(amount) <= graceCap {
				b.pendingDelta.Add(amount)
				return nil
			}
			b.graceUsed.Add(-amount)
			return model.ErrQuotaExceeded
		}
		return model.ErrQuotaUnreachable
	}

	if b.exhausted.Load() {
		return model.ErrQuotaExceeded
	}
	if b.unlimited.Load() {
		return nil
	}

	// Retry lock-free deduction with newly leased credit.
	if rem := b.credit.Add(-amount); rem >= 0 {
		b.pendingDelta.Add(amount)
		if rem <= b.renewThreshold.Load() {
			c.triggerSync()
		}
		return nil
	}
	b.credit.Add(amount)
	return model.ErrQuotaExceeded
}

// Acquire enforces the policy's local MaxConcurrent limit (if configured) for
// (tenant, metric), returning a release function that must be called once when
// the operation finishes.
func (c *QuotaClient) Acquire(_ context.Context, tenant, metric string) (func(), error) {
	if c == nil {
		return func() {}, nil
	}
	if !model.ExactName(metric) {
		return nil, model.ErrInvalid
	}
	if tenant == "" {
		tenant = c.recipient.Tenant
	}
	if tenant != c.recipient.Tenant {
		return nil, model.ErrInvalid
	}
	b := c.bucketFor(metric)
	if b.exhausted.Load() {
		return nil, model.ErrQuotaExceeded
	}
	maxConc := b.maxConcurrent.Load()
	if maxConc <= 0 {
		return func() {}, nil
	}
	for {
		cur := b.inFlight.Load()
		if cur >= maxConc {
			return nil, model.ErrQuotaExceeded
		}
		if b.inFlight.CompareAndSwap(cur, cur+1) {
			var once sync.Once
			return func() {
				once.Do(func() { b.inFlight.Add(-1) })
			}, nil
		}
	}
}

// IsExhausted reports whether (tenant, metric) is currently marked globally
// exhausted or suspended.
func (c *QuotaClient) IsExhausted(tenant, metric string) bool {
	if c == nil {
		return false
	}
	if tenant != "" && tenant != c.recipient.Tenant {
		return false
	}
	if raw, ok := c.buckets.Load(metric); ok {
		return raw.(*localQuotaBucket).exhausted.Load()
	}
	return false
}

// Flush synchronously reports all pending consumed deltas to the controller.
func (c *QuotaClient) Flush(ctx context.Context) error {
	return c.flushAll(ctx, false)
}

func (c *QuotaClient) flushAll(ctx context.Context, releaseLease bool) error {
	var firstErr error
	c.buckets.Range(func(_, v any) bool {
		b := v.(*localQuotaBucket)
		hasPending := b.pendingDelta.Load() > 0 || b.credit.Load() > 0
		if !hasPending {
			b.syncMu.Lock()
			hasPending = b.inflightSeq > 0
			b.syncMu.Unlock()
		}
		if !hasPending {
			return true
		}
		reqCredit := int64(0)
		if !releaseLease && !b.exhausted.Load() && b.limit.Load() > 0 && b.credit.Load() <= b.renewThreshold.Load() {
			reqCredit = c.desiredRequestCredit(b, 0)
		}
		if err := c.syncBucket(ctx, b, releaseLease, reqCredit); err != nil && firstErr == nil {
			firstErr = err
		}
		return true
	})
	return firstErr
}

func (c *QuotaClient) bucketFor(metric string) *localQuotaBucket {
	if raw, ok := c.buckets.Load(metric); ok {
		return raw.(*localQuotaBucket)
	}
	b := newLocalQuotaBucket(metric)
	actual, _ := c.buckets.LoadOrStore(metric, b)
	return actual.(*localQuotaBucket)
}

func (c *QuotaClient) desiredRequestCredit(b *localQuotaBucket, minNeed int64) int64 {
	req := b.defaultChunk.Load()
	if req <= 0 {
		req = c.cfg.DefaultRequestCredit
	}
	if req > 0 && minNeed > req {
		return minNeed
	}
	return req
}

func (c *QuotaClient) triggerSync() {
	select {
	case c.syncWake <- struct{}{}:
	default:
	}
}

func (c *QuotaClient) syncBucket(ctx context.Context, b *localQuotaBucket, releaseLease bool, reqCredit int64) error {
	b.syncMu.Lock()
	defer b.syncMu.Unlock()

	for attempt := range 2 {
		if b.inflightSeq == 0 {
			delta := b.pendingDelta.Swap(0)
			if delta == 0 && reqCredit == 0 && !releaseLease {
				return nil
			}
			b.inflightSeq = b.nextSeq
			b.nextSeq++
			b.inflightDelta = delta
			b.inflightReq = reqCredit
			b.inflightRel = releaseLease
		}

		rpcCtx, cancel := context.WithTimeout(ctx, c.cfg.RPCTimeout)
		resp, err := c.rpcClient.SyncQuota(rpcCtx, &quotav1.SyncQuotaRequest{
			NodeId: c.recipient.NodeID,
			Deltas: []*quotav1.QuotaUsageDelta{{
				Tenant:        c.recipient.Tenant,
				Metric:        b.metric,
				ConsumedDelta: b.inflightDelta,
				RequestCredit: b.inflightReq,
				SeqId:         b.inflightSeq,
				ReleaseLease:  b.inflightRel,
			}},
		})
		cancel()
		if err != nil {
			// Preserve inflightSeq/inflightDelta for idempotent retry on next sync.
			return err
		}

		sentSeq := b.inflightSeq
		sentReq := b.inflightReq
		sentRel := b.inflightRel
		b.inflightSeq = 0
		b.inflightDelta = 0
		b.inflightReq = 0
		b.inflightRel = false
		b.graceUsed.Store(0)

		if len(resp.GetGrants()) == 0 {
			return nil
		}
		g := resp.GetGrants()[0]
		b.allowGrace.Store(g.GetOnUnreachable() == model.QuotaOnUnreachableAllowGrace)
		b.graceAllowance.Store(g.GetGraceAllowance())

		if g.GetExhausted() {
			b.exhausted.Store(true)
			b.credit.Store(0)
			b.renewThreshold.Store(0)
			return nil
		}
		b.exhausted.Store(false)
		if g.GetRemainingGlobal() < 0 {
			b.unlimited.Store(true)
			return nil
		}
		b.unlimited.Store(false)

		if sentRel {
			b.credit.Store(0)
			b.renewThreshold.Store(0)
			return nil
		}

		granted := g.GetGrantedCredit()
		if granted > 0 {
			total := b.credit.Add(granted)
			b.renewThreshold.Store(int64(float64(total) * c.cfg.RenewWatermark))
			return nil
		}

		// If the controller ACKed a replayed seq_id from a failover checkpoint
		// with GrantedCredit==0 while global headroom still exists, immediately
		// send the next seq_id with consumed_delta=0 to acquire a fresh lease.
		if attempt == 0 && g.GetAckSeqId() == sentSeq && g.GetRemainingGlobal() > 0 && (sentReq > 0 || b.limit.Load() > 0) {
			reqCredit = sentReq
			releaseLease = false
			continue
		}
		return nil
	}
	return nil
}

func (c *QuotaClient) runBackgroundSync(ctx context.Context) {
	ticker := time.NewTicker(c.cfg.SyncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.syncWake:
			c.syncDueBuckets(ctx, false)
		case <-ticker.C:
			c.syncDueBuckets(ctx, true)
		}
	}
}

func (c *QuotaClient) syncDueBuckets(ctx context.Context, periodic bool) {
	c.buckets.Range(func(_, v any) bool {
		b := v.(*localQuotaBucket)
		if b.exhausted.Load() && b.pendingDelta.Load() == 0 {
			b.syncMu.Lock()
			hasInflight := b.inflightSeq > 0
			b.syncMu.Unlock()
			if !hasInflight {
				return true
			}
		}
		rem := b.credit.Load()
		needRenew := b.limit.Load() > 0 && !b.exhausted.Load() && rem <= b.renewThreshold.Load()
		hasDelta := b.pendingDelta.Load() > 0
		b.syncMu.Lock()
		hasInflight := b.inflightSeq > 0
		b.syncMu.Unlock()

		if !needRenew && !hasInflight && (!periodic || !hasDelta) {
			return true
		}
		reqCredit := int64(0)
		if needRenew {
			reqCredit = c.desiredRequestCredit(b, 0)
		}
		_ = c.syncBucket(ctx, b, false, reqCredit)
		return true
	})
}

// CurrentTopologyHash implements control.Receiver for fastmesh.quota.v1.
func (c *QuotaClient) CurrentTopologyHash() string {
	c.snapMu.Lock()
	defer c.snapMu.Unlock()
	return c.currentRev
}

// AcceptFull verifies and applies a signed fastmesh.quota.v1 snapshot pushed
// over discoveryv1, updating local policies and atomic exhausted cutoffs.
func (c *QuotaClient) AcceptFull(ctx context.Context, resp *discoveryv1.DiscoveryResponse) error {
	c.snapMu.Lock()
	defer c.snapMu.Unlock()
	if resp == nil || resp.GetTypeUrl() != model.QuotaTypeURL || len(resp.GetResources()) != 1 || resp.GetSnapshotSignature() == nil {
		return errors.New("node: missing signed quota state envelope")
	}
	res := resp.GetResources()[0].GetResource()
	if res == nil || res.GetTypeUrl() != model.QuotaTypeURL {
		return errors.New("node: quota state resource type mismatch")
	}
	sig := resp.GetSnapshotSignature()
	body := res.GetValue()
	env := spiffe.Envelope{
		PayloadType: model.QuotaTypeURL,
		Payload:     append([]byte(nil), body...),
		KeyID:       sig.GetKeyId(),
		Algorithm:   sig.GetAlgorithm(),
		Signature:   append([]byte(nil), sig.GetValue()...),
		CertChain:   spiffe.CloneCertChain(sig.GetCertChain()),
	}
	if _, err := spiffe.VerifyEnvelope(ctx, c.node.cfg.Identity, env, spiffe.VerifyEnvelopeOptions{
		ExpectedPayloadType: model.QuotaTypeURL,
		AllowedSignerIDs:    c.node.cfg.AllowedControllerIDs,
		Now:                 time.Now().UTC(),
	}); err != nil {
		return err
	}
	var snap model.QuotaStateSnapshot
	if err := json.Unmarshal(body, &snap); err != nil {
		return fmt.Errorf("node: decode quota snapshot: %w", err)
	}
	if !snap.Valid() {
		return model.ErrInvalid
	}
	if snap.Tenant != c.recipient.Tenant {
		return errors.New("node: quota snapshot tenant mismatch")
	}
	if resp.GetVersionInfo() != snap.Revision {
		return errors.New("node: quota snapshot revision mismatch")
	}
	if snap.InputRevision < c.highWater {
		return state.ErrRevisionRegression
	}

	nextPolicies := make(map[string]model.QuotaPolicy, len(snap.Policies))
	for _, p := range snap.Policies {
		nextPolicies[p.Metric] = p
		b := c.bucketFor(p.Metric)
		b.applyPolicy(p)
	}
	// Clear policies that were deleted on the controller.
	for metric := range c.knownPolicies {
		if _, exists := nextPolicies[metric]; !exists {
			b := c.bucketFor(metric)
			b.limit.Store(0)
			b.defaultChunk.Store(0)
			b.maxConcurrent.Store(0)
			b.hasRateLimit.Store(false)
			b.rateLimiter.configure(0, 0)
			b.unlimited.Store(true)
			b.exhausted.Store(false)
		}
	}

	exhaustedSet := make(map[string]struct{}, len(snap.Exhausted))
	for _, m := range snap.Exhausted {
		exhaustedSet[m] = struct{}{}
		b := c.bucketFor(m)
		b.exhausted.Store(true)
		b.credit.Store(0)
	}
	c.buckets.Range(func(k, v any) bool {
		metric := k.(string)
		b := v.(*localQuotaBucket)
		if _, isEx := exhaustedSet[metric]; !isEx {
			if p, has := nextPolicies[metric]; !has || !p.Suspended {
				b.exhausted.Store(false)
			}
		}
		return true
	})

	c.knownPolicies = nextPolicies
	c.currentRev = snap.Revision
	c.highWater = max(c.highWater, snap.InputRevision)
	c.snapshotReceived.Store(true)
	return nil
}

func (n *Node) startQuotaClient(recipient model.NodeIdentity) {
	qcfg := n.cfg.quotaClient
	if qcfg == nil {
		return
	}
	qc := newQuotaClient(n, recipient, *qcfg)
	n.mu.Lock()
	n.quota = qc
	n.mu.Unlock()

	ctrlCfg := control.Config{
		TypeURL:  model.QuotaTypeURL,
		Receiver: qc,
		Conn:     n.ControlConn(),
		Node: func() *discoveryv1.Node {
			return &discoveryv1.Node{Id: recipient.NodeID}
		},
		DialOptions: n.dialOptions,
	}
	n.quotaWG.Add(2)
	go func() {
		defer n.quotaWG.Done()
		_ = control.New(ctrlCfg).Run(n.ctx, n.controllerAddrs())
	}()
	go func() {
		defer n.quotaWG.Done()
		qc.runBackgroundSync(n.ctx)
	}()
}

func (n *Node) flushQuotaOnClose() {
	n.mu.Lock()
	qc := n.quota
	started := n.started
	n.mu.Unlock()
	if qc == nil || !started {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), qc.cfg.CloseFlushTimeout)
	defer cancel()
	_ = qc.flushAll(ctx, true)
}
