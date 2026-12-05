package quota

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/identity/spiffe"
	quotav1 "github.com/fastabc/fastmesh/internal/api/quota/v1"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

const (
	defaultChunkBytes         int64 = 64 << 20 // 64 MiB
	defaultMinChunkBytes      int64 = 256 << 10 // 256 KiB
	defaultLeaseTTL                 = 30 * time.Second
	defaultMinLeaseTTL              = 2 * time.Second
	defaultCheckpointInterval       = 30 * time.Second
)

// Observer receives optional callbacks for quota lease syncs, lease expirations,
// and periodic checkpoints. Implementations must be concurrency safe and fast.
type Observer interface {
	RecordQuotaSync(tenant, metric string, consumed, granted int64, exhausted bool, elapsed time.Duration)
	RecordQuotaLeaseExpired(tenant, metric string, reclaimed int64)
	RecordQuotaCheckpoint(tenant, metric string, err error)
}

// Config tunes the control-plane UsageQuota manager.
type Config struct {
	DefaultChunk       int64
	MinChunk           int64
	DefaultLeaseTTL    time.Duration
	MinLeaseTTL        time.Duration
	CheckpointInterval time.Duration
	Observer           Observer
}

type storedSpec[T any] struct {
	Spec T `json:"spec"`
}

type bucketKey struct {
	tenant string
	metric string
}

type activeLease struct {
	remaining int64
	expiresAt time.Time
}

type bucket struct {
	tenant         string
	metric         string
	policy         model.QuotaPolicy
	hasPolicy      bool
	used           int64
	exhausted      bool
	leases         map[string]*activeLease
	nodeLastSeq    map[string]int64
	nodeLastGrant  map[string]*quotav1.QuotaLeaseGrant
	dirty          bool
	dirtyGen       uint64
	updatedAt      time.Time
	lastCheckpoint time.Time
}

// Manager maintains Leader in-memory hot state for distributed usage quotas
// (live usage, active node leases, idempotent seq_id deduplication) while
// separating cold storage (QuotaPolicy and periodic QuotaCheckpoint) in
// store.ObjectStore.
type Manager struct {
	objects store.ObjectStore
	viewer  store.Viewer
	cfg     Config
	now     func() time.Time

	mu          sync.RWMutex
	buckets     map[bucketKey]*bucket
	tenantRev   map[string]int64
	subscribers map[string]map[chan struct{}]struct{}
}

// NewManager constructs a UsageQuota Manager backed by objects and viewer.
func NewManager(objects store.ObjectStore, viewer store.Viewer, cfg Config) *Manager {
	if cfg.DefaultChunk <= 0 {
		cfg.DefaultChunk = defaultChunkBytes
	}
	if cfg.MinChunk <= 0 {
		cfg.MinChunk = defaultMinChunkBytes
	}
	if cfg.MinChunk > cfg.DefaultChunk {
		cfg.MinChunk = cfg.DefaultChunk
	}
	if cfg.DefaultLeaseTTL <= 0 {
		cfg.DefaultLeaseTTL = defaultLeaseTTL
	}
	if cfg.MinLeaseTTL <= 0 {
		cfg.MinLeaseTTL = defaultMinLeaseTTL
	}
	if cfg.MinLeaseTTL > cfg.DefaultLeaseTTL {
		cfg.MinLeaseTTL = cfg.DefaultLeaseTTL
	}
	if cfg.CheckpointInterval <= 0 {
		cfg.CheckpointInterval = defaultCheckpointInterval
	}
	return &Manager{
		objects:     objects,
		viewer:      viewer,
		cfg:         cfg,
		now:         time.Now,
		buckets:     make(map[bucketKey]*bucket),
		tenantRev:   make(map[string]int64),
		subscribers: make(map[string]map[chan struct{}]struct{}),
	}
}

// LoadFromStore hydrates policies and checkpoints from store.ObjectStore when
// a controller becomes Leader. Active leases are intentionally not persisted;
// nodes re-sync and replay any unconfirmed seq_id deltas upon reconnecting.
func (m *Manager) LoadFromStore(ctx context.Context) error {
	if m.objects == nil {
		return errors.New("quota: object store required")
	}
	policyObjs, err := m.objects.ListObjects(ctx, "", model.QuotaPolicyKind)
	if err != nil {
		return err
	}
	cpObjs, err := m.objects.ListObjects(ctx, "", model.QuotaCheckpointKind)
	if err != nil {
		return err
	}

	now := m.now().UTC()
	nextBuckets := make(map[bucketKey]*bucket)
	tenants := make(map[string]struct{})

	ensure := func(tenant, metric string) *bucket {
		k := bucketKey{tenant: tenant, metric: metric}
		b, ok := nextBuckets[k]
		if !ok {
			b = &bucket{
				tenant:        tenant,
				metric:        metric,
				leases:        make(map[string]*activeLease),
				nodeLastSeq:   make(map[string]int64),
				nodeLastGrant: make(map[string]*quotav1.QuotaLeaseGrant),
				updatedAt:     now,
			}
			nextBuckets[k] = b
		}
		tenants[tenant] = struct{}{}
		return b
	}

	for _, obj := range policyObjs {
		var rec storedSpec[model.QuotaPolicy]
		if err := json.Unmarshal(obj.Data, &rec); err != nil {
			continue
		}
		if rec.Spec.Validate() != nil {
			continue
		}
		b := ensure(rec.Spec.Tenant, rec.Spec.Metric)
		b.policy = rec.Spec.Clone()
		b.hasPolicy = true
	}

	for _, obj := range cpObjs {
		var cp model.QuotaCheckpoint
		if err := json.Unmarshal(obj.Data, &cp); err != nil {
			continue
		}
		if cp.Validate() != nil {
			continue
		}
		b := ensure(cp.Tenant, cp.Metric)
		b.used = cp.Used
		b.exhausted = cp.Exhausted
		if len(cp.NodeLastSeq) > 0 {
			b.nodeLastSeq = maps.Clone(cp.NodeLastSeq)
		}
		b.lastCheckpoint = cp.CheckpointedAt
		if !cp.CheckpointedAt.IsZero() {
			b.updatedAt = cp.CheckpointedAt
		}
	}

	for _, b := range nextBuckets {
		b.exhausted = computeExhausted(b)
	}

	m.mu.Lock()
	for k := range m.buckets {
		tenants[k.tenant] = struct{}{}
	}
	m.buckets = nextBuckets
	for tenant := range tenants {
		m.tenantRev[tenant]++
		m.notifyTenantLocked(tenant)
	}
	m.mu.Unlock()
	return nil
}

// ApplyPolicy persists policy to ObjectStore, updates in-memory state, and
// broadcasts fastmesh.quota.v1 to all subscribed nodes in policy.Tenant.
func (m *Manager) ApplyPolicy(ctx context.Context, policy model.QuotaPolicy) error {
	if policy.Tenant == "" {
		policy.Tenant = model.DefaultTenant
	}
	if err := policy.Validate(); err != nil {
		return err
	}
	data, err := json.Marshal(storedSpec[model.QuotaPolicy]{Spec: policy})
	if err != nil {
		return err
	}
	_, err = m.objects.PutObject(ctx, store.Object{
		Key:  store.ObjectKey{Tenant: policy.Tenant, Kind: model.QuotaPolicyKind, Name: policy.Metric},
		Data: data,
	})
	if err != nil {
		return err
	}

	now := m.now().UTC()
	m.mu.Lock()
	b := m.ensureBucketLocked(policy.Tenant, policy.Metric, now)
	b.policy = policy.Clone()
	b.hasPolicy = true
	b.exhausted = computeExhausted(b)
	b.updatedAt = now
	m.tenantRev[policy.Tenant]++
	m.notifyTenantLocked(policy.Tenant)
	m.mu.Unlock()
	return nil
}

// DeletePolicy removes a QuotaPolicy from ObjectStore and notifies subscribers.
func (m *Manager) DeletePolicy(ctx context.Context, tenant, metric string) error {
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	if !model.ExactName(tenant) || !model.ExactName(metric) {
		return model.ErrInvalid
	}
	if err := m.objects.DeleteObject(ctx, store.ObjectKey{Tenant: tenant, Kind: model.QuotaPolicyKind, Name: metric}); err != nil {
		return err
	}
	m.mu.Lock()
	k := bucketKey{tenant: tenant, metric: metric}
	if b, ok := m.buckets[k]; ok {
		b.hasPolicy = false
		b.policy = model.QuotaPolicy{}
		b.exhausted = false
		if b.used == 0 && len(b.leases) == 0 && !b.dirty {
			delete(m.buckets, k)
		}
	}
	m.tenantRev[tenant]++
	m.notifyTenantLocked(tenant)
	m.mu.Unlock()
	return nil
}

// ListPolicies returns persisted QuotaPolicies for tenant sorted by Metric.
func (m *Manager) ListPolicies(ctx context.Context, tenant string) ([]model.QuotaPolicy, error) {
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	if !model.ExactName(tenant) {
		return nil, model.ErrInvalid
	}
	objs, err := m.objects.ListObjects(ctx, tenant, model.QuotaPolicyKind)
	if err != nil {
		return nil, err
	}
	out := make([]model.QuotaPolicy, 0, len(objs))
	for _, obj := range objs {
		var rec storedSpec[model.QuotaPolicy]
		if err := json.Unmarshal(obj.Data, &rec); err != nil {
			continue
		}
		if rec.Spec.Validate() != nil {
			continue
		}
		out = append(out, rec.Spec.Clone())
	}
	slices.SortFunc(out, func(a, b model.QuotaPolicy) int {
		return cmp.Compare(a.Metric, b.Metric)
	})
	return out, nil
}

// GetUsage returns the live usage summary for (tenant, metric).
func (m *Manager) GetUsage(tenant, metric string) (model.QuotaUsageSummary, bool) {
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	now := m.now().UTC()
	m.mu.RLock()
	defer m.mu.RUnlock()
	b, ok := m.buckets[bucketKey{tenant: tenant, metric: metric}]
	if !ok {
		return model.QuotaUsageSummary{}, false
	}
	return summarizeBucket(b, now), true
}

// ListUsage returns live usage summaries for tenant (or all tenants if empty),
// sorted by (Tenant, Metric).
func (m *Manager) ListUsage(tenant string) []model.QuotaUsageSummary {
	now := m.now().UTC()
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]model.QuotaUsageSummary, 0, len(m.buckets))
	for _, b := range m.buckets {
		if tenant != "" && b.tenant != tenant {
			continue
		}
		out = append(out, summarizeBucket(b, now))
	}
	slices.SortFunc(out, func(a, b model.QuotaUsageSummary) int {
		if d := cmp.Compare(a.Tenant, b.Tenant); d != 0 {
			return d
		}
		return cmp.Compare(a.Metric, b.Metric)
	})
	return out
}

// ResetUsage resets cumulative usage and active leases for (tenant, metric),
// persists a fresh checkpoint, and notifies subscribers if exhaustion cleared.
func (m *Manager) ResetUsage(ctx context.Context, tenant, metric string) error {
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	if !model.ExactName(tenant) || !model.ExactName(metric) {
		return model.ErrInvalid
	}
	now := m.now().UTC()

	m.mu.Lock()
	b := m.ensureBucketLocked(tenant, metric, now)
	prevExhausted := b.exhausted
	b.used = 0
	clear(b.leases)
	clear(b.nodeLastGrant)
	b.exhausted = computeExhausted(b)
	b.updatedAt = now
	b.dirty = true
	b.dirtyGen++
	gen := b.dirtyGen
	cp := model.QuotaCheckpoint{
		Tenant:         tenant,
		Metric:         metric,
		Used:           0,
		Exhausted:      b.exhausted,
		NodeLastSeq:    maps.Clone(b.nodeLastSeq),
		CheckpointedAt: now,
	}
	if b.exhausted != prevExhausted {
		m.tenantRev[tenant]++
		m.notifyTenantLocked(tenant)
	}
	m.mu.Unlock()

	if err := m.writeCheckpoint(ctx, cp); err != nil {
		return err
	}
	m.mu.Lock()
	if cur, ok := m.buckets[bucketKey{tenant: tenant, metric: metric}]; ok && cur.dirtyGen == gen {
		cur.dirty = false
		cur.lastCheckpoint = now
	}
	m.mu.Unlock()
	return nil
}

// SyncQuota processes a batch of node consumption deltas and lease requests
// with 100% seq_id idempotency, adaptive chunking, and immediate broadcast on
// global exhaustion transitions.
func (m *Manager) SyncQuota(nodeID, nodeTenant string, deltas []*quotav1.QuotaUsageDelta) ([]*quotav1.QuotaLeaseGrant, error) {
	if nodeID == "" || !model.ExactName(nodeTenant) {
		return nil, status.Error(codes.InvalidArgument, "quota: invalid node identity")
	}
	started := m.now()
	now := started.UTC()
	grants := make([]*quotav1.QuotaLeaseGrant, 0, len(deltas))

	type obsEvent struct {
		tenant, metric    string
		consumed, granted int64
		exhausted         bool
	}
	var obsEvents []obsEvent
	if m.cfg.Observer != nil {
		obsEvents = make([]obsEvent, 0, len(deltas))
	}

	m.mu.Lock()
	for _, d := range deltas {
		if d == nil {
			m.mu.Unlock()
			return nil, status.Error(codes.InvalidArgument, "quota: nil delta")
		}
		tenant := d.GetTenant()
		if tenant == "" {
			tenant = nodeTenant
		}
		if tenant != nodeTenant {
			m.mu.Unlock()
			return nil, status.Errorf(codes.PermissionDenied, "quota: node tenant %q cannot sync tenant %q", nodeTenant, tenant)
		}
		metric := d.GetMetric()
		if !model.ExactName(metric) {
			m.mu.Unlock()
			return nil, status.Errorf(codes.InvalidArgument, "quota: invalid metric %q", metric)
		}
		if d.GetConsumedDelta() < 0 || d.GetRequestCredit() < 0 || d.GetSeqId() <= 0 {
			m.mu.Unlock()
			return nil, status.Error(codes.InvalidArgument, "quota: consumed_delta, request_credit must be >= 0 and seq_id > 0")
		}

		b := m.ensureBucketLocked(tenant, metric, now)
		m.pruneBucketLocked(b, now)

		lastSeq := b.nodeLastSeq[nodeID]
		if d.GetSeqId() <= lastSeq {
			if d.GetSeqId() == lastSeq {
				if cached, ok := b.nodeLastGrant[nodeID]; ok {
					grants = append(grants, proto.Clone(cached).(*quotav1.QuotaLeaseGrant))
					continue
				}
			}
			// Stale duplicate or replayed seq_id already recorded in checkpoint.
			rem := int64(-1)
			if b.hasPolicy && b.policy.Limit > 0 {
				rem = max(0, b.policy.Limit-b.used-leasedTotal(b, now))
			}
			grants = append(grants, &quotav1.QuotaLeaseGrant{
				Tenant:          tenant,
				Metric:          metric,
				GrantedCredit:   0,
				LeaseTtlMs:      m.effectiveMinLeaseTTL(b).Milliseconds(),
				Exhausted:       b.exhausted,
				AckSeqId:        lastSeq,
				OnUnreachable:   b.policy.EffectiveOnUnreachable(),
				GraceAllowance:  b.policy.GraceAllowance,
				RemainingGlobal: rem,
			})
			continue
		}

		// New sequence: apply consumed delta and adjust node's active lease.
		b.used += d.GetConsumedDelta()
		var selfRemaining int64
		if lease, ok := b.leases[nodeID]; ok {
			lease.remaining -= d.GetConsumedDelta()
			if lease.remaining < 0 {
				lease.remaining = 0
			}
			selfRemaining = lease.remaining
		}
		if d.GetReleaseLease() {
			delete(b.leases, nodeID)
			selfRemaining = 0
		}

		b.nodeLastSeq[nodeID] = d.GetSeqId()
		b.updatedAt = now
		b.dirty = true
		b.dirtyGen++

		var (
			granted         int64
			leaseTTL        = m.effectiveLeaseTTL(b)
			remainingGlobal = int64(-1)
			prevExhausted   = b.exhausted
		)

		if b.hasPolicy {
			if b.policy.Suspended {
				b.exhausted = true
				delete(b.leases, nodeID)
				granted = 0
				leaseTTL = m.effectiveMinLeaseTTL(b)
				if b.policy.Limit > 0 {
					remainingGlobal = 0
				}
			} else if b.policy.Limit > 0 {
				otherLeased := leasedTotalExcept(b, nodeID, now)
				available := max(0, b.policy.Limit-b.used-otherLeased-selfRemaining)
				if b.used >= b.policy.Limit {
					b.exhausted = true
					delete(b.leases, nodeID)
					granted = 0
					leaseTTL = m.effectiveMinLeaseTTL(b)
					remainingGlobal = 0
				} else {
					b.exhausted = false
					if d.GetReleaseLease() {
						granted = 0
						remainingGlobal = max(0, b.policy.Limit-b.used-otherLeased)
					} else {
						chunk, ttl := m.adaptiveChunk(b, available)
						if req := d.GetRequestCredit(); req > 0 && req < chunk {
							chunk = req
						}
						granted = min(chunk, available)
						leaseTTL = ttl
						if selfRemaining+granted > 0 {
							b.leases[nodeID] = &activeLease{
								remaining: selfRemaining + granted,
								expiresAt: now.Add(leaseTTL),
							}
						} else {
							delete(b.leases, nodeID)
						}
						remainingGlobal = max(0, available-granted)
					}
				}
			} else {
				// Policy exists with Limit == 0 (rate/concurrency only).
				b.exhausted = false
				if !d.GetReleaseLease() {
					granted = d.GetRequestCredit()
				}
			}
		} else {
			// No policy configured for this metric: unlimited.
			b.exhausted = false
			if !d.GetReleaseLease() {
				granted = d.GetRequestCredit()
			}
		}

		if b.exhausted != prevExhausted {
			m.tenantRev[tenant]++
			m.notifyTenantLocked(tenant)
		}

		grant := &quotav1.QuotaLeaseGrant{
			Tenant:          tenant,
			Metric:          metric,
			GrantedCredit:   granted,
			LeaseTtlMs:      leaseTTL.Milliseconds(),
			Exhausted:       b.exhausted,
			AckSeqId:        d.GetSeqId(),
			OnUnreachable:   b.policy.EffectiveOnUnreachable(),
			GraceAllowance:  b.policy.GraceAllowance,
			RemainingGlobal: remainingGlobal,
		}
		b.nodeLastGrant[nodeID] = proto.Clone(grant).(*quotav1.QuotaLeaseGrant)
		grants = append(grants, grant)

		if m.cfg.Observer != nil {
			obsEvents = append(obsEvents, obsEvent{
				tenant:    tenant,
				metric:    metric,
				consumed:  d.GetConsumedDelta(),
				granted:   granted,
				exhausted: b.exhausted,
			})
		}
	}
	m.mu.Unlock()

	if m.cfg.Observer != nil {
		elapsed := m.now().Sub(started)
		for _, ev := range obsEvents {
			m.cfg.Observer.RecordQuotaSync(ev.tenant, ev.metric, ev.consumed, ev.granted, ev.exhausted, elapsed)
		}
	}
	return grants, nil
}

// PruneExpiredLeases reclaims unconsumed leases whose TTL has elapsed,
// returning their credit to the global pool.
func (m *Manager) PruneExpiredLeases(now time.Time) int {
	now = now.UTC()
	type expiredEvent struct {
		tenant, metric string
		reclaimed      int64
	}
	var events []expiredEvent
	pruned := 0

	m.mu.Lock()
	for _, b := range m.buckets {
		for nodeID, lease := range b.leases {
			if !lease.expiresAt.After(now) {
				delete(b.leases, nodeID)
				pruned++
				if m.cfg.Observer != nil && lease.remaining > 0 {
					events = append(events, expiredEvent{tenant: b.tenant, metric: b.metric, reclaimed: lease.remaining})
				}
			}
		}
	}
	m.mu.Unlock()

	if m.cfg.Observer != nil {
		for _, ev := range events {
			m.cfg.Observer.RecordQuotaLeaseExpired(ev.tenant, ev.metric, ev.reclaimed)
		}
	}
	return pruned
}

// FlushCheckpoints persists dirty bucket usage snapshots to store.ObjectStore.
// When force is false, only buckets whose checkpoint interval has elapsed are
// written; when force is true (e.g. graceful shutdown), all dirty buckets flush.
func (m *Manager) FlushCheckpoints(ctx context.Context, force bool) error {
	now := m.now().UTC()
	type pendingCP struct {
		key bucketKey
		gen uint64
		cp  model.QuotaCheckpoint
	}
	var pending []pendingCP

	m.mu.RLock()
	for k, b := range m.buckets {
		if !b.dirty {
			continue
		}
		interval := m.cfg.CheckpointInterval
		if b.hasPolicy && b.policy.CheckpointEvery > 0 {
			interval = b.policy.CheckpointEvery
		}
		if !force && !b.lastCheckpoint.IsZero() && now.Sub(b.lastCheckpoint) < interval {
			continue
		}
		pending = append(pending, pendingCP{
			key: k,
			gen: b.dirtyGen,
			cp: model.QuotaCheckpoint{
				Tenant:         b.tenant,
				Metric:         b.metric,
				Used:           b.used,
				Exhausted:      b.exhausted,
				NodeLastSeq:    maps.Clone(b.nodeLastSeq),
				CheckpointedAt: now,
			},
		})
	}
	m.mu.RUnlock()

	var firstErr error
	for _, item := range pending {
		err := m.writeCheckpoint(ctx, item.cp)
		if m.cfg.Observer != nil {
			m.cfg.Observer.RecordQuotaCheckpoint(item.cp.Tenant, item.cp.Metric, err)
		}
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		m.mu.Lock()
		if b, ok := m.buckets[item.key]; ok {
			b.lastCheckpoint = now
			if b.dirtyGen == item.gen {
				b.dirty = false
			}
		}
		m.mu.Unlock()
	}
	return firstErr
}

// Subscribe returns a channel that fires whenever quota policies or global
// exhaustion state changes for tenant.
func (m *Manager) Subscribe(ctx context.Context, tenant string) (<-chan struct{}, error) {
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	if !model.ExactName(tenant) {
		return nil, model.ErrInvalid
	}
	ch := make(chan struct{}, 1)
	m.mu.Lock()
	if m.subscribers[tenant] == nil {
		m.subscribers[tenant] = make(map[chan struct{}]struct{})
	}
	m.subscribers[tenant][ch] = struct{}{}
	m.mu.Unlock()

	go func() {
		<-ctx.Done()
		m.mu.Lock()
		if subs := m.subscribers[tenant]; subs != nil {
			if _, ok := subs[ch]; ok {
				delete(subs, ch)
				if len(subs) == 0 {
					delete(m.subscribers, tenant)
				}
				close(ch)
			}
		}
		m.mu.Unlock()
	}()
	return ch, nil
}

// BuildSnapshot compiles and prepares a domain-separated spiffe.Envelope signed
// discovery resource for TypeURL fastmesh.quota.v1 for tenant.
func (m *Manager) BuildSnapshot(
	ctx context.Context,
	tenant string,
	signer spiffe.Source,
) (int64, string, *discoveryv1.Resource, func(context.Context) (*discoveryv1.SnapshotSignature, error), error) {
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	now := m.now().UTC().Truncate(time.Second)

	m.mu.RLock()
	inputRev := m.tenantRev[tenant]
	var policies []model.QuotaPolicy
	var exhausted []string
	for _, b := range m.buckets {
		if b.tenant != tenant {
			continue
		}
		if b.hasPolicy {
			policies = append(policies, b.policy.Clone())
		}
		if b.exhausted {
			exhausted = append(exhausted, b.metric)
		}
	}
	m.mu.RUnlock()

	slices.SortFunc(policies, func(a, b model.QuotaPolicy) int {
		return cmp.Compare(a.Metric, b.Metric)
	})
	slices.Sort(exhausted)

	rev := computeQuotaRevision(tenant, policies, exhausted)
	snap := model.QuotaStateSnapshot{
		Tenant:        tenant,
		InputRevision: inputRev,
		Revision:      rev,
		IssuedAt:      now,
		Policies:      policies,
		Exhausted:     exhausted,
	}
	body, err := json.Marshal(snap)
	if err != nil {
		return 0, "", nil, nil, err
	}
	res := &discoveryv1.Resource{
		Name:    tenant,
		Version: rev,
		Resource: &anypb.Any{
			TypeUrl: model.QuotaTypeURL,
			Value:   body,
		},
	}
	signFn := func(signCtx context.Context) (*discoveryv1.SnapshotSignature, error) {
		if signer == nil {
			return nil, errors.New("quota: controller identity required for quota snapshot signing")
		}
		env, err := spiffe.SignEnvelope(signCtx, signer, model.QuotaTypeURL, body)
		if err != nil {
			return nil, err
		}
		return &discoveryv1.SnapshotSignature{
			Algorithm: env.Algorithm,
			KeyId:     env.KeyID,
			Value:     env.Signature,
			CertChain: env.CertChain,
		}, nil
	}
	return inputRev, rev, res, signFn, nil
}

func (m *Manager) writeCheckpoint(ctx context.Context, cp model.QuotaCheckpoint) error {
	data, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	_, err = m.objects.PutObject(ctx, store.Object{
		Key:  store.ObjectKey{Tenant: cp.Tenant, Kind: model.QuotaCheckpointKind, Name: cp.Metric},
		Data: data,
	})
	return err
}

func (m *Manager) ensureBucketLocked(tenant, metric string, now time.Time) *bucket {
	k := bucketKey{tenant: tenant, metric: metric}
	b, ok := m.buckets[k]
	if !ok {
		b = &bucket{
			tenant:        tenant,
			metric:        metric,
			leases:        make(map[string]*activeLease),
			nodeLastSeq:   make(map[string]int64),
			nodeLastGrant: make(map[string]*quotav1.QuotaLeaseGrant),
			updatedAt:     now,
		}
		m.buckets[k] = b
	}
	return b
}

func (m *Manager) notifyTenantLocked(tenant string) {
	for ch := range m.subscribers[tenant] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (m *Manager) pruneBucketLocked(b *bucket, now time.Time) {
	for nodeID, lease := range b.leases {
		if !lease.expiresAt.After(now) {
			delete(b.leases, nodeID)
		}
	}
}

func (m *Manager) effectiveLeaseTTL(b *bucket) time.Duration {
	if b.hasPolicy && b.policy.LeaseTTL > 0 {
		return b.policy.LeaseTTL
	}
	return m.cfg.DefaultLeaseTTL
}

func (m *Manager) effectiveMinLeaseTTL(b *bucket) time.Duration {
	ttl := m.effectiveLeaseTTL(b)
	minTTL := m.cfg.MinLeaseTTL
	if b.hasPolicy && b.policy.MinLeaseTTL > 0 {
		minTTL = b.policy.MinLeaseTTL
	}
	if minTTL > ttl {
		return ttl
	}
	return minTTL
}

// adaptiveChunk shrinks both the granted chunk size and lease TTL as global
// remaining headroom approaches zero, bounding multi-node concurrent overshoot.
func (m *Manager) adaptiveChunk(b *bucket, available int64) (int64, time.Duration) {
	defaultChunk := m.cfg.DefaultChunk
	if b.hasPolicy && b.policy.DefaultChunk > 0 {
		defaultChunk = b.policy.DefaultChunk
	} else if b.hasPolicy && b.policy.Limit > 0 {
		// Automatically scale down default chunk for smaller limits so multi-node
		// adaptive chunking stays effective without requiring manual tuning.
		if scaled := max(b.policy.Limit/4, 1); scaled < defaultChunk {
			defaultChunk = scaled
		}
	}

	minChunk := m.cfg.MinChunk
	if b.hasPolicy && b.policy.MinChunk > 0 {
		minChunk = b.policy.MinChunk
	} else if minChunk > defaultChunk {
		minChunk = max(defaultChunk/8, 1)
	}
	if minChunk > defaultChunk {
		minChunk = defaultChunk
	}

	leaseTTL := m.effectiveLeaseTTL(b)
	minTTL := m.effectiveMinLeaseTTL(b)

	if !b.hasPolicy || b.policy.Limit <= 0 {
		return defaultChunk, leaseTTL
	}
	ratio := float64(available) / float64(b.policy.Limit)
	var chunk int64
	var ttl time.Duration
	switch {
	case ratio >= 0.50:
		chunk = defaultChunk
		ttl = leaseTTL
	case ratio >= 0.20:
		chunk = max(minChunk, defaultChunk/2)
		ttl = max(minTTL, leaseTTL/2)
	case ratio >= 0.05:
		chunk = max(minChunk, defaultChunk/4)
		ttl = max(minTTL, leaseTTL/4)
	default:
		chunk = minChunk
		ttl = minTTL
	}
	if chunk < 1 {
		chunk = 1
	}
	return chunk, ttl
}

func computeExhausted(b *bucket) bool {
	if !b.hasPolicy {
		return false
	}
	if b.policy.Suspended {
		return true
	}
	return b.policy.Limit > 0 && b.used >= b.policy.Limit
}

func leasedTotal(b *bucket, now time.Time) int64 {
	var sum int64
	for _, lease := range b.leases {
		if lease.expiresAt.After(now) {
			sum += lease.remaining
		}
	}
	return sum
}

func leasedTotalExcept(b *bucket, excludeNode string, now time.Time) int64 {
	var sum int64
	for id, lease := range b.leases {
		if id != excludeNode && lease.expiresAt.After(now) {
			sum += lease.remaining
		}
	}
	return sum
}

func summarizeBucket(b *bucket, now time.Time) model.QuotaUsageSummary {
	var leased int64
	active := 0
	for _, lease := range b.leases {
		if lease.expiresAt.After(now) {
			leased += lease.remaining
			active++
		}
	}
	var limit, remaining int64
	var suspended bool
	if b.hasPolicy {
		limit = b.policy.Limit
		suspended = b.policy.Suspended
		if limit > 0 {
			remaining = max(0, limit-b.used-leased)
		}
	}
	return model.QuotaUsageSummary{
		Tenant:         b.tenant,
		Metric:         b.metric,
		Limit:          limit,
		Used:           b.used,
		Leased:         leased,
		Remaining:      remaining,
		Exhausted:      b.exhausted,
		Suspended:      suspended,
		ActiveLeases:   active,
		UpdatedAt:      b.updatedAt,
		LastCheckpoint: b.lastCheckpoint,
	}
}

func computeQuotaRevision(tenant string, policies []model.QuotaPolicy, exhausted []string) string {
	h := sha256.New()
	writeField := func(s string) {
		h.Write([]byte(strconv.Itoa(len(s))))
		h.Write([]byte{':'})
		h.Write([]byte(s))
		h.Write([]byte{0})
	}
	writeField(tenant)
	if raw, err := json.Marshal(policies); err == nil {
		h.Write(raw)
	}
	h.Write([]byte{'|'})
	for _, m := range exhausted {
		writeField(m)
	}
	return hex.EncodeToString(h.Sum(nil))
}
