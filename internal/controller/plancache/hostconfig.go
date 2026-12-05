package plancache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/backoff"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"google.golang.org/protobuf/types/known/anypb"
)

const defaultHostConfigCacheEntries = 1024

type storedHostConfig struct {
	Spec model.HostConfig `json:"spec"`
}

type hcSubKey struct {
	tenant    string
	namespace string
}

type hcCacheKey struct {
	tenant       string
	namespace    string
	revision     int64
	nodeID       string
	workloadID   string
	cell         string
	labelsDigest string
}

type hcCachedArtifact struct {
	snapshot model.HostConfigSnapshot
	body     []byte
	resource *discoveryv1.Resource
	sig      atomic.Pointer[discoveryv1.SnapshotSignature]
}

type hcInflightBuild struct {
	done chan struct{}
	art  *hcCachedArtifact
	err  error
}

// HostConfigManager watches model.HostConfig objects independently of the mesh
// plan index so application config changes never trigger fastmesh.plan.v1
// recompilation or re-signing.
type HostConfigManager struct {
	watcher    store.RevisionWatcher
	viewer     store.Viewer
	maxEntries int

	mu          sync.Mutex
	runCtx      context.Context
	runCancel   context.CancelFunc
	runDone     chan struct{}
	started     bool
	available   bool
	changed     chan struct{}
	revision    int64
	byKey       map[store.ObjectKey]model.HostConfig
	byNS        map[hcSubKey]map[string]model.HostConfig
	subscribers map[hcSubKey]map[chan struct{}]struct{}

	cacheMu  sync.Mutex
	cache    map[hcCacheKey]*hcCachedArtifact
	inflight map[hcCacheKey]*hcInflightBuild
}

// NewHostConfigManager constructs an isolated HostConfig manager.
func NewHostConfigManager(watcher store.RevisionWatcher, viewer store.Viewer) *HostConfigManager {
	return &HostConfigManager{
		watcher:     watcher,
		viewer:      viewer,
		maxEntries:  defaultHostConfigCacheEntries,
		changed:     make(chan struct{}),
		byKey:       make(map[store.ObjectKey]model.HostConfig),
		byNS:        make(map[hcSubKey]map[string]model.HostConfig),
		subscribers: make(map[hcSubKey]map[chan struct{}]struct{}),
		cache:       make(map[hcCacheKey]*hcCachedArtifact),
		inflight:    make(map[hcCacheKey]*hcInflightBuild),
	}
}

// Bind attaches the controller's run context to the manager without opening a
// store watch until the first HostConfig subscriber connects. Calling the
// returned stop function cancels the lazy watch loop (if started) and waits
// for it to exit.
func (m *HostConfigManager) Bind(ctx context.Context) func() {
	runCtx, cancel := context.WithCancel(ctx)
	m.mu.Lock()
	m.runCtx = runCtx
	m.runCancel = cancel
	m.mu.Unlock()
	return func() {
		cancel()
		m.mu.Lock()
		done := m.runDone
		m.runCtx = nil
		m.runCancel = nil
		m.started = false
		m.runDone = nil
		m.mu.Unlock()
		if done != nil {
			<-done
		}
	}
}

func (m *HostConfigManager) ensureStarted() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.started {
		return nil
	}
	if m.runCtx == nil {
		return errors.New("plancache: hostconfig manager not running")
	}
	if err := m.runCtx.Err(); err != nil {
		return err
	}
	done := make(chan struct{})
	m.started = true
	m.runDone = done
	runCtx := m.runCtx
	go func() {
		defer close(done)
		_ = m.Run(runCtx)
	}()
	return nil
}

// Run watches model.HostConfigKind revisions until ctx is canceled.
func (m *HostConfigManager) Run(ctx context.Context) error {
	defer m.closeSubscribers()
	retryBackoff := backoff.Jittered{Base: 10 * time.Millisecond, Max: time.Second}
	for ctx.Err() == nil {
		watchCtx, cancel := context.WithCancel(ctx)
		batches, err := m.watcher.WatchRevisions(watchCtx, "", model.HostConfigKind)
		if err == nil {
			var v store.View
			v, err = m.viewer.View(watchCtx, []store.Range{{Kind: model.HostConfigKind}})
			if err == nil {
				m.reset(v)
				retryBackoff.Reset()
				err = m.consume(watchCtx, batches)
			}
		}
		cancel()
		m.invalidate()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := retryBackoff.Wait(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// Subscribe returns a channel that signals whenever HostConfig objects for
// (tenant, namespace) change.
func (m *HostConfigManager) Subscribe(ctx context.Context, tenant, namespace string) (<-chan struct{}, error) {
	if err := m.ensureStarted(); err != nil {
		return nil, err
	}
	if err := m.waitAvailable(ctx); err != nil {
		return nil, err
	}
	k := hcSubKey{tenant: tenant, namespace: namespace}
	ch := make(chan struct{}, 1)
	m.mu.Lock()
	if m.subscribers[k] == nil {
		m.subscribers[k] = make(map[chan struct{}]struct{})
	}
	m.subscribers[k][ch] = struct{}{}
	m.mu.Unlock()
	go func() {
		<-ctx.Done()
		m.mu.Lock()
		if _, ok := m.subscribers[k][ch]; ok {
			delete(m.subscribers[k], ch)
			if len(m.subscribers[k]) == 0 {
				delete(m.subscribers, k)
			}
			close(ch)
		}
		m.mu.Unlock()
	}()
	return ch, nil
}

// Build compiles (with singleflight deduplication and caching) the merged
// HostConfigSnapshot for identity/cell/labels under namespace.
func (m *HostConfigManager) Build(
	ctx context.Context,
	identity model.NodeIdentity,
	cell string,
	labels map[string]string,
	namespace string,
	signer spiffe.Source,
) (inputRevision int64, revision string, resource *discoveryv1.Resource, signFn func(context.Context) (*discoveryv1.SnapshotSignature, error), err error) {
	configs, rev, err := m.snapshotFor(ctx, identity.Tenant, namespace)
	if err != nil {
		return 0, "", nil, nil, err
	}
	ck := hcCacheKey{
		tenant:       identity.Tenant,
		namespace:    namespace,
		revision:     rev,
		nodeID:       identity.NodeID,
		workloadID:   identity.WorkloadID.String(),
		cell:         cell,
		labelsDigest: digestHostConfigLabels(labels),
	}
	art, err := m.getOrCompile(ck, configs, identity, cell, labels, namespace, rev)
	if err != nil {
		return 0, "", nil, nil, err
	}
	typeURL := model.HostConfigTypeURL(namespace)
	sign := func(signCtx context.Context) (*discoveryv1.SnapshotSignature, error) {
		if cached := art.sig.Load(); cached != nil {
			return cached, nil
		}
		if signer == nil {
			return nil, errors.New("plancache: controller identity required for hostconfig signing")
		}
		env, err := spiffe.SignEnvelope(signCtx, signer, typeURL, art.body)
		if err != nil {
			return nil, err
		}
		protoSig := &discoveryv1.SnapshotSignature{
			Algorithm: env.Algorithm,
			KeyId:     env.KeyID,
			Value:     env.Signature,
			CertChain: env.CertChain,
		}
		art.sig.Store(protoSig)
		return protoSig, nil
	}
	return art.snapshot.InputRevision, art.snapshot.Revision, art.resource, sign, nil
}

// CompileHostConfigSnapshot compiles a HostConfigSnapshot from an explicit list
// of configs without touching cache or signing (used by DryRunHostConfig).
func CompileHostConfigSnapshot(configs []model.HostConfig, identity model.NodeIdentity, cell string, labels map[string]string, namespace string, inputRevision int64, now time.Time) (model.HostConfigSnapshot, error) {
	var matched []model.HostConfig
	for _, cfg := range configs {
		if cfg.Namespace == namespace && cfg.Matches(identity.Tenant, cell, identity.NodeID, labels) {
			matched = append(matched, cfg)
		}
	}
	payload, ct, names, err := model.MergeHostConfigs(matched)
	if err != nil {
		return model.HostConfigSnapshot{}, err
	}
	rev := computeHostConfigRevision(identity.Tenant, namespace, identity.NodeID, identity.WorkloadID.String(), ct, names, payload)
	return model.HostConfigSnapshot{
		Tenant:         identity.Tenant,
		Namespace:      namespace,
		NodeID:         identity.NodeID,
		WorkloadID:     identity.WorkloadID,
		InputRevision:  inputRevision,
		Revision:       rev,
		ContentType:    ct,
		Payload:        payload,
		MatchedConfigs: names,
		IssuedAt:       now.UTC().Truncate(time.Second),
	}, nil
}

func (m *HostConfigManager) getOrCompile(ck hcCacheKey, configs []model.HostConfig, identity model.NodeIdentity, cell string, labels map[string]string, namespace string, rev int64) (*hcCachedArtifact, error) {
	m.cacheMu.Lock()
	if art, ok := m.cache[ck]; ok {
		m.cacheMu.Unlock()
		return art, nil
	}
	if flight, ok := m.inflight[ck]; ok {
		m.cacheMu.Unlock()
		<-flight.done
		return flight.art, flight.err
	}
	flight := &hcInflightBuild{done: make(chan struct{})}
	m.inflight[ck] = flight
	m.cacheMu.Unlock()

	art, err := compileHostConfigArtifact(configs, identity, cell, labels, namespace, rev)

	m.cacheMu.Lock()
	delete(m.inflight, ck)
	if err == nil {
		if len(m.cache) >= m.maxEntries {
			for k := range m.cache {
				if k.revision < rev {
					delete(m.cache, k)
				}
			}
			if len(m.cache) >= m.maxEntries {
				clear(m.cache)
			}
		}
		m.cache[ck] = art
	}
	flight.art = art
	flight.err = err
	close(flight.done)
	m.cacheMu.Unlock()
	return art, err
}

func compileHostConfigArtifact(configs []model.HostConfig, identity model.NodeIdentity, cell string, labels map[string]string, namespace string, rev int64) (*hcCachedArtifact, error) {
	snap, err := CompileHostConfigSnapshot(configs, identity, cell, labels, namespace, rev, time.Now())
	if err != nil {
		return nil, err
	}
	body, err := json.Marshal(snap)
	if err != nil {
		return nil, err
	}
	typeURL := model.HostConfigTypeURL(namespace)
	res := &discoveryv1.Resource{
		Name:    namespace,
		Version: snap.Revision,
		Resource: &anypb.Any{
			TypeUrl: typeURL,
			Value:   body,
		},
	}
	return &hcCachedArtifact{
		snapshot: snap,
		body:     body,
		resource: res,
	}, nil
}

func (m *HostConfigManager) snapshotFor(ctx context.Context, tenant, namespace string) ([]model.HostConfig, int64, error) {
	m.mu.Lock()
	if m.available {
		rev := m.revision
		nsMap := m.byNS[hcSubKey{tenant: tenant, namespace: namespace}]
		out := make([]model.HostConfig, 0, len(nsMap))
		for _, cfg := range nsMap {
			out = append(out, cfg.Clone())
		}
		m.mu.Unlock()
		return out, rev, nil
	}
	m.mu.Unlock()

	v, err := m.viewer.View(ctx, []store.Range{{Tenant: tenant, Kind: model.HostConfigKind}})
	if err != nil {
		return nil, 0, err
	}
	var out []model.HostConfig
	for _, obj := range v.Objects[store.Range{Tenant: tenant, Kind: model.HostConfigKind}] {
		cfg, ok := decodeHostConfig(obj.Data)
		if ok && cfg.Namespace == namespace {
			out = append(out, cfg)
		}
	}
	return out, v.Revision, nil
}

func (m *HostConfigManager) waitAvailable(ctx context.Context) error {
	for {
		m.mu.Lock()
		if m.available {
			m.mu.Unlock()
			return nil
		}
		ch := m.changed
		m.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (m *HostConfigManager) reset(v store.View) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.byKey = make(map[store.ObjectKey]model.HostConfig)
	m.byNS = make(map[hcSubKey]map[string]model.HostConfig)
	m.revision = v.Revision
	for _, objs := range v.Objects {
		for _, obj := range objs {
			if obj.Key.Kind != model.HostConfigKind {
				continue
			}
			cfg, ok := decodeHostConfig(obj.Data)
			if !ok {
				continue
			}
			m.byKey[obj.Key] = cfg
			k := hcSubKey{tenant: cfg.Tenant, namespace: cfg.Namespace}
			if m.byNS[k] == nil {
				m.byNS[k] = make(map[string]model.HostConfig)
			}
			m.byNS[k][cfg.Name] = cfg
		}
	}
	m.available = true
	m.signalLocked()
	m.clearCache()
	for k := range m.subscribers {
		m.notifyLocked(k)
	}
}

func (m *HostConfigManager) consume(ctx context.Context, batches <-chan store.RevisionBatch) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case batch, ok := <-batches:
			if !ok {
				return errors.New("plancache: hostconfig revision watch closed")
			}
			m.applyBatch(batch)
		}
	}
}

func (m *HostConfigManager) applyBatch(batch store.RevisionBatch) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if batch.Revision > m.revision {
		m.revision = batch.Revision
	}
	dirty := make(map[hcSubKey]struct{})
	for _, ev := range batch.Events {
		if ev.Object.Key.Kind != model.HostConfigKind {
			continue
		}
		if prev, had := m.byKey[ev.Object.Key]; had {
			pk := hcSubKey{tenant: prev.Tenant, namespace: prev.Namespace}
			if nsMap := m.byNS[pk]; nsMap != nil {
				delete(nsMap, prev.Name)
				if len(nsMap) == 0 {
					delete(m.byNS, pk)
				}
			}
			delete(m.byKey, ev.Object.Key)
			dirty[pk] = struct{}{}
		}
		if ev.Type == store.EventDelete {
			continue
		}
		cfg, ok := decodeHostConfig(ev.Object.Data)
		if !ok {
			continue
		}
		m.byKey[ev.Object.Key] = cfg
		k := hcSubKey{tenant: cfg.Tenant, namespace: cfg.Namespace}
		if m.byNS[k] == nil {
			m.byNS[k] = make(map[string]model.HostConfig)
		}
		m.byNS[k][cfg.Name] = cfg
		dirty[k] = struct{}{}
	}
	if len(dirty) == 0 {
		return
	}
	m.evictNamespaces(dirty)
	for k := range dirty {
		m.notifyLocked(k)
	}
}

func (m *HostConfigManager) evictNamespaces(dirty map[hcSubKey]struct{}) {
	m.cacheMu.Lock()
	defer m.cacheMu.Unlock()
	for k := range m.cache {
		if _, ok := dirty[hcSubKey{tenant: k.tenant, namespace: k.namespace}]; ok {
			delete(m.cache, k)
		}
	}
}

func (m *HostConfigManager) clearCache() {
	m.cacheMu.Lock()
	clear(m.cache)
	m.cacheMu.Unlock()
}

func (m *HostConfigManager) notifyLocked(k hcSubKey) {
	for ch := range m.subscribers[k] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (m *HostConfigManager) signalLocked() {
	close(m.changed)
	m.changed = make(chan struct{})
}

func (m *HostConfigManager) invalidate() {
	m.mu.Lock()
	m.available = false
	m.signalLocked()
	m.mu.Unlock()
}

func (m *HostConfigManager) closeSubscribers() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, subs := range m.subscribers {
		for ch := range subs {
			delete(subs, ch)
			close(ch)
		}
		delete(m.subscribers, k)
	}
}

func decodeHostConfig(data []byte) (model.HostConfig, bool) {
	var rec storedHostConfig
	if err := json.Unmarshal(data, &rec); err != nil {
		return model.HostConfig{}, false
	}
	if rec.Spec.Validate() != nil {
		return model.HostConfig{}, false
	}
	return rec.Spec, true
}

func digestHostConfigLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := slices.Sorted(maps.Keys(labels))
	h := sha256.New()
	for _, k := range keys {
		h.Write([]byte(k))
		h.Write([]byte{0})
		h.Write([]byte(labels[k]))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func computeHostConfigRevision(tenant, namespace, nodeID, workloadID, contentType string, matchedNames []string, payload []byte) string {
	h := sha256.New()
	writeField := func(s string) {
		h.Write([]byte(strconv.Itoa(len(s))))
		h.Write([]byte{':'})
		h.Write([]byte(s))
		h.Write([]byte{0})
	}
	writeField(tenant)
	writeField(namespace)
	writeField(nodeID)
	writeField(workloadID)
	writeField(contentType)
	for _, name := range matchedNames {
		writeField(name)
	}
	h.Write([]byte{'|'})
	h.Write(payload)
	return hex.EncodeToString(h.Sum(nil))
}
