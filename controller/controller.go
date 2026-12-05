package controller

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/controller/discovery"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/controller/index"
	"github.com/fastabc/fastmesh/internal/controller/onboarding"
	"github.com/fastabc/fastmesh/internal/controller/plancache"
	"github.com/fastabc/fastmesh/internal/controller/quota"
	"github.com/fastabc/fastmesh/internal/controller/sessionauth"
	"github.com/fastabc/fastmesh/internal/controller/telemetry"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/election"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Observer augments ADS metrics with compilation, signing and authenticated
// ACK watermarks. Callbacks must be concurrency safe and return promptly.
type Observer interface {
	DiscoveryStreamOpened() func()
	RecordDiscoveryPush(mode string, err error, elapsed time.Duration)
	RecordDiscoveryAck(ok bool)
	RecordPlanCompile(time.Duration, error)
	RecordPlanSignature(time.Duration, error)
	RecordPlanApplied(nodeID string, inputRevision int64)
}

type Config struct {
	Cache                                                  CacheConfig
	CellLabelKey                                           string
	Observer                                               Observer
	ID, Cell, TrustDomain                                  string
	EphemeralTTL                                           time.Duration
	Objects                                                store.ObjectStore
	Leases                                                 store.LeaseStore
	Identity                                               spiffe.Source
	DevInsecure                                            bool
	ControllerAddrs                                        []string
	LeaseTTL, EndpointTTL, PlanValidity, ReconcileInterval time.Duration
	discovery                                              discovery.Config
	// An injected elector belongs to the embedding product's lifecycle.
	Elector        *election.Elector
	grpcRegistrars []func(*grpc.Server)
	enrollment     *EnrollmentConfig
	resources      telemetry.Config
	quota          quota.Config
}

type Option func(*Config)

type compileObserver interface{ RecordPlanCompile(time.Duration, error) }
type signatureObserver interface{ RecordPlanSignature(time.Duration, error) }

type Controller struct {
	compileObserver   compileObserver
	signatureObserver signatureObserver
	cfg               Config
	addressesMu       sync.RWMutex
	objects           store.ObjectStore
	viewer            store.Viewer
	elector           *election.Elector
	ownsElection      bool
	sessionauth       *sessionauth.Authenticator
	onboarding        *onboarding.Manager
	endpoints         *endpoint.Manager
	index             *index.Index
	hostconfigs       *plancache.HostConfigManager
	resources         *telemetry.MemoryStore
	quotas            *quota.Manager
	plans             plancache.Cache
	discoverySrv      atomic.Pointer[discovery.Server]
}

func New(cfg Config, opts ...Option) (*Controller, error) {
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.Observer != nil {
		cfg.discovery.Metrics = cfg.Observer
	}
	if cfg.Objects == nil || cfg.Leases == nil {
		return nil, errors.New("controller: object and lease stores required")
	}
	viewer, ok := cfg.Objects.(store.Viewer)
	if !ok {
		return nil, store.ErrViewUnsupported
	}
	watchable, ok := cfg.Objects.(store.RevisionWatcher)
	if !ok {
		return nil, store.ErrWatchUnsupported
	}
	if !cfg.DevInsecure && cfg.Identity == nil {
		return nil, errors.New("controller: identity required")
	}
	if err := validateEnrollmentConfig(cfg); err != nil {
		return nil, err
	}
	if cfg.EphemeralTTL <= 0 {
		cfg.EphemeralTTL = 5 * time.Minute
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 15 * time.Second
	}
	if cfg.EndpointTTL <= 0 {
		cfg.EndpointTTL = 30 * time.Second
	}
	if cfg.PlanValidity <= 0 {
		cfg.PlanValidity = time.Minute
	}
	if cfg.ReconcileInterval <= 0 {
		cfg.ReconcileInterval = time.Second
	}
	if cfg.LeaseTTL/3 <= 0 || cfg.EndpointTTL/3 <= 0 || cfg.EphemeralTTL/3 <= 0 || cfg.PlanValidity/3 <= 0 {
		return nil, errors.New("controller: lease, endpoint, ephemeral and plan durations must be at least 3ns")
	}
	if cfg.discovery.HeartbeatInterval <= 0 || cfg.discovery.HeartbeatInterval > min(cfg.PlanValidity/3, cfg.EndpointTTL/3, cfg.EphemeralTTL/3) {
		cfg.discovery.HeartbeatInterval = min(cfg.PlanValidity/3, cfg.EndpointTTL/3, cfg.EphemeralTTL/3)
	}
	if cfg.discovery.DefaultTypeURL == "" {
		cfg.discovery.DefaultTypeURL = model.PlanTypeURL
	}
	if cfg.Cache.MaxEntries < 0 || cfg.Cache.MaxPending < 0 || cfg.Cache.Parallelism < 0 || cfg.Cache.MaxTopologyBytes < 0 {
		return nil, errors.New("controller: cache limits must be nonnegative")
	}
	c := &Controller{cfg: cfg, viewer: viewer, elector: cfg.Elector, ownsElection: cfg.Elector == nil}
	c.plans.MaxEntries, c.plans.MaxPending, c.plans.Parallelism = cfg.Cache.MaxEntries, cfg.Cache.MaxPending, cfg.Cache.Parallelism
	c.plans.MaxTopologyBytes = cfg.Cache.MaxTopologyBytes
	c.compileObserver, _ = cfg.discovery.Metrics.(compileObserver)
	c.signatureObserver, _ = cfg.discovery.Metrics.(signatureObserver)
	if c.elector == nil {
		if cfg.ID == "" {
			return nil, errors.New("controller: controller ID required")
		}
		c.elector = election.New(cfg.Leases, election.Config{Holder: cfg.ID, LeaseName: election.LeaseNameFor(cfg.Cell), TTL: cfg.LeaseTTL})
	}
	c.objects = store.FencedFunc(cfg.Objects, cfg.Leases, func() store.FenceToken {
		return store.FenceToken{Name: c.elector.LeaseName(), Holder: c.elector.Holder(), Token: c.elector.Lease().Token}
	})
	c.index = index.New(watchable, viewer)
	c.index.Expiry.NodeTTL = cfg.EphemeralTTL
	c.hostconfigs = plancache.NewHostConfigManager(watchable, viewer)
	c.resources = telemetry.NewMemoryStore(cfg.resources)
	c.quotas = quota.NewManager(c.objects, viewer, cfg.quota)
	c.sessionauth = &sessionauth.Authenticator{
		Objects:         c.objects,
		NodeObject:      c.index.NodeObject,
		DevInsecure:     cfg.DevInsecure,
		Cell:            cfg.Cell,
		CellLabelKey:    cfg.CellLabelKey,
		ContactInterval: min(time.Second, cfg.EphemeralTTL/3),
	}
	c.onboarding = onboarding.New(c.objects)
	c.endpoints = &endpoint.Manager{
		Objects: c.objects,
		TTL:     cfg.EndpointTTL,
		CanBind: func(ctx context.Context, tenant, service string, workload spiffeid.ID) (bool, error) {
			s, err := c.index.TenantView(ctx, tenant)
			if err != nil {
				return false, err
			}
			return s.CanBind(service, workload), nil
		},
		ServiceSpec: func(ctx context.Context, tenant, service string) (model.Service, bool, error) {
			s, err := c.index.TenantView(ctx, tenant)
			if err != nil {
				return model.Service{}, false, err
			}
			spec, ok := s.ServiceSpec(service)
			return spec, ok, nil
		},
	}
	return c, nil
}

func (c *Controller) Active() bool { return c.elector.Active() }

// CacheConfig bounds the built-in mesh compiler. Zero selects 1024 completed
// entries, 64 MiB of serialized topology, 128 pending builds and GOMAXPROCS workers.
// MaxTopologyBytes excludes decoded plans, retained snapshots and pending work.
type CacheConfig struct {
	MaxEntries       int
	MaxPending       int
	Parallelism      int
	MaxTopologyBytes int
}

// CacheStats is a process-local snapshot; queue time includes completed build
// scheduling waits, and excludes compilation, signing and transport.
type CacheStats struct {
	Entries, Pending, Running         int
	Hits, Misses, Evictions, Rejected uint64
	QueueWait                         time.Duration
	TopologyBytes                     int
}

func (c *Controller) CacheStats() CacheStats {
	s := c.plans.Stats()
	return CacheStats{Entries: s.Entries, Pending: s.Pending, Running: s.Running, Hits: s.Hits, Misses: s.Misses, Evictions: s.Evictions, Rejected: s.Rejected, QueueWait: s.QueueWait, TopologyBytes: s.TopologyBytes}
}

func (c *Controller) requireLeader() error {
	if !c.Active() {
		message := "controller is not leader"
		if hint := c.elector.Lease().LeaderHint; hint != "" {
			message += ": leader is " + hint
		}
		return status.Error(codes.Unavailable, message)
	}
	return nil
}
