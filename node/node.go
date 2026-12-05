package node

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/internal/node/pipeline"
	"github.com/fastabc/fastmesh/internal/node/state"
	"google.golang.org/grpc"
)

type Config struct {
	Identity                                         spiffe.Source
	ControllerAddrs, AllowedControllerIDs            []string
	TrustDomain, Tenant, RegistrationToken, StateDir string
	RegistrationTokenFile                            string
	// ListenAddress is the local bind IP and port; port zero requests an
	// ephemeral port. Wildcard binds require a concrete AdvertiseAddress.
	// AdvertiseAddress port zero reuses the actual listener port.
	ListenAddress    string
	AdvertiseAddress string
	ConnectTimeout   time.Duration
	// DrainTimeout bounds listener/connection draining. Close also waits for
	// control and apply work; a blocking hook can outlive this timeout.
	DrainTimeout time.Duration
	// DialTimeout bounds the whole Dial; ConnectTimeout bounds one attempt.
	DialTimeout     time.Duration
	Observer        Observer
	TrafficObserver TrafficObserver
	// Transport optionally overrides the underlay data-plane dialer/listener
	// beneath FastMesh's mandatory SPIFFE mTLS handshake and authorization.
	Transport Transport
	// TransportFactory lazily creates Transport using the Node's unified
	// SPIFFE identity source and resolved trust domain.
	TransportFactory func(identity spiffe.Source, trustDomain string) (Transport, error)
	// AutoRenew optionally manages background enrollment SVID renewal using
	// RenewEnrollment while the Node is running.
	AutoRenew *AutoRenewConfig
	// ControlOnly runs registration, auto-renewal, and ControlConn() without
	// subscribing to fastmesh.plan.v1 or validating ListenAddress.
	ControlOnly bool
	// RelayAddrs lists external relay endpoints advertised for NAT-behind services.
	RelayAddrs []string
	// RelayOnly disables direct TCP listening and registers only relay paths.
	RelayOnly bool
	// HealthCheck optionally runs periodic readiness probes for bound listeners.
	HealthCheck         func(context.Context) error
	HealthCheckInterval time.Duration
	// HostConfigs registers per-namespace HostConfig update handlers.
	HostConfigs map[string]HostConfigHandler
	// hostResourceReporter configures periodic and high-water host resource reporting.
	hostResourceReporter *hostResourceReporterConfig
	// quotaClient configures the distributed UsageQuota credit-lease client.
	quotaClient *QuotaClientConfig
}

// Node embeds control-plane synchronization and local service communication.
// One state directory belongs to one workload/node process at a time.
type Node struct {
	cfg               Config
	x509Source        *spiffe.X509Source
	baseCancel        context.CancelFunc
	ownedTransport    Transport
	state             *state.Store
	runtime           *dataplane.Runtime
	pipeline          *pipeline.Pipeline
	mu                sync.Mutex
	starting          bool
	started, closed   bool
	controlStarted    bool
	healthStarted     bool
	healthReady       atomic.Bool
	meshPlanActive    bool
	meshPlanReady     chan struct{}
	mirrorSem         chan struct{}
	recipient         model.NodeIdentity
	ctx               context.Context
	cancel            context.CancelFunc
	initDone, runDone chan struct{}
	renewDone         chan struct{}
	runErr            error
	nodeID            string
	lastContact       time.Time
	controlState      string
	lastApplyFailure  string
	conns             []*grpc.ClientConn
	bindings          map[ServiceRef]*Listener
	tunnels           map[*Tunnel]struct{}
	activeHostConfigs map[string]HostConfigUpdate
	hcWG              sync.WaitGroup
	lastHostRes       model.HostResourceSnapshot
	hasLastHostRes    bool
	hrWG              sync.WaitGroup
	quota             *QuotaClient
	quotaWG           sync.WaitGroup
	closeOnce         sync.Once
	closeErr          error
}

func validateListenConfig(cfg *Config) error {
	if cfg.RelayOnly {
		if len(cfg.RelayAddrs) == 0 {
			return errors.New("node: relay-only mode requires at least one relay address")
		}
		return nil
	}
	if cfg.ListenAddress == "" {
		cfg.ListenAddress = "127.0.0.1:0"
	}
	listen, err := netip.ParseAddrPort(cfg.ListenAddress)
	if err != nil {
		return errors.New("node: listen address must be an IP and port")
	}
	if cfg.AdvertiseAddress == "" && (listen.Addr().IsUnspecified() || listen.Addr().IsMulticast()) {
		return errors.New("node: wildcard listener requires a concrete advertise address")
	}
	if cfg.AdvertiseAddress != "" {
		a, err := netip.ParseAddrPort(cfg.AdvertiseAddress)
		if err != nil || a.Addr().IsUnspecified() || a.Addr().IsMulticast() {
			return errors.New("node: advertise address must be a concrete IP and port")
		}
	}
	return nil
}

func New(cfg Config, options ...Option) (*Node, error) {
	for _, option := range options {
		if option == nil {
			continue
		}
		if err := option(&cfg); err != nil {
			return nil, err
		}
	}
	if cfg.RegistrationToken == "" && cfg.RegistrationTokenFile != "" {
		raw, err := os.ReadFile(cfg.RegistrationTokenFile)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("node: read registration token file: %w", err)
		}
		cfg.RegistrationToken = strings.TrimSpace(string(raw))
	}
	if cfg.Identity == nil || len(cfg.ControllerAddrs) == 0 || len(cfg.AllowedControllerIDs) == 0 || cfg.StateDir == "" || !model.ExactName(cfg.Tenant) {
		return nil, errors.New("node: identity, controllers, controller allowlist, state directory and tenant required")
	}
	if cfg.ConnectTimeout <= 0 {
		cfg.ConnectTimeout = 5 * time.Second
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = cfg.ConnectTimeout
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = 5 * time.Second
	}
	if !cfg.ControlOnly {
		if err := validateListenConfig(&cfg); err != nil {
			return nil, err
		}
	}
	baseCtx, baseCancel := context.WithCancel(context.Background())
	var ownedTransport Transport
	if cfg.Transport == nil && cfg.TransportFactory != nil {
		td := cfg.TrustDomain
		if td == "" {
			svid, err := cfg.Identity.GetSVID(baseCtx)
			if err != nil {
				baseCancel()
				return nil, err
			}
			td = svid.ID.TrustDomain().String()
		}
		tr, err := cfg.TransportFactory(cfg.Identity, td)
		if err != nil {
			baseCancel()
			return nil, err
		}
		cfg.Transport = tr
		ownedTransport = tr
	}
	x509Src := spiffe.NewX509Source(baseCtx, cfg.Identity)
	r := dataplane.New(x509Src, cfg.ConnectTimeout)
	if cfg.Observer != nil {
		r.SetObserver(cfg.Observer)
	}
	if cfg.TrafficObserver != nil {
		r.SetTrafficObserver(cfg.TrafficObserver)
	}
	if cfg.Transport != nil {
		r.SetTransport(cfg.Transport)
	}
	n := &Node{
		cfg:            cfg,
		x509Source:     x509Src,
		baseCancel:     baseCancel,
		ownedTransport: ownedTransport,
		runtime:        r,
		mirrorSem:      make(chan struct{}, 64),
		initDone:       make(chan struct{}),
		runDone:        make(chan struct{}),
		renewDone:      make(chan struct{}),
		bindings:       map[ServiceRef]*Listener{},
		tunnels:        map[*Tunnel]struct{}{},
	}
	n.healthReady.Store(true)
	return n, nil
}

type Option func(*Config) error

type ServiceRef = model.ServiceRef

// Transport abstracts underlay network dialing and listening beneath
// FastMesh's mandatory SPIFFE mTLS handshake, owner identity verification,
// circuit breaking, and connection admission.
type Transport = dataplane.Transport
