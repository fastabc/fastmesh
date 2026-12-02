package dataplane

import (
	"context"
	"github.com/fastabc/fastmesh/internal/nodesession"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node/breaker"
	"github.com/fastabc/fastmesh/policy/snapshot"
)

// ServiceRef names one port in the node's tenant-scoped service catalog.
type ServiceRef = model.ServiceRef

type Runtime struct {
	recipient        nodesession.Session
	observer         atomic.Pointer[Observer]
	observedHash     string
	identity         spiffe.Source
	x509Source       *spiffe.X509Source
	timeout          time.Duration
	plan             planHolder
	verifyStoredPlan func(context.Context, *snapshot.Snapshot) (*model.Plan, error)
	mu               sync.Mutex
	inputPlan        *model.Plan // Last committed signed input; protected by mu.
	closed           bool
	listeners        map[*Listener]struct{}
	active           map[*Conn]struct{}
	circuits         map[endpointKey]*breaker.Breaker
	connections      map[endpointKey]int
	zero             chan struct{}
	changed          chan struct{}
}

func New(identity spiffe.Source, timeout time.Duration) *Runtime {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	zero := make(chan struct{})
	close(zero)
	return &Runtime{identity: identity, x509Source: spiffe.NewX509Source(context.Background(), identity), timeout: timeout, listeners: map[*Listener]struct{}{}, active: map[*Conn]struct{}{}, circuits: map[endpointKey]*breaker.Breaker{}, connections: map[endpointKey]int{}, zero: zero, changed: make(chan struct{})}
}

func (r *Runtime) tlsSource() *spiffe.X509Source {
	if r.x509Source != nil {
		return r.x509Source
	}
	return spiffe.NewX509Source(context.Background(), r.identity)
}

func (r *Runtime) Shutdown(ctx context.Context) error {
	r.mu.Lock()
	r.closed = true
	r.signalAvailability()
	listeners := make([]*Listener, 0, len(r.listeners))
	for l := range r.listeners {
		listeners = append(listeners, l)
	}
	zero := r.zero
	r.mu.Unlock()
	for _, l := range listeners {
		_ = l.Close()
	}
	select {
	case <-zero:
		return nil
	case <-ctx.Done():
		r.mu.Lock()
		connections := make([]*Conn, 0, len(r.active))
		for c := range r.active {
			connections = append(connections, c)
		}
		r.mu.Unlock()
		for _, c := range connections {
			_ = c.Close()
		}
		return ctx.Err()
	}
}

// SetStoredPlanVerifier configures stored-plan verification before the runtime
// is started. Published plans and connection state remain owned by the runtime.
func (r *Runtime) SetStoredPlanVerifier(verify func(context.Context, *snapshot.Snapshot) (*model.Plan, error)) {
	r.verifyStoredPlan = verify
}

func (r *Runtime) SetRecipient(recipient nodesession.Session) {
	r.mu.Lock()
	r.recipient = recipient
	r.mu.Unlock()
}

func (r *Runtime) Recipient() nodesession.Session {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.recipient
}

func (r *Runtime) SetObserver(observer Observer) {
	if observer == nil {
		r.observer.Store(nil)
		return
	}
	r.observer.Store(&observer)
}

func (r *Runtime) Observer() Observer {
	if p := r.observer.Load(); p != nil {
		return *p
	}
	return nil
}

func (r *Runtime) CommitInputPlan(p *model.Plan) { r.mu.Lock(); r.inputPlan = p; r.mu.Unlock() }

func (r *Runtime) ActiveConnections() int { r.mu.Lock(); defer r.mu.Unlock(); return len(r.active) }
