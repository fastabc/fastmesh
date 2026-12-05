package dataplane

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/internal/node/breaker"
)

type Runtime struct {
	recipient       model.NodeIdentity
	observer        atomic.Pointer[Observer]
	trafficObserver atomic.Pointer[TrafficObserver]
	transport       atomic.Pointer[Transport]
	observedHash string
	x509Source   *spiffe.X509Source
	timeout      time.Duration
	plan         planHolder
	mu           sync.Mutex
	closed       bool
	listeners         map[*Listener]struct{}
	active            map[*Conn]struct{}
	circuits          map[endpointKey]*breaker.Breaker
	outlierConfigured map[endpointKey]bool
	endpointFirstSeen map[endpointKey]time.Time
	connections       map[endpointKey]int
	limiters          map[model.ServiceRef]*tokenBucket
	zero              chan struct{}
	changed           chan struct{}
}

func New(x509Source *spiffe.X509Source, timeout time.Duration) *Runtime {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	zero := make(chan struct{})
	close(zero)
	return &Runtime{x509Source: x509Source, timeout: timeout, listeners: map[*Listener]struct{}{}, active: map[*Conn]struct{}{}, circuits: map[endpointKey]*breaker.Breaker{}, outlierConfigured: map[endpointKey]bool{}, endpointFirstSeen: map[endpointKey]time.Time{}, connections: map[endpointKey]int{}, zero: zero, changed: make(chan struct{})}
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

func (r *Runtime) SetRecipient(recipient model.NodeIdentity) {
	r.mu.Lock()
	r.recipient = recipient
	r.mu.Unlock()
}

func (r *Runtime) Recipient() model.NodeIdentity {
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

func (r *Runtime) SetTrafficObserver(observer TrafficObserver) {
	if observer == nil {
		r.trafficObserver.Store(nil)
		return
	}
	r.trafficObserver.Store(&observer)
}

func (r *Runtime) TrafficObserver() TrafficObserver {
	if p := r.trafficObserver.Load(); p != nil {
		return *p
	}
	return nil
}

// SetTransport configures the underlay Transport used for data-plane dialing
// and listening. Passing nil restores the default standard-library TCP transport.
func (r *Runtime) SetTransport(t Transport) {
	if t == nil {
		r.transport.Store(nil)
		return
	}
	r.transport.Store(&t)
}

func (r *Runtime) underlay() Transport {
	if p := r.transport.Load(); p != nil && *p != nil {
		return *p
	}
	return stdTransport{}
}

func (r *Runtime) ActiveConnections() int { r.mu.Lock(); defer r.mu.Unlock(); return len(r.active) }
