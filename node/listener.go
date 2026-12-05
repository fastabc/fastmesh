package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"time"

	endpointv1 "github.com/fastabc/fastmesh/api/endpoint/v1"
	"github.com/fastabc/fastmesh/internal/backoff"
	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Listener is a bound service endpoint. Close unpublishes it; SetServing
// changes application readiness without changing the instance generation.
type Listener struct {
	leaseMu    sync.Mutex
	serving    bool
	closing    bool
	listener   *dataplane.Listener
	node       *Node
	instance   string
	relaySlot  string
	generation uint64
	cancel     context.CancelFunc
	done       chan struct{}
	once       sync.Once
	err        error
	httpServer *http.Server
	grpcServer *grpc.Server
	status     BindingStatus // protected by node.mu
}

func (n *Node) listen(ctx context.Context, ref ServiceRef, httpMode bool) (*Listener, error) {
	n.mu.Lock()
	if !n.started || n.closed || n.nodeID == "" || n.ctx == nil {
		n.mu.Unlock()
		return nil, net.ErrClosed
	}
	nodeID := n.nodeID
	nodeCtx := n.ctx
	if _, ok := n.bindings[ref]; ok {
		n.mu.Unlock()
		return nil, errors.New("node: service already bound")
	}
	// Reserve the service while registration is in progress.
	n.bindings[ref] = nil
	n.mu.Unlock()
	var bound *Listener
	defer func() {
		if bound == nil {
			n.mu.Lock()
			delete(n.bindings, ref)
			n.mu.Unlock()
		}
	}()
	id := sha256.Sum256([]byte(nodeID + "\x00" + ref.Service + "\x00" + ref.Port))
	instanceID := fmt.Sprintf("mesh-%x", id[:16])
	var relaySlot string
	if len(n.cfg.RelayAddrs) > 0 {
		relaySlot = fmt.Sprintf("%s/%s/%s", ref.Service, ref.Port, instanceID)
	}
	l, err := n.runtime.ListenWithRelay(ctx, ref, n.cfg.ListenAddress, relaySlot, n.cfg.RelayOnly, httpMode)
	if err != nil {
		return nil, err
	}
	initialServing := n.healthReady.Load()
	b := &Listener{listener: l, node: n, instance: instanceID, relaySlot: relaySlot, serving: initialServing, done: make(chan struct{})}
	lease, err := b.register(ctx, initialServing)
	if err != nil {
		_ = l.Close()
		if b.generation > 0 {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), n.cfg.ConnectTimeout)
			b.deregisterBestEffort(cleanupCtx, b.generation)
			cancel()
		}
		return nil, err
	}
	bctx, cancel := context.WithCancel(nodeCtx)
	b.cancel = cancel
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		cancel()
		_ = l.Close()
		deregCtx, deregCancel := context.WithTimeout(context.Background(), n.cfg.ConnectTimeout)
		b.deregisterBestEffort(deregCtx, b.generation)
		deregCancel()
		return nil, net.ErrClosed
	}
	n.bindings[ref] = b
	n.mu.Unlock()
	bound = b
	go b.renew(bctx, lease)
	return b, nil
}

func (b *Listener) register(ctx context.Context, serving bool) (*endpointv1.EndpointLease, error) {
	return b.registerConditions(ctx, serving, false)
}

func (b *Listener) registerConditions(ctx context.Context, serving, terminating bool) (*endpointv1.EndpointLease, error) {
	if serving {
		p := b.node.runtime.CurrentPlan()
		if !dataplane.Fresh(p) || b.node.runtime.Inbound(p, b.listener.Service()) == nil {
			return nil, ErrDenied
		}
	}
	generation, err := b.node.state.NextMeshGeneration()
	if err != nil {
		return nil, err
	}
	b.generation = generation
	nodeID := b.node.currentNodeID()
	lease, err := b.node.lease(ctx, func(ctx context.Context, client endpointv1.EndpointRegistryClient) (*endpointv1.EndpointLease, error) {
		return client.RegisterEndpoint(ctx, &endpointv1.RegisterEndpointRequest{
			NodeId:      nodeID,
			Service:     b.listener.Service().Service,
			Port:        b.listener.Service().Port,
			InstanceId:  b.instance,
			Generation:  generation,
			Address:     b.advertiseAddress(),
			RelayAddrs:  b.node.cfg.RelayAddrs,
			RelaySlot:   b.relaySlot,
			Ready:       serving && !terminating,
			Serving:     serving,
			Terminating: terminating,
		})
	})
	if err == nil {
		b.recordLease(lease, serving)
	}
	return lease, err
}

func (b *Listener) renew(ctx context.Context, lease *endpointv1.EndpointLease) {
	defer close(b.done)
	retryBackoff := backoff.Jittered{Base: 100 * time.Millisecond, Max: time.Second}
	retry := time.Duration(0)
	for {
		delay := 100 * time.Millisecond
		if lease != nil {
			delay = max(time.Until(lease.ExpiresAt.AsTime())/3, time.Millisecond)
		}
		if retry > 0 {
			delay = retry
			if lease != nil {
				delay = min(delay, max(time.Until(lease.ExpiresAt.AsTime()), time.Millisecond))
			}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if lease != nil && !time.Now().Before(lease.ExpiresAt.AsTime()) {
			lease = nil
		}
		b.leaseMu.Lock()
		var next *endpointv1.EndpointLease
		var err error
		if lease == nil {
			next, err = b.register(ctx, b.serving)
		} else {
			nodeID := b.node.currentNodeID()
			next, err = b.node.lease(ctx, func(ctx context.Context, client endpointv1.EndpointRegistryClient) (*endpointv1.EndpointLease, error) {
				return client.RenewEndpoint(ctx, &endpointv1.EndpointRequest{NodeId: nodeID, Service: b.listener.Service().Service, InstanceId: b.instance, Generation: b.generation})
			})
		}
		if err == nil {
			b.recordLease(next, b.serving)
		}
		b.leaseMu.Unlock()
		if err == nil {
			lease, retry = next, 0
			retryBackoff.Reset()
			continue
		}
		if status.Code(err) == codes.FailedPrecondition {
			lease = nil
		}
		retry = retryBackoff.Next()
	}
}

func (b *Listener) advertiseAddress() string {
	if b.node.cfg.RelayOnly {
		return ""
	}
	if b.node.cfg.AdvertiseAddress == "" {
		if b.Addr() == nil {
			return ""
		}
		return b.Addr().String()
	}
	a, err := netip.ParseAddrPort(b.node.cfg.AdvertiseAddress)
	if err != nil {
		return ""
	}
	if a.Port() == 0 {
		if tcpAddr, ok := b.Addr().(*net.TCPAddr); ok {
			a = netip.AddrPortFrom(a.Addr(), uint16(tcpAddr.Port))
		} else if ap, err := netip.ParseAddrPort(b.Addr().String()); err == nil {
			a = netip.AddrPortFrom(a.Addr(), ap.Port())
		}
	}
	return a.String()
}

func (b *Listener) SetServing(ok bool) error {
	b.leaseMu.Lock()
	defer b.leaseMu.Unlock()
	if b.closing {
		return net.ErrClosed
	}
	ctx, cancel := context.WithTimeout(b.node.sessionContext(), b.node.cfg.ConnectTimeout)
	defer cancel()
	nodeID := b.node.currentNodeID()
	lease, err := b.node.lease(ctx, func(ctx context.Context, client endpointv1.EndpointRegistryClient) (*endpointv1.EndpointLease, error) {
		return client.SetEndpointServing(ctx, &endpointv1.EndpointRequest{NodeId: nodeID, Service: b.listener.Service().Service, InstanceId: b.instance, Generation: b.generation, Serving: ok})
	})
	if err == nil {
		b.serving = ok
		b.recordLease(lease, ok)
	}
	return err
}

func (b *Listener) Accept() (net.Conn, error) { return b.listener.Accept() }

func (b *Listener) Addr() net.Addr { return b.listener.Addr() }

func (b *Listener) recordLease(lease *endpointv1.EndpointLease, serving bool) {
	b.node.mu.Lock()
	defer b.node.mu.Unlock()
	b.status = BindingStatus{Serving: serving, LeaseExpiresAt: lease.GetExpiresAt().AsTime()}
}

func (b *Listener) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), b.node.cfg.DrainTimeout)
	defer cancel()
	return b.close(ctx)
}

func (b *Listener) close(ctx context.Context) error {
	b.once.Do(func() {
		b.leaseMu.Lock()
		b.closing = true
		serving := b.serving
		b.leaseMu.Unlock()
		b.cancel()
		<-b.done
		previous := b.generation
		if serving {
			// Advertise draining only for an instance that was still serving.
			_, _ = b.registerConditions(ctx, true, true)
		}
		b.err = b.listener.Close()
		b.node.mu.Lock()
		httpServer := b.httpServer
		grpcServer := b.grpcServer
		b.node.mu.Unlock()
		if httpServer != nil {
			if err := httpServer.Shutdown(ctx); err != nil {
				b.err = err
			}
		}
		if grpcServer != nil {
			if err := stopGRPCServerBounded(ctx, grpcServer); err != nil && b.err == nil {
				b.err = err
			}
		}
		// A failed publish may have committed remotely. Try the newly reserved
		// generation and the previous one; endpoint CAS prevents deleting a newer
		// replacement while cleaning up either possible outcome. Use a fresh
		// ConnectTimeout budget so draining up to DrainTimeout does not starve
		// deregistration.
		deregCtx, deregCancel := context.WithTimeout(context.Background(), b.node.cfg.ConnectTimeout)
		b.deregisterBestEffort(deregCtx, b.generation, previous)
		deregCancel()
		b.node.mu.Lock()
		delete(b.node.bindings, b.listener.Service())
		b.node.mu.Unlock()
	})
	return b.err
}

func stopGRPCServerBounded(ctx context.Context, gs *grpc.Server) error {
	stopped := make(chan struct{})
	go func() {
		gs.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
		return nil
	case <-ctx.Done():
		gs.Stop()
		<-stopped
		return ctx.Err()
	}
}

func (b *Listener) deregisterBestEffort(ctx context.Context, generations ...uint64) {
	nodeID := b.node.currentNodeID()
	conns := b.node.controllerConns()
	var last uint64
	for _, generation := range generations {
		if generation == 0 || generation == last {
			continue
		}
		last = generation
		for _, conn := range conns {
			_, err := endpointv1.NewEndpointRegistryClient(conn).DeregisterEndpoint(ctx, &endpointv1.EndpointRequest{
				NodeId:     nodeID,
				Service:    b.listener.Service().Service,
				InstanceId: b.instance,
				Generation: generation,
			})
			if err == nil {
				return
			}
		}
	}
}

func (n *Node) Listen(ctx context.Context, service ServiceRef) (*Listener, error) {
	return n.listen(ctx, service, false)
}
