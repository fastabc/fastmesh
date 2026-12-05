package node

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/resolver"
)

// GRPCScheme is the target URI scheme used by FastMesh's native gRPC resolver.
const GRPCScheme = "fastmesh"

const grpcInstancePrefix = "instance://"

const defaultGRPCServiceConfig = `{"loadBalancingConfig":[{"round_robin":{}}]}`

// GRPCTarget formats a gRPC client target URI for service suitable for
// grpc.NewClient(n.GRPCTarget(ref), n.GRPCDialOptions(ref)...).
func (n *Node) GRPCTarget(service ServiceRef) string {
	if service.Tenant != "" {
		return GRPCScheme + ":///" + service.Tenant + "/" + service.Service + "/" + service.Port
	}
	return GRPCScheme + ":///" + service.Service + "/" + service.Port
}

// GRPCClient opens a gRPC ClientConn to service backed by FastMesh's native
// endpoint resolver, round-robin SubConn load balancing, SPIFFE mTLS, and
// unary/stream traffic governance. Close the returned ClientConn when done.
func (n *Node) GRPCClient(service ServiceRef, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	dialOpts := append(n.GRPCDialOptions(service), opts...)
	return grpc.NewClient(n.GRPCTarget(service), dialOpts...)
}

func (n *Node) dialEndpoint(ctx context.Context, ref ServiceRef, addr netip.AddrPort) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, n.dialTimeout())
	defer cancel()
	conn, err := n.runtime.DialEndpoint(ctx, ref, addr)
	if Reason(err) == "denied" && n.runtime.Observer() != nil {
		n.runtime.Observer().ConnDenied(Outbound, ref, n.runtime.Recipient().WorkloadID, err.Error())
	}
	return conn, err
}

func (n *Node) dialInstance(ctx context.Context, ref ServiceRef, instanceID string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, n.dialTimeout())
	defer cancel()
	conn, err := n.runtime.DialInstance(ctx, ref, instanceID)
	if Reason(err) == "denied" && n.runtime.Observer() != nil {
		n.runtime.Observer().ConnDenied(Outbound, ref, n.runtime.Recipient().WorkloadID, err.Error())
	}
	return conn, err
}

func (n *Node) grpcResolverBuilder(service ServiceRef) resolver.Builder {
	return &meshResolverBuilder{node: n, fallback: service}
}

type meshResolverBuilder struct {
	node     *Node
	fallback ServiceRef
}

func (b *meshResolverBuilder) Scheme() string { return GRPCScheme }

func (b *meshResolverBuilder) Build(target resolver.Target, cc resolver.ClientConn, _ resolver.BuildOptions) (resolver.Resolver, error) {
	ref := b.fallback
	if path := strings.TrimPrefix(target.Endpoint(), "/"); path != "" {
		parts := strings.Split(path, "/")
		switch len(parts) {
		case 2:
			if parts[0] == "" || parts[1] == "" {
				return nil, fmt.Errorf("node: invalid fastmesh gRPC target %q", target.Endpoint())
			}
			ref = ServiceRef{Service: parts[0], Port: parts[1]}
		case 3:
			if parts[0] == "" || parts[1] == "" || parts[2] == "" {
				return nil, fmt.Errorf("node: invalid fastmesh gRPC target %q", target.Endpoint())
			}
			ref = ServiceRef{Tenant: parts[0], Service: parts[1], Port: parts[2]}
		default:
			return nil, fmt.Errorf("node: invalid fastmesh gRPC target %q", target.Endpoint())
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &meshResolver{
		node:   b.node,
		ref:    ref,
		cc:     cc,
		ctx:    ctx,
		cancel: cancel,
		poke:   make(chan struct{}, 1),
		done:   make(chan struct{}),
	}
	r.push()
	go r.watch()
	return r, nil
}

type meshResolver struct {
	node      *Node
	ref       ServiceRef
	cc        resolver.ClientConn
	ctx       context.Context
	cancel    context.CancelFunc
	poke      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	lastAddrs []string
}

func (r *meshResolver) ResolveNow(resolver.ResolveNowOptions) {
	select {
	case r.poke <- struct{}{}:
	default:
	}
}

func (r *meshResolver) Close() {
	r.closeOnce.Do(func() {
		r.cancel()
		<-r.done
	})
}

func (r *meshResolver) watch() {
	defer close(r.done)
	for {
		changed, closed := r.node.runtime.Changed()
		if closed {
			return
		}
		select {
		case <-r.ctx.Done():
			return
		case <-changed:
			r.push()
		case <-r.poke:
			r.push()
		}
	}
}

func (r *meshResolver) push() {
	p := r.node.runtime.CurrentPlan()
	eps := r.node.runtime.SelectableEndpoints(p, r.ref, time.Now())
	addrs := make([]string, len(eps))
	resEndpoints := make([]resolver.Endpoint, len(eps))
	for i, ep := range eps {
		addrStr := grpcInstancePrefix + ep.InstanceID
		addrs[i] = addrStr
		resEndpoints[i] = resolver.Endpoint{
			Addresses: []resolver.Address{{Addr: addrStr}},
		}
	}
	if equalStrings(r.lastAddrs, addrs) {
		return
	}
	r.lastAddrs = addrs
	_ = r.cc.UpdateState(resolver.State{Endpoints: resEndpoints})
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
