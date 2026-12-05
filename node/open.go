package node

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
)

// WithController registers one controller dial address and its expected SPIFFE ID.
// Call multiple times for HA controller deployments.
func WithController(addr, allowedControllerID string) Option {
	return func(c *Config) error {
		if strings.TrimSpace(addr) == "" {
			return errors.New("node: controller address required")
		}
		if allowedControllerID != "" {
			if _, err := spiffeid.FromString(allowedControllerID); err != nil {
				return fmt.Errorf("node: invalid allowed controller SPIFFE ID %q: %w", allowedControllerID, err)
			}
			c.AllowedControllerIDs = append(c.AllowedControllerIDs, allowedControllerID)
		}
		c.ControllerAddrs = append(c.ControllerAddrs, addr)
		return nil
	}
}

// WithTenant sets the node tenant (defaults to model.DefaultTenant).
func WithTenant(tenant string) Option {
	return func(c *Config) error {
		c.Tenant = tenant
		return nil
	}
}

// WithTrustDomain overrides the trust domain (otherwise derived from identity).
func WithTrustDomain(trustDomain string) Option {
	return func(c *Config) error {
		c.TrustDomain = trustDomain
		return nil
	}
}

// WithStateDir sets the persistent node state directory.
func WithStateDir(dir string) Option {
	return func(c *Config) error {
		c.StateDir = dir
		return nil
	}
}

// WithRegistrationToken supplies the token for pre-provisioned node registration.
func WithRegistrationToken(token string) Option {
	return func(c *Config) error {
		c.RegistrationToken = strings.TrimSpace(token)
		return nil
	}
}

// WithRegistrationTokenFile loads a registration token from path when no inline
// token is provided.
func WithRegistrationTokenFile(path string) Option {
	return func(c *Config) error {
		c.RegistrationTokenFile = path
		return nil
	}
}

// WithListenAddr sets the local mesh listener IP:port.
func WithListenAddr(addr string) Option {
	return func(c *Config) error {
		c.ListenAddress = addr
		return nil
	}
}

// WithAdvertiseAddr sets the reachable mesh IP:port advertised to peers.
func WithAdvertiseAddr(addr string) Option {
	return func(c *Config) error {
		c.AdvertiseAddress = addr
		return nil
	}
}

// WithTimeouts configures connect, dial, and drain timeouts.
func WithTimeouts(connect, dial, drain time.Duration) Option {
	return func(c *Config) error {
		c.ConnectTimeout = connect
		c.DialTimeout = dial
		c.DrainTimeout = drain
		return nil
	}
}

// WithTransport overrides the underlay network dialer/listener used by the
// data plane beneath FastMesh's mandatory SPIFFE mTLS, owner verification,
// circuit breaking, and connection admission.
func WithTransport(t Transport) Option {
	return func(c *Config) error {
		c.Transport = t
		return nil
	}
}

// WithTransportFactory lazily constructs the underlay Transport after the Node
// initializes its unified auto-renewing SPIFFE identity source, avoiding
// duplicate enrollment or separate credential lifecycles.
func WithTransportFactory(fn func(identity spiffe.Source, trustDomain string) (Transport, error)) Option {
	return func(c *Config) error {
		c.TransportFactory = fn
		return nil
	}
}

// WithRelay configures relay server addresses advertised alongside (or instead
// of) direct addresses for NAT-behind workloads.
func WithRelay(addrs ...string) Option {
	return func(c *Config) error {
		for _, addr := range addrs {
			trimmed := strings.TrimSpace(addr)
			if trimmed == "" {
				return errors.New("node: relay address must not be empty")
			}
			c.RelayAddrs = append(c.RelayAddrs, trimmed)
		}
		return nil
	}
}

// WithRelayOnly configures a NAT-behind provider node to skip binding a local
// direct TCP listener and accept inbound mesh traffic exclusively over relay
// slots. Requires at least one relay address via WithRelay.
func WithRelayOnly() Option {
	return func(c *Config) error {
		c.RelayOnly = true
		return nil
	}
}

// Open constructs and starts a Node using convention-over-configuration:
// TrustDomain is derived from identity if omitted, Tenant defaults to "default",
// and registration token files are read automatically. Call Close when finished.
func Open(ctx context.Context, identity spiffe.Source, opts ...Option) (*Node, error) {
	if identity == nil {
		return nil, errors.New("node: identity source required")
	}
	cfg := Config{
		Identity: identity,
		Tenant:   model.DefaultTenant,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&cfg); err != nil {
			return nil, err
		}
	}
	if cfg.TrustDomain == "" {
		svid, err := identity.GetSVID(ctx)
		if err != nil {
			return nil, err
		}
		if svid.ID.IsZero() {
			return nil, spiffe.ErrInvalidSVID
		}
		cfg.TrustDomain = svid.ID.TrustDomain().String()
	}
	n, err := New(cfg)
	if err != nil {
		return nil, err
	}
	if err := n.Start(ctx); err != nil {
		_ = n.Close()
		return nil, err
	}
	return n, nil
}

// ServeGRPC binds a gRPC service, registers user handlers via register, and
// starts serving on the authenticated mesh listener in a background goroutine.
// Closing the returned listener or the Node gracefully drains in-flight RPCs
// within DrainTimeout before stopping the server.
func (n *Node) ServeGRPC(ctx context.Context, service ServiceRef, register func(*grpc.Server)) (*grpc.Server, *Listener, error) {
	server, listener, err := n.NewGRPCServer(ctx, service)
	if err != nil {
		return nil, nil, err
	}
	if register != nil {
		register(server)
	}
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		_ = listener.Close()
		server.Stop()
		return nil, nil, net.ErrClosed
	}
	listener.grpcServer = server
	n.mu.Unlock()
	go func() { _ = server.Serve(listener.listener) }()
	return server, listener, nil
}
