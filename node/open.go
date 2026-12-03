package node

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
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

// WithControllerAddrs appends controller dial addresses.
func WithControllerAddrs(addrs ...string) Option {
	return func(c *Config) error {
		c.ControllerAddrs = append(c.ControllerAddrs, addrs...)
		return nil
	}
}

// WithAllowedControllerIDs appends expected controller SPIFFE IDs.
func WithAllowedControllerIDs(ids ...string) Option {
	return func(c *Config) error {
		c.AllowedControllerIDs = append(c.AllowedControllerIDs, ids...)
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

// WithJoinToken supplies the enrollment join token directly.
func WithJoinToken(token string) Option {
	return func(c *Config) error {
		c.JoinToken = strings.TrimSpace(token)
		return nil
	}
}

// WithJoinTokenFile loads the enrollment join token from path when no inline
// token is provided.
func WithJoinTokenFile(path string) Option {
	return func(c *Config) error {
		c.JoinTokenFile = path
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

// Open constructs and starts a Node using convention-over-configuration:
// TrustDomain is derived from identity if omitted, Tenant defaults to "default",
// and join token files are read automatically. Call Close when finished.
func Open(ctx context.Context, identity spiffe.Source, opts ...Option) (*Node, error) {
	if identity == nil {
		return nil, errors.New("mesh node: identity source required")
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
	if cfg.JoinToken == "" && cfg.JoinTokenFile != "" {
		raw, err := os.ReadFile(cfg.JoinTokenFile)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		cfg.JoinToken = strings.TrimSpace(string(raw))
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
