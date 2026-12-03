package node

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"google.golang.org/grpc"
)

// OpenOption configures Node construction in Open.
type OpenOption func(*openConfig) error

type openConfig struct {
	cfg           Config
	joinTokenFile string
	nodeOptions   []Option
}

// PreviewOpenConfig applies opts to a copy of default Config without starting
// a Node. Callers such as devmesh use it to inspect configured values (e.g.
// Tenant) before issuing enrollment tokens.
func PreviewOpenConfig(opts ...OpenOption) (Config, error) {
	oc := openConfig{
		cfg: Config{
			Tenant: model.DefaultTenant,
		},
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&oc); err != nil {
			return Config{}, err
		}
	}
	return oc.cfg, nil
}

// WithControllers adds one controller address and its expected SPIFFE ID.
func WithControllers(addr, allowedControllerID string) OpenOption {
	return func(o *openConfig) error {
		if addr != "" {
			o.cfg.ControllerAddrs = append(o.cfg.ControllerAddrs, addr)
		}
		if allowedControllerID != "" {
			o.cfg.AllowedControllerIDs = append(o.cfg.AllowedControllerIDs, allowedControllerID)
		}
		return nil
	}
}

// WithControllerAddrs appends controller dial addresses.
func WithControllerAddrs(addrs ...string) OpenOption {
	return func(o *openConfig) error {
		o.cfg.ControllerAddrs = append(o.cfg.ControllerAddrs, addrs...)
		return nil
	}
}

// WithAllowedControllerIDs appends expected controller SPIFFE IDs.
func WithAllowedControllerIDs(ids ...string) OpenOption {
	return func(o *openConfig) error {
		o.cfg.AllowedControllerIDs = append(o.cfg.AllowedControllerIDs, ids...)
		return nil
	}
}

// WithTenant sets the node tenant (defaults to model.DefaultTenant).
func WithTenant(tenant string) OpenOption {
	return func(o *openConfig) error {
		o.cfg.Tenant = tenant
		return nil
	}
}

// WithTrustDomain overrides the trust domain (otherwise derived from identity).
func WithTrustDomain(trustDomain string) OpenOption {
	return func(o *openConfig) error {
		o.cfg.TrustDomain = trustDomain
		return nil
	}
}

// WithStateDir sets the persistent node state directory.
func WithStateDir(dir string) OpenOption {
	return func(o *openConfig) error {
		o.cfg.StateDir = dir
		return nil
	}
}

// WithJoinToken supplies the enrollment join token directly.
func WithJoinToken(token string) OpenOption {
	return func(o *openConfig) error {
		o.cfg.JoinToken = strings.TrimSpace(token)
		return nil
	}
}

// WithJoinTokenFile loads the enrollment join token from path when no inline
// token is provided.
func WithJoinTokenFile(path string) OpenOption {
	return func(o *openConfig) error {
		o.joinTokenFile = path
		return nil
	}
}

// WithListenAddr sets the local mesh listener IP:port.
func WithListenAddr(addr string) OpenOption {
	return func(o *openConfig) error {
		o.cfg.ListenAddress = addr
		return nil
	}
}

// WithAdvertiseAddr sets the reachable mesh IP:port advertised to peers.
func WithAdvertiseAddr(addr string) OpenOption {
	return func(o *openConfig) error {
		o.cfg.AdvertiseAddress = addr
		return nil
	}
}

// WithTimeouts configures connect, dial, and drain timeouts.
func WithTimeouts(connect, dial, drain time.Duration) OpenOption {
	return func(o *openConfig) error {
		o.cfg.ConnectTimeout = connect
		o.cfg.DialTimeout = dial
		o.cfg.DrainTimeout = drain
		return nil
	}
}

// WithNodeOption forwards a lower-level Node Option (such as WithObserver).
func WithNodeOption(opt Option) OpenOption {
	return func(o *openConfig) error {
		if opt != nil {
			o.nodeOptions = append(o.nodeOptions, opt)
		}
		return nil
	}
}

// Open constructs and starts a Node using convention-over-configuration:
// TrustDomain is derived from identity if omitted, Tenant defaults to "default",
// and join token files are read automatically. Call Close when finished.
func Open(ctx context.Context, identity spiffe.Source, opts ...OpenOption) (*Node, error) {
	if identity == nil {
		return nil, errors.New("mesh node: identity source required")
	}
	oc := openConfig{
		cfg: Config{
			Identity: identity,
			Tenant:   model.DefaultTenant,
		},
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&oc); err != nil {
			return nil, err
		}
	}
	if oc.cfg.TrustDomain == "" {
		svid, err := identity.GetSVID(ctx)
		if err != nil {
			return nil, err
		}
		if svid.ID.IsZero() {
			return nil, spiffe.ErrInvalidSVID
		}
		oc.cfg.TrustDomain = svid.ID.TrustDomain().String()
	}
	if oc.cfg.JoinToken == "" && oc.joinTokenFile != "" {
		raw, err := os.ReadFile(oc.joinTokenFile)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		oc.cfg.JoinToken = strings.TrimSpace(string(raw))
	}
	n, err := New(oc.cfg, oc.nodeOptions...)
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
