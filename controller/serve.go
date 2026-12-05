package controller

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	endpointv1 "github.com/fastabc/fastmesh/api/endpoint/v1"
	registrationv1 "github.com/fastabc/fastmesh/api/registration/v1"
	"github.com/fastabc/fastmesh/identity/spiffe"
	quotav1 "github.com/fastabc/fastmesh/internal/api/quota/v1"
	telemetryv1 "github.com/fastabc/fastmesh/internal/api/telemetry/v1"
	"github.com/fastabc/fastmesh/internal/backoff"
	"github.com/fastabc/fastmesh/internal/controller/discovery"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/controller/quota"
	"github.com/fastabc/fastmesh/internal/controller/registration"
	"github.com/fastabc/fastmesh/internal/controller/sessionauth"
	"github.com/fastabc/fastmesh/internal/controller/storeschema"
	"github.com/fastabc/fastmesh/internal/controller/telemetry"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

const gracefulStopTimeout = 5 * time.Second

// ErrStoreSchema is returned when Serve or Run encounters an unversioned or
// incompatible control-plane store.
var ErrStoreSchema = storeschema.ErrStoreSchema

// PeerIDFromContext extracts the authenticated peer SPIFFE ID from an incoming
// controller gRPC context. Custom services registered via WithGRPCRegistrars
// can use this to identify calling nodes over the shared mTLS session.
func PeerIDFromContext(ctx context.Context) (spiffeid.ID, error) {
	id, _, err := sessionauth.PeerSVID(ctx)
	return id, err
}

// AuthorizeNode verifies that the incoming mTLS peer owns the active,
// non-disabled nodeID enrolled in this controller's cell.
func (c *Controller) AuthorizeNode(ctx context.Context, nodeID string) (model.Node, error) {
	return c.sessionauth.AuthorizeReadSession(ctx, nodeID, "")
}

// RegisterServices registers Discovery, RegistrationService and EndpointRegistry on one gRPC server.
func (c *Controller) RegisterServices(gs *grpc.Server) {
	dcfg := c.cfg.discovery
	dcfg.Authorize = c.authorizeDiscovery
	dcfg.Builder = discovery.BuilderFunc(c.build)
	dcfg.Watch = c.watch
	ds := discovery.New(dcfg)
	c.discoverySrv.Store(ds)
	discoveryv1.RegisterDiscoveryServer(gs, ds)
	registrationv1.RegisterRegistrationServiceServer(gs, &registration.Server{Tokens: c.onboarding, DevInsecure: c.cfg.DevInsecure, Cell: c.cfg.Cell, TrustDomain: c.cfg.TrustDomain, ControllerAddresses: c.controllerAddresses, AuthorizeWrite: c.requireLeader, CellLabelKey: c.cfg.CellLabelKey})
	endpointv1.RegisterEndpointRegistryServer(gs, &endpoint.Server{Manager: c.endpoints, AuthorizeSession: func(ctx context.Context, id string) (endpoint.SessionInfo, error) {
		session, err := c.authorize(ctx, id, "")
		return endpoint.SessionInfo{Identity: session.Identity, Cell: session.Cell, Labels: session.Labels}, err
	}})
	telemetryv1.RegisterTelemetryServiceServer(gs, &telemetry.Server{
		Store: c.resources,
		AuthorizeSession: func(ctx context.Context, nodeID string) (model.Node, error) {
			return c.sessionauth.AuthorizeReadSession(ctx, nodeID, "")
		},
	})
	quotav1.RegisterQuotaServiceServer(gs, &quota.Server{
		Manager:         c.quotas,
		AuthorizeLeader: c.requireLeader,
		AuthorizeSession: func(ctx context.Context, nodeID string) (model.Node, error) {
			return c.sessionauth.AuthorizeReadSession(ctx, nodeID, "")
		},
	})
	for _, register := range c.cfg.grpcRegistrars {
		register(gs)
	}
}

// Serve runs a standalone controller until cancellation. Embedded products use
// RegisterServices to attach its RPC services to their own server.
func (c *Controller) Serve(ctx context.Context, listener net.Listener) error {
	if listener == nil {
		return errors.New("controller: listener required")
	}
	c.addressesMu.Lock()
	if len(c.cfg.ControllerAddrs) == 0 {
		addr := listener.Addr().String()
		if addrPort, err := netip.ParseAddrPort(addr); err == nil && (addrPort.Addr().IsUnspecified() || addrPort.Addr().IsMulticast()) {
			c.addressesMu.Unlock()
			return errors.New("controller: wildcard listener requires explicit ControllerAddrs")
		}
		c.cfg.ControllerAddrs = []string{addr}
	}
	c.addressesMu.Unlock()
	if err := storeschema.EnsureOrMigrate(ctx, c.cfg.Objects, c.viewer); err != nil {
		return err
	}
	opts := []grpc.ServerOption{grpc.MaxConcurrentStreams(128)}
	if !c.cfg.DevInsecure {
		cfg, err := spiffe.ServerTLSConfig(ctx, c.cfg.Identity, c.cfg.TrustDomain, false)
		if err != nil {
			return err
		}
		opts = append(opts, grpc.Creds(credentials.NewTLS(cfg)))
	}
	if c.ownsElection {
		c.elector.SetAdvertise(c.controllerAddresses()[0])
		if _, err := c.elector.TryAcquire(ctx); err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			slog.Warn("controller: initial lease acquisition failed; starting as standby", "error", err)
		}
	}
	gs := grpc.NewServer(opts...)
	c.RegisterServices(gs)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 2)
	go func() { done <- gs.Serve(listener) }()
	go func() { done <- c.Run(ctx) }()
	var err error
	completed := 0
	select {
	case err = <-done:
		completed++
	case <-ctx.Done():
		err = ctx.Err()
	}
	cancel()
	stopServerBounded(gs, gracefulStopTimeout)
	for completed < 2 {
		<-done
		completed++
	}
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

func stopServerBounded(gs *grpc.Server, timeout time.Duration) {
	stopped := make(chan struct{})
	go func() {
		gs.GracefulStop()
		close(stopped)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-stopped:
	case <-timer.C:
		gs.Stop()
		<-stopped
	}
}

func (c *Controller) controllerAddresses() []string {
	c.addressesMu.RLock()
	defer c.addressesMu.RUnlock()
	return slices.Clone(c.cfg.ControllerAddrs)
}

// Run owns expiry reconciliation and, unless injected, lease renewal. Each
// write still checks the current fence, including after a leader handoff.
func (c *Controller) Run(ctx context.Context) error {
	if err := storeschema.EnsureOrMigrate(ctx, c.cfg.Objects, c.viewer); err != nil {
		return err
	}
	indexCtx, stopIndex := context.WithCancel(ctx)
	indexDone := make(chan error, 1)
	go func() { indexDone <- c.index.Run(indexCtx) }()
	defer func() { stopIndex(); <-indexDone }()
	stopHC := c.hostconfigs.Bind(ctx)
	defer stopHC()
	if c.ownsElection {
		if !c.Active() {
			if _, err := c.elector.TryAcquire(ctx); err != nil {
				if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return err
				}
				slog.Warn("controller: lease acquisition failed", "error", err)
			}
		}
		electionCtx, stopElection := context.WithCancel(ctx)
		electionDone := make(chan struct{})
		go func() {
			defer close(electionDone)
			c.runElection(electionCtx)
		}()
		defer func() {
			stopElection()
			<-electionDone
			releaseCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = c.elector.Release(releaseCtx)
		}()
	}
	wasActive := c.Active()
	if wasActive && c.quotas != nil {
		if err := c.quotas.LoadFromStore(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("controller: initial quota load failed", "error", err)
		}
	}
	defer func() {
		if c.quotas != nil && (c.Active() || wasActive) {
			flushCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if err := c.quotas.FlushCheckpoints(flushCtx, true); err != nil {
				slog.Warn("controller: final quota checkpoint flush failed", "error", err)
			}
		}
	}()
	tick := time.NewTicker(c.cfg.ReconcileInterval)
	defer tick.Stop()
	reconcileBackoff := backoff.Jittered{Base: min(c.cfg.ReconcileInterval, 30*time.Second), Max: 30 * time.Second}
	var retryAt time.Time
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
		now := time.Now()
		if c.resources != nil {
			c.resources.Prune(now)
		}
		active := c.Active()
		if active && !wasActive && c.quotas != nil {
			if err := c.quotas.LoadFromStore(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("controller: quota load on leader activation failed", "error", err)
			}
		}
		wasActive = active
		if !active {
			continue
		}
		if c.quotas != nil {
			c.quotas.PruneExpiredLeases(now)
			if err := c.quotas.FlushCheckpoints(ctx, false); err != nil && ctx.Err() == nil {
				slog.Warn("controller: quota checkpoint flush failed", "error", err)
			}
		}
		if now.Before(retryAt) {
			continue
		}
		if err := c.reconcile(ctx); err != nil {
			delay := reconcileBackoff.Next()
			slog.Warn("controller: reconciliation failed", "error", err, "retry_after", delay)
			retryAt = time.Now().Add(delay)
			continue
		}
		reconcileBackoff.Reset()
		retryAt = time.Time{}
	}
}

func (c *Controller) runElection(ctx context.Context) {
	period := max(c.cfg.LeaseTTL/3, time.Millisecond)
	tick := time.NewTicker(period)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		callCtx, cancel := context.WithTimeout(ctx, period)
		wasActive := c.Active()
		var err error
		if wasActive {
			_, err = c.elector.Renew(callCtx)
		} else {
			_, err = c.elector.TryAcquire(callCtx)
		}
		cancel()
		if err != nil {
			slog.Warn("controller: lease operation failed", "active", wasActive, "error", err)
		}
		if now := c.Active(); now != wasActive {
			slog.Info("controller: leadership changed", "active", now, "leader", c.elector.Lease().LeaderHint)
		}
	}
}
