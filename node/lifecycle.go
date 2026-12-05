package node

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	registrationv1 "github.com/fastabc/fastmesh/api/registration/v1"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/internal/node/control"
	"github.com/fastabc/fastmesh/internal/node/pipeline"
	"github.com/fastabc/fastmesh/internal/node/state"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
)

// Start waits for a verified usable plan, including an unexpired last-good
// plan. Controllers coordinate policy; they never relay application traffic.
func (n *Node) Start(ctx context.Context) (err error) {
	n.mu.Lock()
	if n.closed || n.starting || n.started {
		n.mu.Unlock()
		return errors.New("node: already started or closed")
	}
	st, openErr := state.Open(n.cfg.StateDir)
	if openErr != nil {
		n.mu.Unlock()
		return openErr
	}
	n.state = st
	n.pipeline = pipeline.NewPipeline(st, n.verifyStoredPlan, n.runtime.Publish)
	n.starting = true
	n.controlState = "connecting"
	n.ctx, n.cancel = context.WithCancel(ctx)
	n.mu.Unlock()
	launched := false
	renewLaunched := false
	defer func() {
		if !launched {
			close(n.runDone)
		}
		if !renewLaunched {
			close(n.renewDone)
		}
		close(n.initDone)
		if err != nil {
			_ = n.Close()
		}
	}()
	recipient, err := n.prepareSession()
	if err != nil {
		return err
	}
	if n.cfg.ControlOnly {
		n.mu.Lock()
		if n.closed {
			n.mu.Unlock()
			return net.ErrClosed
		}
		n.recipient = recipient
		n.starting = false
		n.started = true
		n.controlState = "connected"
		n.mu.Unlock()
		n.startHostConfigs(recipient)
		n.startHostResourceReporter(recipient)
		n.startQuotaClient(recipient)
		if n.autoRenewEnabled() {
			renewLaunched = true
			go n.runAutoRenew()
		}
		go func() { <-n.ctx.Done(); _ = n.Close() }()
		return nil
	}
	ready := make(chan struct{}, 1)
	cfg, err := n.newControlConfig(recipient, ready)
	if err != nil {
		return err
	}
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return net.ErrClosed
	}
	runDone := n.runDone
	n.recipient = recipient
	n.starting = false
	n.started = true
	n.controlStarted = true
	n.meshPlanActive = true
	n.meshPlanReady = ready
	startHealth := n.cfg.HealthCheck != nil && !n.healthStarted
	if startHealth {
		n.healthStarted = true
	}
	n.mu.Unlock()
	launched = true
	n.startHostConfigs(recipient)
	n.startHostResourceReporter(recipient)
	n.startQuotaClient(recipient)
	go n.runControl(cfg, runDone)
	if n.autoRenewEnabled() {
		renewLaunched = true
		go n.runAutoRenew()
	}
	if startHealth {
		go n.runHealthCheck(n.ctx)
	}
	go func() { <-n.ctx.Done(); _ = n.Close() }()
	return n.awaitUsablePlan(ctx, ready, runDone)
}

// Run synchronizes until cancellation or a terminal control-stream failure.
func (n *Node) Run(ctx context.Context) error {
	if err := n.Start(ctx); err != nil {
		return err
	}
	n.mu.Lock()
	controlStarted := n.controlStarted
	runDone := n.runDone
	n.mu.Unlock()
	if controlStarted {
		<-runDone
	} else {
		<-n.ctx.Done()
	}
	n.mu.Lock()
	err := n.runErr
	n.mu.Unlock()
	_ = n.Close()
	return err
}

// Close stops control work, drains traffic, and waits for apply before releasing
// owned state. DrainTimeout is not a deadline for this entire operation.
// The caller owns the identity Source.
func (n *Node) Close() error {
	n.closeOnce.Do(func() {
		n.flushQuotaOnClose()
		n.mu.Lock()
		n.closed = true
		waitStart, cancel, baseCancel := n.starting || n.started, n.cancel, n.baseCancel
		n.mu.Unlock()
		if baseCancel != nil {
			defer baseCancel()
		}
		if cancel != nil {
			cancel()
		}
		if waitStart {
			<-n.initDone
			n.mu.Lock()
			runDone := n.runDone
			n.mu.Unlock()
			<-runDone
			<-n.renewDone
			n.hcWG.Wait()
			n.hrWG.Wait()
			n.quotaWG.Wait()
		}
		n.mu.Lock()
		tunnels := make([]*Tunnel, 0, len(n.tunnels))
		for t := range n.tunnels {
			if t != nil {
				tunnels = append(tunnels, t)
			}
		}
		bindings := make([]*Listener, 0, len(n.bindings))
		for _, b := range n.bindings {
			if b != nil {
				bindings = append(bindings, b)
			}
		}
		n.mu.Unlock()
		ctx, stop := context.WithTimeout(context.Background(), n.cfg.DrainTimeout)
		defer stop()
		for _, t := range tunnels {
			_ = t.close(ctx)
		}
		for _, b := range bindings {
			_ = b.close(ctx)
		}
		if n.pipeline != nil {
			n.pipeline.Wait()
		}
		n.closeErr = n.runtime.Shutdown(ctx)
		if closer, ok := n.ownedTransport.(interface{ Close() error }); ok {
			_ = closer.Close()
		}
		for _, conn := range n.controllerConns() {
			_ = conn.Close()
		}
		if n.state != nil {
			n.closeErr = errors.Join(n.closeErr, n.state.Close())
		}
	})
	return n.closeErr
}

func (n *Node) openControllers(addrs []string, opts []grpc.DialOption) ([]*grpc.ClientConn, error) {
	conns := make([]*grpc.ClientConn, 0, len(addrs))
	for _, addr := range addrs {
		conn, err := grpc.NewClient(addr, opts...)
		if err != nil {
			for _, opened := range conns {
				_ = opened.Close()
			}
			return nil, err
		}
		conns = append(conns, conn)
	}
	return conns, nil
}
func (n *Node) register(ctx context.Context, workload spiffeid.ID, opts []grpc.DialOption) error {
	if n.cfg.RegistrationToken == "" {
		return errors.New("node: registration token required for first registration")
	}
	requestID, err := n.state.RegistrationRequestID(n.cfg.RegistrationToken, workload.String())
	if err != nil {
		return err
	}
	expectedTenant := n.cfg.Tenant
	var nodeID string
	for _, conn := range n.controllerConns() {
		callCtx, cancel := context.WithTimeout(ctx, n.cfg.ConnectTimeout)
		var registration *registrationv1.RegisterNodeResponse
		registration, err = registrationv1.NewRegistrationServiceClient(conn).RegisterNode(callCtx, &registrationv1.RegisterNodeRequest{
			RequestId:         requestID,
			RegistrationToken: n.cfg.RegistrationToken,
			NodeName:          workload.String(),
			Capabilities:      []string{model.PlanCapability},
			ExpectedTenant:    expectedTenant,
		})
		cancel()
		if err == nil {
			if registration.GetTenant() != expectedTenant {
				return fmt.Errorf("node: registration returned tenant %q, configured tenant is %q: %w",
					registration.GetTenant(), expectedTenant, ErrDenied)
			}
			nodeID = registration.NodeId
			var discovered []*grpc.ClientConn
			if len(registration.ControllerAddresses) > 0 {
				var dialErr error
				discovered, dialErr = n.openControllers(registration.ControllerAddresses, opts)
				if dialErr != nil {
					return dialErr
				}
			}
			var oldConns []*grpc.ClientConn
			n.mu.Lock()
			n.nodeID = nodeID
			if len(discovered) > 0 {
				oldConns = n.conns
				n.conns = discovered
				n.cfg.ControllerAddrs = append([]string(nil), registration.ControllerAddresses...)
			}
			n.mu.Unlock()
			for _, old := range oldConns {
				_ = old.Close()
			}
			break
		}
	}
	if err != nil {
		return err
	}
	if err = n.state.SaveNodeID(nodeID); err != nil {
		return err
	}
	return nil
}
func (n *Node) newControlConfig(recipient model.NodeIdentity, ready chan<- struct{}) (control.Config, error) {
	applier, err := control.NewPlanApplier(control.PlanApplierConfig{Recipient: recipient, Pipeline: n.pipeline, Verifier: n.verifier, HighWater: n.state.InputRevision})
	if err != nil {
		return control.Config{}, err
	}
	adsConfig := control.Config{ControlContact: func(addr string, err error) {
		n.mu.Lock()
		if err == nil {
			n.lastContact = time.Now()
			n.controlState = "connected"
		} else {
			n.controlState = "disconnected"
		}
		n.mu.Unlock()
		if n.runtime.Observer() != nil {
			n.runtime.Observer().ControlContact(addr, err)
		}
	}, TypeURL: model.PlanTypeURL, Receiver: applier, Node: func() *discoveryv1.Node {
		return &discoveryv1.Node{Id: recipient.NodeID, Capabilities: []string{model.PlanCapability}}
	}, DialOptions: n.dialOptions, AfterApply: func(_ context.Context, _ string, _ *discoveryv1.Node, err error) error {
		n.mu.Lock()
		n.lastApplyFailure = Reason(err)
		n.mu.Unlock()
		if err == nil {
			select {
			case ready <- struct{}{}:
			default:
			}
		}
		return err
	}}
	return adsConfig, nil
}
func (n *Node) runControl(cfg control.Config, runDone chan struct{}) {
	err := control.New(cfg).Run(n.ctx, n.controllerAddrs())
	n.mu.Lock()
	n.runErr = err
	if errors.Is(err, pipeline.ErrRecoveryRequired) {
		n.lastApplyFailure = Reason(err)
	}
	n.mu.Unlock()
	close(runDone)
	n.cancel()
}
func (n *Node) awaitUsablePlan(waitCtx context.Context, ready <-chan struct{}, runDone <-chan struct{}) error {
	for !dataplane.Fresh(n.runtime.CurrentPlan()) {
		select {
		case <-ready:
		case <-runDone:
			n.mu.Lock()
			err := n.runErr
			n.mu.Unlock()
			return err
		case <-waitCtx.Done():
			return waitCtx.Err()
		case <-n.ctx.Done():
			return n.ctx.Err()
		}
	}
	return nil
}

func (n *Node) prepareSession() (model.NodeIdentity, error) {
	svid, err := n.cfg.Identity.GetSVID(n.ctx)
	if err != nil {
		return model.NodeIdentity{}, err
	}
	workload := svid.ID
	if workload.IsZero() {
		return model.NodeIdentity{}, spiffe.ErrInvalidSVID
	}
	if err := n.ctx.Err(); err != nil {
		return model.NodeIdentity{}, err
	}
	identityCtx := n.ctx
	if n.x509Source != nil && n.x509Source.Context != nil {
		identityCtx = n.x509Source.Context
	}
	opts, err := n.dialOptions(identityCtx)
	if err != nil {
		return model.NodeIdentity{}, err
	}
	conns, err := n.openControllers(n.controllerAddrs(), opts)
	if err != nil {
		return model.NodeIdentity{}, err
	}
	n.mu.Lock()
	n.conns = conns
	n.mu.Unlock()
	loadedID, loadErr := n.state.LoadNodeID()
	if errors.Is(loadErr, state.ErrNotFound) {
		if err = n.register(n.ctx, workload, opts); err != nil {
			return model.NodeIdentity{}, err
		}
		loadedID = n.currentNodeID()
	} else if loadErr != nil {
		return model.NodeIdentity{}, loadErr
	} else {
		n.mu.Lock()
		n.nodeID = loadedID
		n.mu.Unlock()
	}
	recipient := model.NodeIdentity{Tenant: n.cfg.Tenant, NodeID: loadedID, WorkloadID: workload}
	n.runtime.SetRecipient(recipient)
	if _, err := n.pipeline.Restore(n.ctx); err != nil {
		return model.NodeIdentity{}, err
	}

	return recipient, nil
}
