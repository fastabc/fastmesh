package node

import (
	"context"
	"errors"
	"net"
)

// WithControlOnly configures the Node to register, maintain its controller
// mTLS connection pool (ControlConn / InvokeControl / NewControlStream), and
// run SVID auto-renewal without binding a mesh listener or subscribing to the
// fastmesh.plan.v1 data-plane discovery stream.
//
// A Control-Only Node can be promoted to a full mesh data-plane Node at runtime
// by calling EnableMeshPlan.
func WithControlOnly() Option {
	return func(c *Config) error {
		c.ControlOnly = true
		return nil
	}
}

// EnableMeshPlan promotes a Control-Only Node to a full Mesh data-plane Node at
// runtime, reusing the existing node registration and controller gRPC
// connections. It is safe for concurrent calls and idempotent.
func (n *Node) EnableMeshPlan(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return net.ErrClosed
	}
	if !n.started {
		n.mu.Unlock()
		return errors.New("node: not started")
	}
	if n.meshPlanActive {
		ready, runDone := n.meshPlanReady, n.runDone
		n.mu.Unlock()
		return n.awaitUsablePlan(ctx, ready, runDone)
	}
	if err := validateListenConfig(&n.cfg); err != nil {
		n.mu.Unlock()
		return err
	}
	recipient := n.recipient
	ready := make(chan struct{}, 1)
	cfg, err := n.newControlConfig(recipient, ready)
	if err != nil {
		n.mu.Unlock()
		return err
	}
	runDone := make(chan struct{})
	n.meshPlanActive = true
	n.meshPlanReady = ready
	n.controlStarted = true
	n.runDone = runDone
	startHealth := n.cfg.HealthCheck != nil && !n.healthStarted
	if startHealth {
		n.healthStarted = true
	}
	n.mu.Unlock()

	go n.runControl(cfg, runDone)
	if startHealth {
		go n.runHealthCheck(n.ctx)
	}
	return n.awaitUsablePlan(ctx, ready, runDone)
}
