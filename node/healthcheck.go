package node

import (
	"context"
	"errors"
	"time"
)

// WithHealthCheck configures an active local readiness probe for the Node.
// When fn returns a non-nil error, bound listeners transition to Serving=false
// (graceful drain); when fn succeeds again, Serving is restored to true.
func WithHealthCheck(fn func(context.Context) error, interval time.Duration) Option {
	return func(c *Config) error {
		if fn == nil {
			return errors.New("node: health check function required")
		}
		if interval <= 0 {
			interval = 5 * time.Second
		}
		c.HealthCheck = fn
		c.HealthCheckInterval = interval
		return nil
	}
}

func (n *Node) runHealthCheck(ctx context.Context) {
	fn := n.cfg.HealthCheck
	if fn == nil {
		return
	}
	interval := n.cfg.HealthCheckInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	healthy := true
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		probeCtx, cancel := context.WithTimeout(ctx, interval)
		err := fn(probeCtx)
		cancel()
		if ctx.Err() != nil {
			return
		}
		nextHealthy := err == nil
		if nextHealthy == healthy {
			continue
		}
		healthy = nextHealthy
		n.healthReady.Store(healthy)
		n.mu.Lock()
		listeners := make([]*Listener, 0, len(n.bindings))
		for _, b := range n.bindings {
			if b != nil {
				listeners = append(listeners, b)
			}
		}
		n.mu.Unlock()
		for _, b := range listeners {
			_ = b.SetServing(healthy)
		}
	}
}
