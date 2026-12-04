package node

import (
	"context"
	"crypto/x509"
	"errors"
	"math/rand/v2"
	"time"
)

const (
	defaultRenewBeforeFraction = 1.0 / 3.0
	defaultRenewMinInterval    = time.Second
	defaultRenewRetryBackoff   = 5 * time.Second
	maxRenewRetryBackoff       = 5 * time.Minute
)

// AutoRenewConfig configures background SVID renewal for managed-enrollment
// nodes. Zero values use safe defaults (renew when <= 1/3 of SVID lifetime
// remains, 1s minimum interval, 5s base retry backoff).
type AutoRenewConfig struct {
	// URL is the controller's HTTPS enrollment endpoint. In OpenEnrolled it
	// defaults to EnrollmentOptions.URL when empty.
	URL string
	// ServerRoots overrides the system trust store for the HTTPS endpoint.
	ServerRoots *x509.CertPool
	// AllowBundleReplacement permits renewal responses whose trust bundle has
	// no overlap with the previous bundle.
	AllowBundleReplacement bool
	// Disabled turns off background renewal even when OpenEnrolled receives a
	// non-empty enrollment URL.
	Disabled bool
	// RenewBeforeFraction triggers renewal when the remaining SVID lifetime
	// drops to this fraction of the total lifetime. Must be in (0, 0.9); zero
	// selects 1/3.
	RenewBeforeFraction float64
	// MinInterval bounds the minimum delay between consecutive renewal attempts.
	// Zero selects 1s.
	MinInterval time.Duration
	// RetryBackoff is the initial backoff after a failed renewal attempt.
	// Zero selects 5s.
	RetryBackoff time.Duration
	// OnRenew is invoked after each renewal attempt (nil on success, non-nil
	// on error). Implementations must return promptly.
	OnRenew func(error)
}

// WithAutoRenew configures background enrollment renewal for a Node.
func WithAutoRenew(cfg AutoRenewConfig) Option {
	return func(c *Config) error {
		if cfg.RenewBeforeFraction < 0 || cfg.RenewBeforeFraction >= 0.9 {
			return errors.New("node: auto-renew fraction must be in (0, 0.9)")
		}
		if cfg.MinInterval < 0 || cfg.RetryBackoff < 0 {
			return errors.New("node: auto-renew durations must be nonnegative")
		}
		cp := cfg
		c.AutoRenew = &cp
		return nil
	}
}

// OpenEnrolled enrolls (or reopens an already-enrolled StateDir), applies opts,
// and starts a Node in a single call. When enrollOpts.URL is non-empty and
// WithAutoRenew is not explicitly disabled, background SVID renewal is enabled
// automatically using enrollOpts.URL and enrollOpts.ServerRoots.
func OpenEnrolled(ctx context.Context, enrollOpts EnrollmentOptions, opts ...Option) (*Node, error) {
	cfg, err := Enroll(ctx, enrollOpts)
	if err != nil {
		return nil, err
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&cfg); err != nil {
			return nil, err
		}
	}
	if cfg.AutoRenew == nil && enrollOpts.URL != "" {
		cfg.AutoRenew = &AutoRenewConfig{
			URL:                    enrollOpts.URL,
			ServerRoots:            enrollOpts.ServerRoots,
			AllowBundleReplacement: enrollOpts.AllowBundleReplacement,
		}
	} else if cfg.AutoRenew != nil && !cfg.AutoRenew.Disabled {
		if cfg.AutoRenew.URL == "" {
			cfg.AutoRenew.URL = enrollOpts.URL
		}
		if cfg.AutoRenew.ServerRoots == nil {
			cfg.AutoRenew.ServerRoots = enrollOpts.ServerRoots
		}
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

func (n *Node) autoRenewEnabled() bool {
	return n.cfg.AutoRenew != nil && !n.cfg.AutoRenew.Disabled && n.cfg.AutoRenew.URL != ""
}

func (n *Node) runAutoRenew() {
	defer close(n.renewDone)
	cfg := *n.cfg.AutoRenew
	fraction := cfg.RenewBeforeFraction
	if fraction <= 0 {
		fraction = defaultRenewBeforeFraction
	}
	minInterval := cfg.MinInterval
	if minInterval <= 0 {
		minInterval = defaultRenewMinInterval
	}
	baseBackoff := cfg.RetryBackoff
	if baseBackoff <= 0 {
		baseBackoff = defaultRenewRetryBackoff
	}

	renewOpts := EnrollmentOptions{
		URL:                    cfg.URL,
		StateDir:               n.cfg.StateDir,
		ServerRoots:            cfg.ServerRoots,
		AllowBundleReplacement: cfg.AllowBundleReplacement,
	}

	failures := 0
	for {
		delay := n.nextRenewDelay(fraction, minInterval, baseBackoff, failures)
		timer := time.NewTimer(delay)
		select {
		case <-n.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if n.ctx.Err() != nil {
			return
		}
		err := RenewEnrollment(n.ctx, renewOpts)
		if n.ctx.Err() != nil {
			return
		}
		if cfg.OnRenew != nil {
			cfg.OnRenew(err)
		}
		if err != nil {
			failures++
			continue
		}
		failures = 0
	}
}

func (n *Node) nextRenewDelay(fraction float64, minInterval, baseBackoff time.Duration, failures int) time.Duration {
	if failures > 0 {
		delay := baseBackoff
		for i := 1; i < failures; i++ {
			if delay >= maxRenewRetryBackoff/2 {
				delay = maxRenewRetryBackoff
				break
			}
			delay *= 2
		}
		if delay > maxRenewRetryBackoff {
			delay = maxRenewRetryBackoff
		}
		if svid, err := n.cfg.Identity.GetSVID(n.ctx); err == nil {
			if rem := time.Until(svid.NotAfter) / 2; rem > 0 && rem < delay {
				delay = rem
			}
		}
		if delay < minInterval {
			delay = minInterval
		}
		if delay > 1 {
			half := delay / 2
			delay = half + time.Duration(rand.Int64N(int64(delay-half)+1))
		}
		return delay
	}
	svid, err := n.cfg.Identity.GetSVID(n.ctx)
	if err != nil {
		return minInterval
	}
	lifetime := svid.NotAfter.Sub(svid.NotBefore)
	if lifetime <= 0 {
		return minInterval
	}
	renewWindow := time.Duration(float64(lifetime) * fraction)
	renewAt := svid.NotAfter.Add(-renewWindow)
	delay := time.Until(renewAt)
	if delay < minInterval {
		return minInterval
	}
	return delay
}
