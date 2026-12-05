package node

import (
	"context"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
)

// EnrolledIdentity encapsulates a managed-enrollment SPIFFE identity source
// together with its background auto-renewal loop, without requiring a full
// Mesh Node to be started. It implements spiffe.Source.
type EnrolledIdentity struct {
	source               spiffe.Source
	controllerAddrs      []string
	allowedControllerIDs []string
	tenant               string
	trustDomain          string
	stateDir             string

	ctx       context.Context
	cancel    context.CancelFunc
	done      chan struct{}
	closeOnce sync.Once
}

var _ spiffe.Source = (*EnrolledIdentity)(nil)

// OpenEnrolledIdentity enrolls (or reopens an enrolled StateDir) and starts
// background SVID renewal using the same exponential backoff, jitter, and
// 1/3-lifetime renewal window as OpenEnrolled.
func OpenEnrolledIdentity(ctx context.Context, enrollOpts EnrollmentOptions, renewCfg AutoRenewConfig) (*EnrolledIdentity, error) {
	cfg, err := Enroll(ctx, enrollOpts)
	if err != nil {
		return nil, err
	}
	if renewCfg.URL == "" {
		renewCfg.URL = enrollOpts.URL
	}
	if renewCfg.ServerRoots == nil {
		renewCfg.ServerRoots = enrollOpts.ServerRoots
	}
	if !renewCfg.AllowBundleReplacement {
		renewCfg.AllowBundleReplacement = enrollOpts.AllowBundleReplacement
	}

	runCtx, cancel := context.WithCancel(context.Background())
	e := &EnrolledIdentity{
		source:               cfg.Identity,
		controllerAddrs:      slices.Clone(cfg.ControllerAddrs),
		allowedControllerIDs: slices.Clone(cfg.AllowedControllerIDs),
		tenant:               cfg.Tenant,
		trustDomain:          cfg.TrustDomain,
		stateDir:             cfg.StateDir,
		ctx:                  runCtx,
		cancel:               cancel,
		done:                 make(chan struct{}),
	}

	if !renewCfg.Disabled && renewCfg.URL != "" {
		go e.runAutoRenew(renewCfg)
	} else {
		close(e.done)
	}
	return e, nil
}

// GetSVID returns the current X.509 SVID and trust bundle.
func (e *EnrolledIdentity) GetSVID(ctx context.Context) (spiffe.SVID, error) {
	return e.source.GetSVID(ctx)
}

// ControllerAddrs returns a copy of the enrolled controller addresses.
func (e *EnrolledIdentity) ControllerAddrs() []string {
	return slices.Clone(e.controllerAddrs)
}

// AllowedControllerIDs returns a copy of the allowed controller SPIFFE IDs.
func (e *EnrolledIdentity) AllowedControllerIDs() []string {
	return slices.Clone(e.allowedControllerIDs)
}

// Tenant returns the enrolled tenant name.
func (e *EnrolledIdentity) Tenant() string { return e.tenant }

// TrustDomain returns the enrolled trust domain.
func (e *EnrolledIdentity) TrustDomain() string { return e.trustDomain }

// Close stops background SVID renewal and waits for the loop to exit.
func (e *EnrolledIdentity) Close() error {
	e.closeOnce.Do(func() {
		e.cancel()
		<-e.done
	})
	return nil
}

func (e *EnrolledIdentity) runAutoRenew(cfg AutoRenewConfig) {
	defer close(e.done)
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
		StateDir:               e.stateDir,
		ServerRoots:            cfg.ServerRoots,
		AllowBundleReplacement: cfg.AllowBundleReplacement,
	}

	failures := 0
	for {
		delay := nextAutoRenewDelay(e.ctx, e.source, fraction, minInterval, baseBackoff, failures)
		timer := time.NewTimer(delay)
		select {
		case <-e.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if e.ctx.Err() != nil {
			return
		}
		err := RenewEnrollment(e.ctx, renewOpts)
		if e.ctx.Err() != nil {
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

func nextAutoRenewDelay(ctx context.Context, src spiffe.Source, fraction float64, minInterval, baseBackoff time.Duration, failures int) time.Duration {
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
		if svid, err := src.GetSVID(ctx); err == nil {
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
	svid, err := src.GetSVID(ctx)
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
