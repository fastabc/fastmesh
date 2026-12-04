package dataplane

import (
	"context"
	"crypto/tls"
	"math/rand/v2"
	"net"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/internal/node/breaker"
	"github.com/spiffe/go-spiffe/v2/spiffetls/tlsconfig"
)

func (r *Runtime) Dial(ctx context.Context, ref model.ServiceRef) (net.Conn, error) {
	return r.DialPlan(ctx, ref, r.CurrentPlan())
}

func (r *Runtime) DialPlan(ctx context.Context, ref model.ServiceRef, p *model.Plan) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !Fresh(p) {
		return nil, model.ErrPlanUnavailable
	}
	out := r.outbound(p, ref)
	if out == nil {
		return nil, model.ErrServiceUnavailable
	}
	endpoints := out.Endpoints
	now := time.Now()
	var last error = model.ErrNoEndpoints
	hasOutlier := out.Traffic != nil && out.Traffic.OutlierDetection != nil
	cfg := breakerConfigFor(out)
	maxPct := maxEjectionPercentFor(out)
	hasCapCfg := maxPct > 0 && maxPct < 100
	r.mu.Lock()
	if r.outlierConfigured == nil {
		r.outlierConfigured = map[endpointKey]bool{}
	}
	circuits := make(map[endpointKey]*breaker.Breaker, len(endpoints))
	for _, endpoint := range endpoints {
		key := keyOf(endpoint)
		circuit := r.circuits[key]
		if circuit == nil {
			circuit = breaker.New(cfg)
			r.circuits[key] = circuit
		} else if hasOutlier {
			circuit.ConfigureWithCap(cfg, !hasCapCfg)
		} else if r.outlierConfigured[key] {
			circuit.ConfigureWithCap(breaker.Config{}, true)
		}
		if hasOutlier {
			r.outlierConfigured[key] = true
		} else {
			delete(r.outlierConfigured, key)
		}
		circuits[key] = circuit
	}
	r.mu.Unlock()
	ejectedCount, maxEjected, hasCap := ejectionStats(endpoints, circuits, now, maxPct)
	panicBypass := hasCap && ejectedCount > maxEjected
	fallback := !panicBypass && needsDrainFallback(endpoints, circuits, now)
	candidates := make([]dialCandidate, 0, len(endpoints))
	for _, endpoint := range endpoints {
		circuit := circuits[keyOf(endpoint)]
		if !endpoint.Serving || !now.Before(endpoint.LeaseExpiresAt) {
			continue
		}
		if !circuit.CanAttempt() && !panicBypass {
			last = breaker.ErrOpen
			continue
		}
		if !endpoint.Terminating || fallback {
			candidates = append(candidates, dialCandidate{endpoint, circuit})
		}
	}
	tiers := orderCandidateTiers(candidates, p.Cell, out.Traffic)
	remaining := len(candidates)
	baseTimeout := r.timeout
	if out.Traffic != nil && out.Traffic.Timeout != nil && out.Traffic.Timeout.Connect > 0 {
		baseTimeout = out.Traffic.Timeout.Connect
	}
	for _, tier := range tiers {
		if len(tier) > 0 {
			start := rand.IntN(len(tier))
			tier = append(tier[start:], tier[:start]...)
		}
		for i := range tier {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			choice := r.selectCandidate(tier[i:])
			tier[i], tier[i+choice] = tier[i+choice], tier[i]
			candidate := tier[i]
			endpoint, circuit := candidate.Endpoint, candidate.Circuit
			if !time.Now().Before(endpoint.LeaseExpiresAt) || !endpoint.Serving {
				remaining--
				continue
			}
			probe, err := circuit.AllowWithProbe()
			if err != nil && !panicBypass {
				last = err
				remaining--
				continue
			}
			native := r.x509Source
			cfg := tlsconfig.MTLSClientConfig(native, native, tlsconfig.AuthorizeID(endpoint.Owner))
			attemptTimeout := baseTimeout
			if deadline, ok := ctx.Deadline(); ok {
				attemptTimeout = min(attemptTimeout, time.Until(deadline)/time.Duration(max(remaining, 1)))
			}
			remaining--
			dialCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
			conn, err := (&tls.Dialer{NetDialer: &net.Dialer{}, Config: cfg}).DialContext(dialCtx, "tcp", endpoint.Address.String())
			cancel()
			if err != nil {
				if canceled := ctx.Err(); canceled != nil {
					if probe {
						circuit.CancelProbe()
						r.notifyAvailability()
					}
					return nil, canceled
				}
				if observer := r.Observer(); observer != nil {
					observer.DialFailed(ref, endpoint.Address, err)
				}
				changed := r.recordFailure(endpoints, circuit, time.Now(), maxPct)
				if probe || changed {
					r.notifyAvailability()
				}
				last = err
				continue
			}
			circuit.OnSuccess()
			if probe {
				r.notifyAvailability()
			}
			tracked := &Conn{conn: conn, runtime: r, ref: ref, peer: endpoint.Owner, outbound: true, endpoint: endpoint, ready: true}
			if err := r.admit(tracked); err != nil {
				_ = conn.Close()
				return nil, err
			}
			return tracked, nil
		}
	}
	return nil, last
}
