package dataplane

import (
	"context"
	"crypto/tls"
	"math/rand/v2"
	"net"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node/breaker"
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
	r.mu.Lock()
	circuits := make(map[endpointKey]*breaker.Breaker, len(endpoints))
	for _, endpoint := range endpoints {
		key := keyOf(endpoint)
		circuit := r.circuits[key]
		if circuit == nil {
			circuit = breaker.New(breaker.Config{})
			r.circuits[key] = circuit
		}
		circuits[key] = circuit
	}
	r.mu.Unlock()
	fallback := needsDrainFallback(endpoints, circuits, now)
	candidates := make([]dialCandidate, 0, len(endpoints))
	for _, endpoint := range endpoints {
		circuit := circuits[keyOf(endpoint)]
		if !endpoint.Serving || !now.Before(endpoint.LeaseExpiresAt) {
			continue
		}
		if !circuit.CanAttempt() {
			last = breaker.ErrOpen
			continue
		}
		if !endpoint.Terminating || fallback {
			candidates = append(candidates, dialCandidate{endpoint, circuit})
		}
	}
	if len(candidates) > 0 {
		start := rand.IntN(len(candidates))
		candidates = append(candidates[start:], candidates[:start]...)
	}
	for i := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		choice := r.selectCandidate(candidates[i:])
		candidates[i], candidates[i+choice] = candidates[i+choice], candidates[i]
		candidate := candidates[i]
		endpoint, circuit := candidate.Endpoint, candidate.Circuit
		if !time.Now().Before(endpoint.LeaseExpiresAt) || !endpoint.Serving {
			continue
		}
		probe, err := circuit.AllowWithProbe()
		if err != nil {
			last = err
			continue
		}
		native := r.x509Source
		cfg := tlsconfig.MTLSClientConfig(native, native, tlsconfig.AuthorizeID(endpoint.Owner))
		attemptTimeout := r.timeout
		if deadline, ok := ctx.Deadline(); ok {
			attemptTimeout = min(attemptTimeout, time.Until(deadline)/time.Duration(len(candidates)-i))
		}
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
			circuit.OnFailure()
			if probe || circuit.State() == breaker.StateOpen {
				r.notifyAvailability()
			}
			last = err
			continue
		}
		circuit.OnSuccess()
		if probe {
			r.notifyAvailability()
		}
		tracked := &Conn{conn: conn, runtime: r, ref: ref, peer: endpoint.Owner, outbound: true, drainFallback: fallback, endpoint: endpoint, ready: true}
		if err := r.admit(tracked); err != nil {
			_ = conn.Close()
			return nil, err
		}
		return tracked, nil
	}
	return nil, last
}
