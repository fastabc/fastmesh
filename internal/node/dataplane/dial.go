package dataplane

import (
	"context"
	"crypto/tls"
	"math/rand/v2"
	"net"
	"net/netip"
	"time"

	"github.com/fastabc/fastmesh/internal/node/breaker"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffetls/tlsconfig"
)

func (r *Runtime) Dial(ctx context.Context, ref model.ServiceRef) (net.Conn, error) {
	return r.DialPlan(ctx, ref, r.CurrentPlan())
}

// DialFiltered dials an endpoint of ref from the current plan that satisfies
// match (used for header-based canary/lane routing).
func (r *Runtime) DialFiltered(ctx context.Context, ref model.ServiceRef, match func(model.Endpoint) bool) (net.Conn, error) {
	return r.dialPlanFiltered(ctx, ref, r.CurrentPlan(), match)
}

func (r *Runtime) DialPlan(ctx context.Context, ref model.ServiceRef, p *model.Plan) (net.Conn, error) {
	return r.dialPlanFiltered(ctx, ref, p, nil)
}

func (r *Runtime) dialPlanFiltered(ctx context.Context, ref model.ServiceRef, p *model.Plan, match func(model.Endpoint) bool) (net.Conn, error) {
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
		if match != nil && !match(endpoint) {
			continue
		}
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
	dialStarted := time.Now()
	attempts := 0
	ejected := false
	var slowStart *model.SlowStartPolicy
	if out.Traffic != nil {
		slowStart = out.Traffic.SlowStart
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
			choice := r.selectCandidateWithSlowStart(tier[i:], slowStart, time.Now())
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
			attempts++
			native := r.x509Source
			cfg := tlsconfig.MTLSClientConfig(native, native, tlsconfig.AuthorizeID(endpoint.Owner))
			attemptTimeout := baseTimeout
			if deadline, ok := ctx.Deadline(); ok {
				attemptTimeout = min(attemptTimeout, time.Until(deadline)/time.Duration(max(remaining, 1)))
			}
			remaining--
			dialCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
			conn, viaRelay, err := r.dialEndpointMTLS(dialCtx, p.Cell, endpoint, cfg, attemptTimeout)
			cancel()
			if err != nil {
				if canceled := ctx.Err(); canceled != nil {
					if probe {
						circuit.CancelProbe()
						r.notifyAvailability()
					}
					if out.Port.Protocol == model.ProtocolTCP {
						r.RecordTraffic(ctx, TrafficEvent{
							Direction:  model.DirectionOutbound,
							Protocol:   model.ProtocolTCP,
							Service:    ref,
							EndpointID: endpoint.InstanceID,
							Attempts:   attempts,
							Duration:   time.Since(dialStarted),
							Err:        canceled,
							Ejected:    ejected,
							ViaRelay:   viaRelay,
						})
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
				if changed {
					ejected = true
				}
				last = err
				continue
			}
			circuit.OnSuccess()
			if probe {
				r.notifyAvailability()
			}
			tracked := &Conn{conn: conn, runtime: r, ref: ref, peer: endpoint.Owner, outbound: true, viaRelay: viaRelay, endpoint: endpoint, ready: true}
			if err := r.admit(tracked); err != nil {
				_ = conn.Close()
				if out.Port.Protocol == model.ProtocolTCP {
					r.RecordTraffic(ctx, TrafficEvent{
						Direction:  model.DirectionOutbound,
						Protocol:   model.ProtocolTCP,
						Service:    ref,
						EndpointID: endpoint.InstanceID,
						Attempts:   attempts,
						Duration:   time.Since(dialStarted),
						Err:        err,
						Ejected:    ejected,
						ViaRelay:   viaRelay,
					})
				}
				return nil, err
			}
			if out.Port.Protocol == model.ProtocolTCP {
				r.RecordTraffic(ctx, TrafficEvent{
					Direction:  model.DirectionOutbound,
					Protocol:   model.ProtocolTCP,
					Service:    ref,
					EndpointID: endpoint.InstanceID,
					Attempts:   attempts,
					Duration:   time.Since(dialStarted),
					Ejected:    ejected,
					ViaRelay:   viaRelay,
				})
			}
			return tracked, nil
		}
	}
	if out.Port.Protocol == model.ProtocolTCP {
		r.RecordTraffic(ctx, TrafficEvent{
			Direction: model.DirectionOutbound,
			Protocol:  model.ProtocolTCP,
			Service:   ref,
			Attempts:  attempts,
			Duration:  time.Since(dialStarted),
			Err:       last,
			Ejected:   ejected,
		})
	}
	return nil, last
}

// DialEndpoint dials a specific authorized endpoint address from the current
// fresh signed plan while enforcing SPIFFE mTLS owner verification, smart
// direct/relay path selection, outlier circuit breaking, and connection admission.
func (r *Runtime) DialEndpoint(ctx context.Context, ref model.ServiceRef, addr netip.AddrPort) (net.Conn, error) {
	return r.dialSpecificEndpoint(ctx, ref, func(e model.Endpoint) bool {
		return e.Address == addr
	})
}

// DialInstance dials a specific authorized endpoint instance (including
// relay-only endpoints without a direct IP) from the current fresh signed plan
// via the smart direct/relay dialer.
func (r *Runtime) DialInstance(ctx context.Context, ref model.ServiceRef, instanceID string) (net.Conn, error) {
	return r.dialSpecificEndpoint(ctx, ref, func(e model.Endpoint) bool {
		return e.InstanceID == instanceID
	})
}

func (r *Runtime) dialSpecificEndpoint(ctx context.Context, ref model.ServiceRef, match func(model.Endpoint) bool) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p := r.CurrentPlan()
	if !Fresh(p) {
		return nil, model.ErrPlanUnavailable
	}
	out := r.outbound(p, ref)
	if out == nil {
		return nil, model.ErrServiceUnavailable
	}
	now := time.Now()
	var endpoint model.Endpoint
	found := false
	for _, e := range out.Endpoints {
		if match(e) && e.Serving && now.Before(e.LeaseExpiresAt) {
			endpoint = e
			found = true
			break
		}
	}
	if !found {
		return nil, model.ErrNoEndpoints
	}
	hasOutlier := out.Traffic != nil && out.Traffic.OutlierDetection != nil
	cfg := breakerConfigFor(out)
	maxPct := maxEjectionPercentFor(out)
	hasCapCfg := maxPct > 0 && maxPct < 100
	r.mu.Lock()
	if r.outlierConfigured == nil {
		r.outlierConfigured = map[endpointKey]bool{}
	}
	circuits := make(map[endpointKey]*breaker.Breaker, len(out.Endpoints))
	for _, e := range out.Endpoints {
		key := keyOf(e)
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

	ejectedCount, maxEjected, hasCap := ejectionStats(out.Endpoints, circuits, now, maxPct)
	panicBypass := hasCap && ejectedCount > maxEjected
	circuit := circuits[keyOf(endpoint)]
	probe, err := circuit.AllowWithProbe()
	if err != nil && !panicBypass {
		return nil, err
	}
	baseTimeout := r.timeout
	if out.Traffic != nil && out.Traffic.Timeout != nil && out.Traffic.Timeout.Connect > 0 {
		baseTimeout = out.Traffic.Timeout.Connect
	}
	attemptTimeout := baseTimeout
	if deadline, ok := ctx.Deadline(); ok {
		attemptTimeout = min(attemptTimeout, time.Until(deadline))
	}
	native := r.x509Source
	tlsCfg := tlsconfig.MTLSClientConfig(native, native, tlsconfig.AuthorizeID(endpoint.Owner))
	dialCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
	conn, viaRelay, err := r.dialEndpointMTLS(dialCtx, p.Cell, endpoint, tlsCfg, attemptTimeout)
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
		changed := r.recordFailure(out.Endpoints, circuit, time.Now(), maxPct)
		if probe || changed {
			r.notifyAvailability()
		}
		return nil, err
	}
	circuit.OnSuccess()
	if probe {
		r.notifyAvailability()
	}
	tracked := &Conn{conn: conn, runtime: r, ref: ref, peer: endpoint.Owner, outbound: true, viaRelay: viaRelay, endpoint: endpoint, ready: true}
	if err := r.admit(tracked); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return tracked, nil
}

func (r *Runtime) dialMTLS(ctx context.Context, addr string, tlsCfg *tls.Config) (net.Conn, error) {
	raw, err := r.underlay().DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	tlsConn := tls.Client(raw, tlsCfg)
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		_ = raw.Close()
		return nil, err
	}
	return tlsConn, nil
}
