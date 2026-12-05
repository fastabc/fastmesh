package dataplane

import (
	"maps"
	"math/rand/v2"
	"net/netip"
	"sort"
	"time"

	"github.com/fastabc/fastmesh/internal/node/breaker"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

type dialCandidate struct {
	Endpoint model.Endpoint
	Circuit  *breaker.Breaker
}

// Select from two random candidates using admitted outbound connection counts.
func (r *Runtime) selectCandidate(candidates []dialCandidate) int {
	if len(candidates) < 2 {
		return 0
	}
	second := 1 + rand.IntN(len(candidates)-1)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.connections[keyOf(candidates[second].Endpoint)] < r.connections[keyOf(candidates[0].Endpoint)] {
		return second
	}
	return 0
}

// selectCandidateWithSlowStart applies linear slow-start weight ramping when
// ss is configured and any candidate is still within its warm-up window;
// otherwise it falls back to standard P2C active-connection selection.
func (r *Runtime) selectCandidateWithSlowStart(candidates []dialCandidate, ss *model.SlowStartPolicy, now time.Time) int {
	if len(candidates) < 2 {
		return 0
	}
	if ss == nil || ss.Window <= 0 {
		return r.selectCandidate(candidates)
	}
	r.mu.Lock()
	weights := make([]float64, len(candidates))
	var total float64
	inSlowStart := false
	minW := float64(ss.MinWeightPercent)
	if minW < 1 {
		minW = 1
	}
	for i, c := range candidates {
		w := 100.0
		if seen, ok := r.endpointFirstSeen[keyOf(c.Endpoint)]; ok {
			elapsed := now.Sub(seen)
			if elapsed < ss.Window {
				inSlowStart = true
				if elapsed < 0 {
					elapsed = 0
				}
				w = minW + (100.0-minW)*(float64(elapsed)/float64(ss.Window))
			}
		}
		weights[i] = w
		total += w
	}
	r.mu.Unlock()
	if !inSlowStart || total <= 0 {
		return r.selectCandidate(candidates)
	}
	pick := rand.Float64() * total
	var acc float64
	for i, w := range weights {
		acc += w
		if pick < acc {
			return i
		}
	}
	return len(candidates) - 1
}

// usable is the single availability predicate shared by Dial, admit and DialableCounts.
func usable(e model.Endpoint, circuit *breaker.Breaker, now time.Time) bool {
	return e.Serving && now.Before(e.LeaseExpiresAt) && (circuit == nil || circuit.CanAttempt())
}

// needsDrainFallback reports whether no non-terminating endpoint can be attempted.
func needsDrainFallback(endpoints []model.Endpoint, circuits map[endpointKey]*breaker.Breaker, now time.Time) bool {
	for _, e := range endpoints {
		if !e.Terminating && usable(e, circuits[keyOf(e)], now) {
			return false
		}
	}
	return true
}

type endpointKey struct {
	Service, Port, Instance string
	Owner                   spiffeid.ID
	Address                 netip.AddrPort
}

func keyOf(e model.Endpoint) endpointKey {
	return endpointKey{e.Service, e.Port, e.InstanceID, e.Owner, e.Address}
}

func (r *Runtime) Circuit(e model.Endpoint) *breaker.Breaker {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := keyOf(e)
	circuit := r.circuits[key]
	if circuit == nil {
		circuit = breaker.New(breaker.Config{})
		r.circuits[key] = circuit
	}
	return circuit
}

func breakerConfigFor(out *model.OutboundService) breaker.Config {
	if out == nil || out.Traffic == nil || out.Traffic.OutlierDetection == nil {
		return breaker.Config{}
	}
	od := out.Traffic.OutlierDetection
	return breaker.Config{
		FailureThreshold: od.ConsecutiveErrors,
		Cooldown:         od.BaseEjectionTime,
	}
}

func maxEjectionPercentFor(out *model.OutboundService) int {
	if out == nil || out.Traffic == nil || out.Traffic.OutlierDetection == nil {
		return 0
	}
	return out.Traffic.OutlierDetection.MaxEjectionPercent
}

func ejectionStats(endpoints []model.Endpoint, circuits map[endpointKey]*breaker.Breaker, now time.Time, maxPct int) (ejectedCount, maxEjected int, hasCap bool) {
	servingNonTerm := 0
	for _, e := range endpoints {
		if !e.Serving || e.Terminating || !now.Before(e.LeaseExpiresAt) {
			continue
		}
		servingNonTerm++
		if c := circuits[keyOf(e)]; c != nil && !c.CanAttempt() {
			ejectedCount++
		}
	}
	if maxPct > 0 && maxPct < 100 {
		return ejectedCount, (servingNonTerm * maxPct) / 100, true
	}
	return ejectedCount, 0, false
}

// recordFailure serializes ejection-cap evaluation and breaker transition
// under r.mu so concurrent failures across endpoints cannot exceed
// MaxEjectionPercent. It reports whether the breaker transitioned or is Open.
func (r *Runtime) recordFailure(endpoints []model.Endpoint, circuit *breaker.Breaker, now time.Time, maxPct int) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	allowOpen := true
	if maxPct > 0 && maxPct < 100 && circuit.State() != breaker.StateOpen {
		ejected, maxEjected, hasCap := ejectionStats(endpoints, r.circuits, now, maxPct)
		if hasCap {
			allowOpen = ejected < maxEjected
		}
	}
	prevState := circuit.State()
	circuit.OnFailureWithCap(allowOpen)
	newState := circuit.State()
	return prevState != newState || newState == breaker.StateOpen
}

// RecordEndpointResult feeds an L7 call outcome (HTTP or gRPC) into the
// endpoint's circuit breaker while respecting MaxEjectionPercent.
func (r *Runtime) RecordEndpointResult(ref model.ServiceRef, ep model.Endpoint, ok bool) {
	if ep.InstanceID == "" {
		return
	}
	now := time.Now()
	p := r.CurrentPlan()
	out := r.outbound(p, ref)
	key := keyOf(ep)

	r.mu.Lock()
	circuit := r.circuits[key]
	r.mu.Unlock()

	if circuit == nil {
		return
	}
	if ok {
		prevClosed := circuit.State() == breaker.StateClosed
		circuit.OnSuccess()
		if !prevClosed {
			r.notifyAvailability()
		}
		return
	}
	var endpoints []model.Endpoint
	maxPct := 0
	if out != nil {
		endpoints = out.Endpoints
		maxPct = maxEjectionPercentFor(out)
	}
	if r.recordFailure(endpoints, circuit, now, maxPct) {
		r.notifyAvailability()
	}
}

func matchesWeightedTarget(ep model.Endpoint, target model.WeightedTarget) bool {
	if !target.Owner.IsZero() && ep.Owner != target.Owner {
		return false
	}
	for k, v := range target.MatchLabels {
		if ep.Labels[k] != v {
			return false
		}
	}
	return true
}

func partitionByCell(group []dialCandidate, localCell string, ca *model.CellAffinityPolicy) [][]dialCandidate {
	if len(group) == 0 {
		return nil
	}
	if ca == nil || !ca.PreferLocalCell || localCell == "" {
		return [][]dialCandidate{group}
	}
	var local, remote []dialCandidate
	for _, c := range group {
		if c.Endpoint.Cell == localCell {
			local = append(local, c)
		} else {
			remote = append(remote, c)
		}
	}
	minHealthy := max(ca.FailoverMinHealthy, 1)
	if len(local) >= minHealthy {
		if len(remote) > 0 {
			return [][]dialCandidate{local, remote}
		}
		return [][]dialCandidate{local}
	}
	return [][]dialCandidate{group}
}

func orderCandidateTiers(candidates []dialCandidate, localCell string, traffic *model.TrafficConfig) [][]dialCandidate {
	if len(candidates) == 0 {
		return nil
	}
	var ca *model.CellAffinityPolicy
	if traffic != nil {
		ca = traffic.CellAffinity
	}
	if traffic == nil || len(traffic.Weights) == 0 {
		return partitionByCell(candidates, localCell, ca)
	}

	type weightedBucket struct {
		weight     uint64
		candidates []dialCandidate
	}
	buckets := make([]weightedBucket, len(traffic.Weights))
	for i, w := range traffic.Weights {
		buckets[i].weight = uint64(w.Weight)
	}
	var unmatched []dialCandidate
	for _, c := range candidates {
		assigned := false
		for i, w := range traffic.Weights {
			if matchesWeightedTarget(c.Endpoint, w) {
				buckets[i].candidates = append(buckets[i].candidates, c)
				assigned = true
				break
			}
		}
		if !assigned {
			unmatched = append(unmatched, c)
		}
	}

	active := make([]weightedBucket, 0, len(buckets))
	var totalWeight uint64
	for _, b := range buckets {
		if len(b.candidates) > 0 && b.weight > 0 {
			active = append(active, b)
			totalWeight += b.weight
		}
	}

	var tiers [][]dialCandidate
	for len(active) > 0 && totalWeight > 0 {
		pick := rand.Uint64N(totalWeight)
		idx := 0
		var acc uint64
		for i, b := range active {
			acc += b.weight
			if pick < acc {
				idx = i
				break
			}
		}
		chosen := active[idx]
		tiers = append(tiers, partitionByCell(chosen.candidates, localCell, ca)...)
		totalWeight -= chosen.weight
		active = append(active[:idx], active[idx+1:]...)
	}
	if len(unmatched) > 0 {
		tiers = append(tiers, partitionByCell(unmatched, localCell, ca)...)
	}
	return tiers
}

// DialableCounts snapshots map ownership under the lock, then checks each
// breaker's own synchronized state without blocking connection gating or reconciliation.
func (r *Runtime) DialableCounts(p *model.Plan, now time.Time) map[model.ServiceRef]int {
	out := map[model.ServiceRef]int{}
	if p == nil || !now.Before(p.NotAfter) {
		return out
	}
	r.mu.Lock()
	circuits := maps.Clone(r.circuits)
	r.mu.Unlock()
	for i := range p.Outbound {
		service := &p.Outbound[i]
		ref := model.ServiceRef{Service: service.Service, Port: service.Port.Name}
		maxPct := maxEjectionPercentFor(service)
		ejected, maxEjected, hasCap := ejectionStats(service.Endpoints, circuits, now, maxPct)
		panicBypass := hasCap && ejected > maxEjected
		fallback := !panicBypass && needsDrainFallback(service.Endpoints, circuits, now)
		for _, e := range service.Endpoints {
			canTry := e.Serving && now.Before(e.LeaseExpiresAt) && (panicBypass || circuits[keyOf(e)] == nil || circuits[keyOf(e)].CanAttempt())
			if canTry && (!e.Terminating || fallback) {
				out[ref]++
			}
		}
	}
	return out
}

// SelectableEndpoints returns a deterministic snapshot of currently selectable
// endpoints for ref, applying lease expiry, circuit-breaker ejection/panic
// bypass, drain fallback, and CellAffinity filtering.
func (r *Runtime) SelectableEndpoints(p *model.Plan, ref model.ServiceRef, now time.Time) []model.Endpoint {
	if p == nil || !now.Before(p.NotAfter) {
		return nil
	}
	out := r.outbound(p, ref)
	if out == nil || len(out.Endpoints) == 0 {
		return nil
	}
	r.mu.Lock()
	circuits := maps.Clone(r.circuits)
	r.mu.Unlock()
	maxPct := maxEjectionPercentFor(out)
	ejected, maxEjected, hasCap := ejectionStats(out.Endpoints, circuits, now, maxPct)
	panicBypass := hasCap && ejected > maxEjected
	fallback := !panicBypass && needsDrainFallback(out.Endpoints, circuits, now)

	selected := make([]model.Endpoint, 0, len(out.Endpoints))
	for _, e := range out.Endpoints {
		canTry := e.Serving && now.Before(e.LeaseExpiresAt) && (panicBypass || circuits[keyOf(e)] == nil || circuits[keyOf(e)].CanAttempt())
		if canTry && (!e.Terminating || fallback) {
			selected = append(selected, e)
		}
	}
	if len(selected) == 0 {
		return nil
	}
	if out.Traffic != nil && out.Traffic.CellAffinity != nil && out.Traffic.CellAffinity.PreferLocalCell && p.Cell != "" {
		minHealthy := max(out.Traffic.CellAffinity.FailoverMinHealthy, 1)
		local := make([]model.Endpoint, 0, len(selected))
		for _, e := range selected {
			if e.Cell == p.Cell {
				local = append(local, e)
			}
		}
		if len(local) >= minHealthy {
			selected = local
		}
	}
	sort.Slice(selected, func(i, j int) bool {
		if a, b := selected[i].Address.String(), selected[j].Address.String(); a != b {
			return a < b
		}
		return selected[i].InstanceID < selected[j].InstanceID
	})
	return selected
}
