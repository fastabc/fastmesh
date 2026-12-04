package dataplane

import (
	"maps"
	"math/rand/v2"
	"net/netip"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/internal/node/breaker"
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
	for _, service := range p.Outbound {
		ref := model.ServiceRef{Service: service.Service, Port: service.Port.Name}
		fallback := needsDrainFallback(service.Endpoints, circuits, now)
		for _, e := range service.Endpoints {
			if usable(e, circuits[keyOf(e)], now) && (!e.Terminating || fallback) {
				out[ref]++
			}
		}
	}
	return out
}
