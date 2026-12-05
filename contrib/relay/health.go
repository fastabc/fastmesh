package relay

import (
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

type relayHealth struct {
	mu           sync.Mutex
	ewmaRTT      time.Duration
	failures     int
	cooldownTill time.Time
}

func (h *relayHealth) recordSuccess(rtt time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.failures = 0
	h.cooldownTill = time.Time{}
	if h.ewmaRTT == 0 {
		h.ewmaRTT = rtt
	} else {
		h.ewmaRTT = (h.ewmaRTT*3 + rtt) / 4
	}
}

func (h *relayHealth) recordFailure(draining bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.failures++
	cooldown := min(time.Duration(1<<min(h.failures-1, 4))*2*time.Second, 30*time.Second)
	if draining {
		cooldown = 15 * time.Second
	}
	h.cooldownTill = time.Now().Add(cooldown)
}

func (h *relayHealth) snapshot(now time.Time) (cooling bool, rtt time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return now.Before(h.cooldownTill), h.ewmaRTT
}

func (t *Transport) healthFor(addr string) *relayHealth {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.health == nil {
		t.health = make(map[string]*relayHealth)
	}
	h := t.health[addr]
	if h == nil {
		h = &relayHealth{}
		t.health[addr] = h
	}
	return h
}

// orderedRelayAddrs returns candidate relay addresses ordered by:
// 1. Healthy (non-cooling) relays sorted by lowest EWMA RTT (with slight P2C
//    perturbation among top two healthy relays to avoid thundering herd).
// 2. Cooling relays appended at the end as a last-resort fallback.
func (t *Transport) orderedRelayAddrs(addrs []string) []string {
	if len(addrs) <= 1 {
		return slices.Clone(addrs)
	}
	now := time.Now()
	type scored struct {
		addr    string
		cooling bool
		rtt     time.Duration
	}
	var healthy, cooling []scored
	for _, addr := range addrs {
		isCool, rtt := t.healthFor(addr).snapshot(now)
		s := scored{addr: addr, cooling: isCool, rtt: rtt}
		if isCool {
			cooling = append(cooling, s)
		} else {
			healthy = append(healthy, s)
		}
	}
	slices.SortFunc(healthy, func(a, b scored) int {
		// Treat unknown RTT (0) neutrally so fresh relays get probed.
		if a.rtt == b.rtt {
			return 0
		}
		if a.rtt == 0 {
			return -1
		}
		if b.rtt == 0 {
			return 1
		}
		if a.rtt < b.rtt {
			return -1
		}
		return 1
	})
	if len(healthy) >= 2 && healthy[0].rtt > 0 && healthy[1].rtt > 0 {
		// Mild P2C perturbation when top two healthy relays are within 25% RTT.
		if healthy[1].rtt*4 <= healthy[0].rtt*5 && rand.IntN(4) == 0 {
			healthy[0], healthy[1] = healthy[1], healthy[0]
		}
	}
	out := make([]string, 0, len(addrs))
	for _, s := range healthy {
		out = append(out, s.addr)
	}
	for _, s := range cooling {
		out = append(out, s.addr)
	}
	return out
}
