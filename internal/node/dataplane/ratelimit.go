package dataplane

import (
	"math"
	"sync"
	"time"

	"github.com/fastabc/fastmesh/model"
)

type tokenBucket struct {
	mu     sync.Mutex
	rps    float64
	burst  float64
	tokens float64
	last   time.Time
}

func newTokenBucket(rl *model.RateLimitPolicy, now time.Time) *tokenBucket {
	burst := effectiveBurst(rl)
	return &tokenBucket{
		rps:    rl.RequestsPerSecond,
		burst:  burst,
		tokens: burst,
		last:   now,
	}
}

func effectiveBurst(rl *model.RateLimitPolicy) float64 {
	if rl.Burst > 0 {
		return float64(rl.Burst)
	}
	b := math.Ceil(rl.RequestsPerSecond)
	if b < 1 {
		b = 1
	}
	return b
}

func (b *tokenBucket) configure(rl *model.RateLimitPolicy, now time.Time) {
	burst := effectiveBurst(rl)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.rps == rl.RequestsPerSecond && b.burst == burst {
		return
	}
	b.refillLocked(now)
	b.rps = rl.RequestsPerSecond
	b.burst = burst
	if b.tokens > b.burst {
		b.tokens = b.burst
	}
}

func (b *tokenBucket) refillLocked(now time.Time) {
	if now.After(b.last) {
		elapsed := now.Sub(b.last).Seconds()
		b.tokens = math.Min(b.burst, b.tokens+elapsed*b.rps)
		b.last = now
	}
}

func (b *tokenBucket) allow(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refillLocked(now)
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// AllowRequest checks the per-node outbound token-bucket rate limit for ref.
// A nil policy always allows the request.
func (r *Runtime) AllowRequest(ref model.ServiceRef, rl *model.RateLimitPolicy) bool {
	if rl == nil || rl.RequestsPerSecond <= 0 {
		return true
	}
	now := time.Now()
	r.mu.Lock()
	if r.limiters == nil {
		r.limiters = map[model.ServiceRef]*tokenBucket{}
	}
	b := r.limiters[ref]
	if b == nil {
		b = newTokenBucket(rl, now)
		r.limiters[ref] = b
		r.mu.Unlock()
		return b.allow(now)
	}
	r.mu.Unlock()
	b.configure(rl, now)
	return b.allow(now)
}
