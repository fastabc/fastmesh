// Package backoff provides jittered exponential backoff for control-plane and
// node retry loops.
package backoff

import (
	"context"
	"math/rand/v2"
	"time"
)

// Jittered computes exponential delays with [0.5x, 1.0x) jitter to avoid
// synchronized reconnect storms.
type Jittered struct {
	Base    time.Duration
	Max     time.Duration
	current time.Duration
}

// Next returns the next jittered delay and advances the internal backoff state.
func (b *Jittered) Next() time.Duration {
	base := b.Base
	if base <= 0 {
		base = time.Millisecond
	}
	limit := b.Max
	if limit < base {
		limit = base
	}
	if b.current <= 0 {
		b.current = base
	}
	if b.current > limit {
		b.current = limit
	}
	half := b.current / 2
	span := max(int64(b.current-half), 1)
	delay := half + time.Duration(rand.Int64N(span))
	next := b.current * 2
	if next <= 0 || next > limit {
		next = limit
	}
	b.current = next
	return delay
}

// Reset restores the backoff to Base.
func (b *Jittered) Reset() {
	b.current = b.Base
}

// Wait sleeps for the next jittered delay or returns ctx.Err() if canceled.
func (b *Jittered) Wait(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	timer := time.NewTimer(b.Next())
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
