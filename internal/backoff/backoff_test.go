package backoff

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestJitteredBoundsGrowthAndReset(t *testing.T) {
	b := Jittered{Base: 100 * time.Millisecond, Max: 400 * time.Millisecond}

	d1 := b.Next()
	if d1 < 50*time.Millisecond || d1 >= 100*time.Millisecond {
		t.Fatalf("first delay out of [50ms, 100ms): %v", d1)
	}
	d2 := b.Next()
	if d2 < 100*time.Millisecond || d2 >= 200*time.Millisecond {
		t.Fatalf("second delay out of [100ms, 200ms): %v", d2)
	}
	d3 := b.Next()
	if d3 < 200*time.Millisecond || d3 >= 400*time.Millisecond {
		t.Fatalf("third delay out of [200ms, 400ms): %v", d3)
	}
	// Clamped at Max.
	d4 := b.Next()
	if d4 < 200*time.Millisecond || d4 >= 400*time.Millisecond {
		t.Fatalf("clamped delay out of [200ms, 400ms): %v", d4)
	}

	b.Reset()
	dReset := b.Next()
	if dReset < 50*time.Millisecond || dReset >= 100*time.Millisecond {
		t.Fatalf("reset delay out of [50ms, 100ms): %v", dReset)
	}
}

func TestJitteredWaitRespectsContext(t *testing.T) {
	b := Jittered{Base: time.Second, Max: time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := b.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait on canceled ctx = %v, want context.Canceled", err)
	}
}
