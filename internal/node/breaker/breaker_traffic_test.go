package breaker

import (
	"testing"
	"time"
)

func TestBreakerConfigureAndOnFailureWithCap(t *testing.T) {
	t.Parallel()

	b := New(Config{FailureThreshold: 4, Cooldown: time.Minute})
	b.OnFailureWithCap(true)
	b.OnFailureWithCap(true)
	if b.State() != StateClosed {
		t.Fatalf("state=%v, want closed after 2/4 failures", b.State())
	}

	// Lowering threshold below current consecutive failures opens immediately.
	b.Configure(Config{FailureThreshold: 2, Cooldown: time.Minute})
	if b.State() != StateOpen {
		t.Fatalf("state=%v, want open after lowering FailureThreshold to 2", b.State())
	}

	// OnFailureWithCap(false) increments counter without opening.
	b2 := New(Config{FailureThreshold: 2, Cooldown: time.Minute})
	b2.OnFailureWithCap(false)
	b2.OnFailureWithCap(false)
	b2.OnFailureWithCap(false)
	if b2.State() != StateClosed {
		t.Fatalf("state=%v, want closed while capped", b2.State())
	}
	b2.OnFailureWithCap(true)
	if b2.State() != StateOpen {
		t.Fatalf("state=%v, want open once uncapped", b2.State())
	}
}
