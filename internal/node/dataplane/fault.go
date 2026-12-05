package dataplane

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/fastabc/fastmesh/model"
)

// EvaluateFault applies a client-side FaultInjectionPolicy shared across HTTP
// and gRPC callers. When sampled, it first applies Delay (respecting ctx) and
// then returns aborted=true with AbortCode if an abort code is configured.
func EvaluateFault(ctx context.Context, fault *model.FaultInjectionPolicy) (aborted bool, abortCode int, err error) {
	if fault == nil || fault.Percentage <= 0 {
		return false, 0, nil
	}
	if fault.Percentage < 100 && rand.Float64()*100 >= fault.Percentage {
		return false, 0, nil
	}
	if fault.Delay > 0 {
		timer := time.NewTimer(fault.Delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false, 0, ctx.Err()
		case <-timer.C:
		}
	}
	if fault.AbortCode > 0 {
		return true, fault.AbortCode, nil
	}
	return false, 0, nil
}
