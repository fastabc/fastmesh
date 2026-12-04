package node

import (
	"context"
	"errors"
	"net"

	"github.com/fastabc/fastmesh/internal/node/breaker"
	"github.com/fastabc/fastmesh/internal/node/pipeline"
	"github.com/fastabc/fastmesh/internal/node/state"
	"github.com/fastabc/fastmesh/model"
)

var (
	ErrPlanUnavailable        = model.ErrPlanUnavailable
	ErrServiceUnavailable     = model.ErrServiceUnavailable
	ErrNoEndpoints            = model.ErrNoEndpoints
	ErrRateLimited            = model.ErrRateLimited
	ErrCircuitOpen            = breaker.ErrOpen
	ErrDenied                 = model.ErrDenied
	ErrProtocolMismatch       = errors.New("node: service protocol mismatch")
	ErrRecoveryRequired       = pipeline.ErrRecoveryRequired
	ErrStateTooLarge          = state.ErrStateTooLarge
	ErrUnsupportedStateFormat = state.ErrUnsupportedStateFormat
)

// Reason returns a bounded diagnostic vocabulary, suitable for metric labels.
func Reason(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, net.ErrClosed):
		return "closed"
	case errors.Is(err, ErrRecoveryRequired):
		return "recovery_required"
	case errors.Is(err, model.ErrPlanTooLarge):
		return "plan_too_large"
	case errors.Is(err, ErrStateTooLarge):
		return "state_too_large"
	case errors.Is(err, ErrUnsupportedStateFormat):
		return "unsupported_state_format"
	case errors.Is(err, ErrPlanUnavailable):
		return "plan_unavailable"
	case errors.Is(err, ErrServiceUnavailable):
		return "service_unavailable"
	case errors.Is(err, ErrNoEndpoints):
		return "no_endpoints"
	case errors.Is(err, ErrRateLimited):
		return "rate_limited"
	case errors.Is(err, ErrCircuitOpen):
		return "circuit_open"
	case errors.Is(err, ErrProtocolMismatch):
		return "protocol_mismatch"
	case errors.Is(err, ErrDenied):
		return "denied"
	}
	var ne net.Error
	if errors.As(err, &ne) {
		return "network"
	}
	return "error"
}
