// Package grpcerr centralizes control-plane store and domain error mapping to
// gRPC status codes and HTTP status codes.
//
// Layering boundary: grpcerr sits strictly at the control-plane RPC/HTTP
// boundary (controller, endpointrpc, registration) to translate lower-layer
// domain and store errors into transport statuses. Lower-layer packages
// (endpoint, onboarding, compiler, index, plancache, store, model) must never
// import grpcerr.
package grpcerr

import (
	"context"
	"errors"
	"net/http"

	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/controller/onboarding"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// FromError maps store, context, and domain errors to gRPC status errors.
// Errors that already carry a gRPC status are returned unchanged.
func FromError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	var notLeader *store.NotLeaderError
	switch {
	case errors.As(err, &notLeader), errors.Is(err, store.ErrCommitUncertain):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, model.ErrDenied),
		errors.Is(err, endpoint.ErrDenied),
		errors.Is(err, onboarding.ErrInvalidToken),
		errors.Is(err, onboarding.ErrRevokedToken),
		errors.Is(err, onboarding.ErrExpiredToken),
		errors.Is(err, onboarding.ErrExhaustedToken):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, endpoint.ErrGeneration):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, model.ErrInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, store.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, store.ErrConflict):
		return status.Error(codes.Aborted, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

// FromStoreError maps transient store read/write failures (preserving
// DeadlineExceeded/Canceled and defaulting unknown backend errors to
// Unavailable so HA clients can fail over to another controller).
func FromStoreError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	switch {
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	default:
		return status.Error(codes.Unavailable, err.Error())
	}
}

// EnrollmentHTTPStatus maps enrollment errors to HTTP status codes.
func EnrollmentHTTPStatus(err error) int {
	switch {
	case errors.Is(err, model.ErrInvalid):
		return http.StatusBadRequest
	case errors.Is(err, model.ErrDenied),
		errors.Is(err, store.ErrNotFound),
		errors.Is(err, onboarding.ErrInvalidToken),
		errors.Is(err, onboarding.ErrRevokedToken),
		errors.Is(err, onboarding.ErrExpiredToken),
		errors.Is(err, onboarding.ErrExhaustedToken):
		return http.StatusForbidden
	default:
		return http.StatusServiceUnavailable
	}
}
