package grpcerr_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/controller/grpcerr"
	"github.com/fastabc/fastmesh/internal/controller/onboarding"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestFromError(t *testing.T) {
	if err := grpcerr.FromError(nil); err != nil {
		t.Fatalf("FromError(nil) = %v", err)
	}
	existing := status.Error(codes.ResourceExhausted, "quota")
	if got := grpcerr.FromError(existing); got != existing {
		t.Fatalf("existing gRPC status was rewritten: %v", got)
	}
	cases := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"not_leader", &store.NotLeaderError{Hint: "127.0.0.1:8443"}, codes.Unavailable},
		{"commit_uncertain", store.ErrCommitUncertain, codes.Unavailable},
		{"canceled", fmt.Errorf("wrap: %w", context.Canceled), codes.Canceled},
		{"deadline", context.DeadlineExceeded, codes.DeadlineExceeded},
		{"model_denied", model.ErrDenied, codes.PermissionDenied},
		{"endpoint_denied", endpoint.ErrDenied, codes.PermissionDenied},
		{"invalid_token", onboarding.ErrInvalidToken, codes.PermissionDenied},
		{"revoked_token", onboarding.ErrRevokedToken, codes.PermissionDenied},
		{"expired_token", onboarding.ErrExpiredToken, codes.PermissionDenied},
		{"exhausted_token", onboarding.ErrExhaustedToken, codes.PermissionDenied},
		{"stale_generation", endpoint.ErrGeneration, codes.FailedPrecondition},
		{"invalid", model.ErrInvalid, codes.InvalidArgument},
		{"not_found", store.ErrNotFound, codes.NotFound},
		{"conflict", store.ErrConflict, codes.Aborted},
		{"unknown", errors.New("boom"), codes.Internal},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := status.Code(grpcerr.FromError(tc.err)); got != tc.want {
				t.Fatalf("FromError(%v) code = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestFromStoreErrorAndEnrollmentHTTPStatus(t *testing.T) {
	if got := status.Code(grpcerr.FromStoreError(errors.New("backend down"))); got != codes.Unavailable {
		t.Fatalf("FromStoreError code = %v, want Unavailable", got)
	}
	if got := status.Code(grpcerr.FromStoreError(context.DeadlineExceeded)); got != codes.DeadlineExceeded {
		t.Fatalf("FromStoreError(DeadlineExceeded) = %v", got)
	}
	if got := grpcerr.EnrollmentHTTPStatus(model.ErrInvalid); got != http.StatusBadRequest {
		t.Fatalf("EnrollmentHTTPStatus(ErrInvalid) = %d", got)
	}
	if got := grpcerr.EnrollmentHTTPStatus(onboarding.ErrExpiredToken); got != http.StatusForbidden {
		t.Fatalf("EnrollmentHTTPStatus(ErrExpiredToken) = %d", got)
	}
	if got := grpcerr.EnrollmentHTTPStatus(errors.New("transient")); got != http.StatusServiceUnavailable {
		t.Fatalf("EnrollmentHTTPStatus(transient) = %d", got)
	}
}
