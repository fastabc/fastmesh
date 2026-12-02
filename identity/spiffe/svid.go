package spiffe

import (
	"context"
	"crypto"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// ID is the standard SPIFFE workload identity.
type ID = spiffeid.ID

// TrustDomain is the standard SPIFFE trust domain.
type TrustDomain = spiffeid.TrustDomain

// SVID is the current workload credential material delivered by SPIRE.
type SVID struct {
	ID        spiffeid.ID
	NotBefore time.Time
	NotAfter  time.Time
	CertChain [][]byte
	Bundle    [][]byte
	Key       crypto.Signer
}

// Source abstracts the SPIRE Workload API for controller and agent code.
type Source interface {
	GetSVID(ctx context.Context) (SVID, error)
}
