package spiffe

import (
	"context"
	"crypto"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// SVID is the current workload credential material delivered by SPIRE.
type SVID struct {
	ID               spiffeid.ID
	NotBefore        time.Time
	NotAfter         time.Time
	CertChain        [][]byte
	Bundle           [][]byte
	FederatedBundles map[spiffeid.TrustDomain][][]byte
	Key              crypto.Signer
}

// Source abstracts the SPIRE Workload API for controller and agent code.
type Source interface {
	GetSVID(ctx context.Context) (SVID, error)
}
