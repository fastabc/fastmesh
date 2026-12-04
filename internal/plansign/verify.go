package plansign

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

var ErrVerificationFailed = errors.New("plansign: verification failed")

// PayloadVerifier verifies detached controller payload signatures.
type PayloadVerifier struct {
	TrustDomain          spiffeid.TrustDomain
	Roots                *x509.CertPool
	RootsForTrustDomain  func(spiffeid.TrustDomain) (*x509.CertPool, error)
	AllowedControllerIDs []string
}

// VerifyPayload checks a detached asymmetric signature against trusted roots
// and allowed controller IDs. Callers supply a domain-separated payload.
func (v PayloadVerifier) VerifyPayload(ctx context.Context, payload []byte, sig Signature) error {
	return v.verifyPayloadAt(ctx, payload, sig, time.Time{})
}

func (v PayloadVerifier) verifyPayloadAt(ctx context.Context, payload []byte, sig Signature, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if sig.Algorithm == "" {
		return fmt.Errorf("%w: missing signature algorithm", ErrVerificationFailed)
	}
	if len(sig.Value) == 0 {
		return fmt.Errorf("%w: missing signature value", ErrVerificationFailed)
	}
	if v.Roots == nil && v.RootsForTrustDomain == nil {
		return fmt.Errorf("%w: missing trusted roots", ErrVerificationFailed)
	}
	certs, err := spiffe.ParseCertChain(sig.CertChain)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrVerificationFailed, err)
	}
	roots := v.Roots
	verifyTD := v.TrustDomain
	if v.RootsForTrustDomain != nil {
		leafID, idErr := spiffe.IDFromURIs(certs[0].URIs)
		if idErr != nil {
			return fmt.Errorf("%w: %w", ErrVerificationFailed, idErr)
		}
		if len(v.AllowedControllerIDs) > 0 && !allowedController(v.AllowedControllerIDs, leafID.String()) {
			return fmt.Errorf("%w: controller identity %q is not allowed", ErrVerificationFailed, leafID.String())
		}
		if len(v.AllowedControllerIDs) == 0 && !v.TrustDomain.IsZero() && leafID.TrustDomain() != v.TrustDomain {
			return fmt.Errorf("%w: %w", ErrVerificationFailed, spiffe.ErrTrustDomainMismatch)
		}
		tdRoots, tdErr := v.RootsForTrustDomain(leafID.TrustDomain())
		if tdErr != nil {
			return fmt.Errorf("%w: %w", ErrVerificationFailed, tdErr)
		}
		roots = tdRoots
		verifyTD = leafID.TrustDomain()
	}
	id, _, err := spiffe.VerifySVIDChain(certs, spiffe.VerifyOptions{
		TrustDomain: verifyTD,
		Roots:       roots,
		CurrentTime: at,
	})
	if err != nil {
		return fmt.Errorf("%w: %w", ErrVerificationFailed, err)
	}
	controllerID := id.String()
	if sig.KeyID != "" && sig.KeyID != controllerID {
		return fmt.Errorf("%w: key id %q does not match certificate identity %q", ErrVerificationFailed, sig.KeyID, controllerID)
	}
	if len(v.AllowedControllerIDs) > 0 && !allowedController(v.AllowedControllerIDs, controllerID) {
		return fmt.Errorf("%w: controller identity %q is not allowed", ErrVerificationFailed, controllerID)
	}
	if err := verifyDetached(sig.Algorithm, certs[0].PublicKey, payload, sig.Value); err != nil {
		return fmt.Errorf("%w: %v", ErrVerificationFailed, err)
	}
	return nil
}

func allowedController(allowed []string, id string) bool {
	for _, candidate := range allowed {
		if strings.TrimSpace(candidate) == id {
			return true
		}
	}
	return false
}

func verifyDetached(algorithm string, publicKey any, payload, sig []byte) error {
	switch algorithm {
	case "spiffe-x509-ed25519":
		key, ok := publicKey.(ed25519.PublicKey)
		if !ok {
			return fmt.Errorf("ed25519 signature has %T key", publicKey)
		}
		if !ed25519.Verify(key, payload, sig) {
			return errors.New("signature does not verify")
		}
		return nil
	case "spiffe-x509-sha256-rsa":
		key, ok := publicKey.(*rsa.PublicKey)
		if !ok {
			return fmt.Errorf("rsa signature has %T key", publicKey)
		}
		sum := sha256.Sum256(payload)
		if err := rsa.VerifyPKCS1v15(key, crypto.SHA256, sum[:], sig); err != nil {
			return errors.New("signature does not verify")
		}
		return nil
	case "spiffe-x509-sha256-ecdsa":
		key, ok := publicKey.(*ecdsa.PublicKey)
		if !ok {
			return fmt.Errorf("ecdsa signature has %T key", publicKey)
		}
		sum := sha256.Sum256(payload)
		if !ecdsa.VerifyASN1(key, sum[:], sig) {
			return errors.New("signature does not verify")
		}
		return nil
	default:
		return fmt.Errorf("unsupported signature algorithm %q", algorithm)
	}
}
