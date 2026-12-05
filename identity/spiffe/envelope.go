package spiffe

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

const envelopeSigningDomain = "fastmesh.envelope.v1"

// ErrEnvelopeVerification is returned when VerifyEnvelope rejects an envelope.
var ErrEnvelopeVerification = errors.New("spiffe: envelope verification failed")

// Envelope is a domain-separated detached X.509 SVID signature envelope that
// shares the same cryptographic primitives as fastmesh.plan.v1.
type Envelope struct {
	PayloadType string   `json:"payload_type"`
	Payload     []byte   `json:"payload"`
	KeyID       string   `json:"key_id,omitempty"`
	Algorithm   string   `json:"algorithm"`
	Signature   []byte   `json:"signature"`
	CertChain   [][]byte `json:"cert_chain"`
}

// VerifyEnvelopeOptions configures VerifyEnvelope validation.
type VerifyEnvelopeOptions struct {
	ExpectedPayloadType string
	AllowedSignerIDs    []string
	Now                 time.Time
}

// SignEnvelope signs payload under payloadType using the current X.509 SVID
// from src. payloadType provides domain separation to prevent cross-protocol
// replay attacks.
func SignEnvelope(ctx context.Context, src Source, payloadType string, payload []byte) (Envelope, error) {
	if src == nil {
		return Envelope{}, errors.New("spiffe: identity source required")
	}
	if strings.TrimSpace(payloadType) == "" {
		return Envelope{}, errors.New("spiffe: payload type required")
	}
	svid, err := src.GetSVID(ctx)
	if err != nil {
		return Envelope{}, err
	}
	if svid.Key == nil {
		return Envelope{}, errors.New("spiffe: svid has no signing key")
	}
	if len(svid.CertChain) == 0 {
		return Envelope{}, errors.New("spiffe: svid has no certificate chain")
	}
	now := time.Now().UTC()
	if !svid.NotBefore.IsZero() && now.Before(svid.NotBefore) {
		return Envelope{}, errors.New("spiffe: svid is not yet valid")
	}
	if !svid.NotAfter.IsZero() && now.After(svid.NotAfter) {
		return Envelope{}, errors.New("spiffe: svid is expired")
	}
	signingInput := envelopeSigningInput(payloadType, payload)
	alg, sig, err := signEnvelopeBytes(svid.Key, signingInput)
	if err != nil {
		return Envelope{}, err
	}
	return Envelope{
		PayloadType: payloadType,
		Payload:     append([]byte(nil), payload...),
		KeyID:       svid.ID.String(),
		Algorithm:   alg,
		Signature:   sig,
		CertChain:   CloneCertChain(svid.CertChain),
	}, nil
}

// VerifyEnvelope verifies env's certificate chain against the trust bundle
// provided by src, enforces ExpectedPayloadType and optional AllowedSignerIDs,
// and validates the detached signature. On success it returns the verified
// signer SPIFFE ID.
func VerifyEnvelope(ctx context.Context, src Source, env Envelope, opts VerifyEnvelopeOptions) (spiffeid.ID, error) {
	if err := ctx.Err(); err != nil {
		return spiffeid.ID{}, err
	}
	if src == nil {
		return spiffeid.ID{}, fmt.Errorf("%w: identity source required", ErrEnvelopeVerification)
	}
	if opts.ExpectedPayloadType == "" {
		return spiffeid.ID{}, fmt.Errorf("%w: expected payload type required", ErrEnvelopeVerification)
	}
	if env.PayloadType != opts.ExpectedPayloadType {
		return spiffeid.ID{}, fmt.Errorf("%w: payload type %q does not match expected %q", ErrEnvelopeVerification, env.PayloadType, opts.ExpectedPayloadType)
	}
	if env.Algorithm == "" || len(env.Signature) == 0 {
		return spiffeid.ID{}, fmt.Errorf("%w: missing algorithm or signature", ErrEnvelopeVerification)
	}
	svid, err := src.GetSVID(ctx)
	if err != nil {
		return spiffeid.ID{}, fmt.Errorf("%w: %v", ErrEnvelopeVerification, err)
	}
	roots, err := BundlePool(svid)
	if err != nil {
		return spiffeid.ID{}, fmt.Errorf("%w: %v", ErrEnvelopeVerification, err)
	}
	certs, err := ParseCertChain(env.CertChain)
	if err != nil {
		return spiffeid.ID{}, fmt.Errorf("%w: %v", ErrEnvelopeVerification, err)
	}
	id, _, err := VerifySVIDChain(certs, VerifyOptions{
		TrustDomain: svid.ID.TrustDomain(),
		Roots:       roots,
		CurrentTime: opts.Now,
	})
	if err != nil {
		return spiffeid.ID{}, fmt.Errorf("%w: %w", ErrEnvelopeVerification, err)
	}
	signerStr := id.String()
	if env.KeyID != "" && env.KeyID != signerStr {
		return spiffeid.ID{}, fmt.Errorf("%w: key id %q does not match signer %q", ErrEnvelopeVerification, env.KeyID, signerStr)
	}
	if len(opts.AllowedSignerIDs) > 0 {
		allowed := false
		for _, candidate := range opts.AllowedSignerIDs {
			if strings.TrimSpace(candidate) == signerStr {
				allowed = true
				break
			}
		}
		if !allowed {
			return spiffeid.ID{}, fmt.Errorf("%w: signer %q is not allowed", ErrEnvelopeVerification, signerStr)
		}
	}
	signingInput := envelopeSigningInput(env.PayloadType, env.Payload)
	if err := verifyEnvelopeBytes(env.Algorithm, certs[0].PublicKey, signingInput, env.Signature); err != nil {
		return spiffeid.ID{}, fmt.Errorf("%w: %v", ErrEnvelopeVerification, err)
	}
	return id, nil
}

func envelopeSigningInput(payloadType string, payload []byte) []byte {
	digest := sha256.Sum256(payload)
	out := make([]byte, 0, len(envelopeSigningDomain)+1+len(payloadType)+1+len(digest))
	out = append(out, envelopeSigningDomain...)
	out = append(out, 0)
	out = append(out, payloadType...)
	out = append(out, 0)
	out = append(out, digest[:]...)
	return out
}

func signEnvelopeBytes(key crypto.Signer, payload []byte) (string, []byte, error) {
	switch key.Public().(type) {
	case ed25519.PublicKey:
		sig, err := key.Sign(rand.Reader, payload, crypto.Hash(0))
		return "spiffe-x509-ed25519", sig, err
	case *rsa.PublicKey:
		sum := sha256.Sum256(payload)
		sig, err := key.Sign(rand.Reader, sum[:], crypto.SHA256)
		return "spiffe-x509-sha256-rsa", sig, err
	case *ecdsa.PublicKey:
		sum := sha256.Sum256(payload)
		sig, err := key.Sign(rand.Reader, sum[:], crypto.SHA256)
		return "spiffe-x509-sha256-ecdsa", sig, err
	default:
		return "", nil, fmt.Errorf("spiffe: unsupported signing key type %T", key.Public())
	}
}

func verifyEnvelopeBytes(algorithm string, publicKey any, payload, sig []byte) error {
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
