package spiffe

import (
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/svid/x509svid"
)

var (
	ErrInvalidSVID         = errors.New("spiffe: invalid x509 svid")
	ErrTrustDomainMismatch = errors.New("spiffe: trust domain mismatch")
)

// VerifyOptions controls X.509 SVID validation.
type VerifyOptions struct {
	TrustDomain spiffeid.TrustDomain
	Roots       *x509.CertPool
	CurrentTime time.Time
	// RequiredKeyUsages, when non-empty, requires the leaf chain to verify for
	// every listed extended key usage (logical AND). Empty defaults to ExtKeyUsageAny.
	RequiredKeyUsages []x509.ExtKeyUsage
}

// ParseCertChain decodes a non-empty DER certificate chain.
func ParseCertChain(raw [][]byte) ([]*x509.Certificate, error) {
	if len(raw) == 0 {
		return nil, errors.New("spiffe: missing certificate chain")
	}
	certs := make([]*x509.Certificate, 0, len(raw))
	for _, der := range raw {
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			return nil, fmt.Errorf("spiffe: parse certificate: %w", err)
		}
		certs = append(certs, cert)
	}
	return certs, nil
}

// PeerIDFromTLS extracts the authenticated peer SPIFFE ID and leaf certificate
// from a completed TLS handshake. It prefers VerifiedChains when populated and
// falls back to PeerCertificates for go-spiffe VerifyPeerCertificate configs.
func PeerIDFromTLS(state tls.ConnectionState) (spiffeid.ID, *x509.Certificate, error) {
	var cert *x509.Certificate
	if len(state.VerifiedChains) > 0 && len(state.VerifiedChains[0]) > 0 {
		cert = state.VerifiedChains[0][0]
	} else if len(state.PeerCertificates) > 0 {
		cert = state.PeerCertificates[0]
	}
	if cert == nil {
		return spiffeid.ID{}, nil, ErrInvalidSVID
	}
	id, err := x509svid.IDFromCert(cert)
	if err != nil {
		return spiffeid.ID{}, nil, errors.Join(ErrInvalidSVID, err)
	}
	return id, cert, nil
}

// VerifySVIDChain validates a parsed X.509 SVID chain against trust domain,
// trusted roots, current time, and required extended key usages.
func VerifySVIDChain(certs []*x509.Certificate, opts VerifyOptions) (spiffeid.ID, [][]*x509.Certificate, error) {
	if len(certs) == 0 || certs[0] == nil {
		return spiffeid.ID{}, nil, ErrInvalidSVID
	}
	id, err := IDFromURIs(certs[0].URIs)
	if err != nil {
		return spiffeid.ID{}, nil, err
	}
	if !opts.TrustDomain.IsZero() && id.TrustDomain() != opts.TrustDomain {
		return spiffeid.ID{}, nil, ErrTrustDomainMismatch
	}
	if opts.Roots == nil {
		return id, nil, nil
	}
	currentTime := opts.CurrentTime
	if currentTime.IsZero() {
		currentTime = time.Now().UTC()
	}
	var intermediates *x509.CertPool
	if len(certs) > 1 {
		intermediates = x509.NewCertPool()
		for _, cert := range certs[1:] {
			if cert == nil {
				return spiffeid.ID{}, nil, ErrInvalidSVID
			}
			intermediates.AddCert(cert)
		}
	}
	if len(opts.RequiredKeyUsages) == 0 {
		chains, err := certs[0].Verify(x509.VerifyOptions{
			Roots:         opts.Roots,
			Intermediates: intermediates,
			CurrentTime:   currentTime,
			KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageAny},
		})
		if err != nil {
			return spiffeid.ID{}, nil, err
		}
		return id, chains, nil
	}
	var chains [][]*x509.Certificate
	for _, usage := range opts.RequiredKeyUsages {
		c, err := certs[0].Verify(x509.VerifyOptions{
			Roots:         opts.Roots,
			Intermediates: intermediates,
			CurrentTime:   currentTime,
			KeyUsages:     []x509.ExtKeyUsage{usage},
		})
		if err != nil {
			return spiffeid.ID{}, nil, err
		}
		chains = c
	}
	return id, chains, nil
}

// X509SVIDFromPEM parses a PEM certificate chain and validates it as an SVID.
func X509SVIDFromPEM(certPEM []byte, key crypto.Signer, opts VerifyOptions) (SVID, error) {
	var certs []*x509.Certificate
	rest := certPEM
	for {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return SVID{}, err
		}
		certs = append(certs, cert)
	}
	return X509SVIDFromCertificates(certs, key, opts)
}

// X509SVIDFromCertificates validates a parsed X.509 chain and extracts the
// leaf SPIFFE ID from its URI SAN.
func X509SVIDFromCertificates(certs []*x509.Certificate, key crypto.Signer, opts VerifyOptions) (SVID, error) {
	id, _, err := VerifySVIDChain(certs, opts)
	if err != nil {
		return SVID{}, err
	}
	chain := make([][]byte, 0, len(certs))
	for _, cert := range certs {
		chain = append(chain, append([]byte(nil), cert.Raw...))
	}
	return SVID{
		ID:        id,
		NotBefore: certs[0].NotBefore,
		NotAfter:  certs[0].NotAfter,
		CertChain: chain,
		Key:       key,
	}, nil
}

// IDFromURIs extracts exactly one SPIFFE URI from a certificate URI SAN list.
func IDFromURIs(uris []*url.URL) (spiffeid.ID, error) {
	if len(uris) != 1 || uris[0] == nil {
		return spiffeid.ID{}, ErrInvalidSVID
	}
	id, err := x509svid.IDFromCert(&x509.Certificate{URIs: uris})
	if err != nil {
		return spiffeid.ID{}, errors.Join(ErrInvalidSVID, err)
	}
	return id, nil
}
