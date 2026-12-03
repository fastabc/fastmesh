package spiffe

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/x509"
	"errors"
	"reflect"
	"sync"

	"github.com/spiffe/go-spiffe/v2/bundle/x509bundle"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/svid/x509svid"
)

// X509Source adapts the existing source contract to go-spiffe TLS callbacks
// with in-memory DER-keyed caching so repeated handshakes avoid reparsing
// unchanged X.509 chains and trust bundles while observing rotations immediately.
// The context belongs to the transport lifetime, not an individual handshake.
type X509Source struct {
	Context context.Context
	Source  Source

	mu           sync.RWMutex
	svidID       spiffeid.ID
	svidChainDER [][]byte
	svidKey      crypto.Signer
	cachedSVID   *x509svid.SVID

	bundleTD     spiffeid.TrustDomain
	bundleDER    [][]byte
	cachedBundle *x509bundle.Bundle
	cachedRoots  *x509.CertPool
}

// NewX509Source returns a cached go-spiffe adapter for source.
func NewX509Source(ctx context.Context, source Source) *X509Source {
	return &X509Source{Context: ctx, Source: source}
}

func (s *X509Source) GetX509SVID() (*x509svid.SVID, error) {
	material, err := s.Source.GetSVID(s.Context)
	if err != nil {
		return nil, err
	}
	if len(material.CertChain) == 0 || material.Key == nil {
		return nil, ErrInvalidSVID
	}
	s.mu.RLock()
	if s.cachedSVID != nil && s.svidID == material.ID && sameDERList(s.svidChainDER, material.CertChain) && sameSigner(s.svidKey, material.Key) {
		svid := s.cachedSVID
		s.mu.RUnlock()
		return svid, nil
	}
	s.mu.RUnlock()

	certs, err := ParseCertChain(material.CertChain)
	if err != nil {
		return nil, err
	}
	id, err := x509svid.IDFromCert(certs[0])
	if err != nil {
		return nil, err
	}
	if id != material.ID {
		return nil, ErrInvalidSVID
	}
	certKey, err := x509.MarshalPKIXPublicKey(certs[0].PublicKey)
	if err != nil {
		return nil, err
	}
	sourceKey, err := x509.MarshalPKIXPublicKey(material.Key.Public())
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(certKey, sourceKey) {
		return nil, errors.New("spiffe: SVID key does not match certificate")
	}
	parsed := &x509svid.SVID{ID: id, Certificates: certs, PrivateKey: material.Key}

	s.mu.Lock()
	s.svidID = material.ID
	s.svidChainDER = CloneCertChain(material.CertChain)
	s.svidKey = material.Key
	s.cachedSVID = parsed
	s.mu.Unlock()
	return parsed, nil
}

func (s *X509Source) GetX509BundleForTrustDomain(td spiffeid.TrustDomain) (*x509bundle.Bundle, error) {
	bundle, _, _, err := s.bundleAndRoots(td)
	return bundle, err
}

// BundlePool returns the cached root CertPool and raw SVID material for the
// current trust bundle, reparsing only when the raw bundle DER bytes change.
func (s *X509Source) BundlePool() (*x509.CertPool, SVID, error) {
	material, err := s.Source.GetSVID(s.Context)
	if err != nil {
		return nil, SVID{}, err
	}
	_, roots, err := s.rootsForMaterial(material.ID.TrustDomain(), material.Bundle)
	if err != nil {
		return nil, SVID{}, err
	}
	return roots, material, nil
}

func (s *X509Source) bundleAndRoots(td spiffeid.TrustDomain) (*x509bundle.Bundle, *x509.CertPool, SVID, error) {
	material, err := s.Source.GetSVID(s.Context)
	if err != nil {
		return nil, nil, SVID{}, err
	}
	if material.ID.TrustDomain() != td {
		return nil, nil, SVID{}, ErrTrustDomainMismatch
	}
	bundle, roots, err := s.rootsForMaterial(td, material.Bundle)
	if err != nil {
		return nil, nil, SVID{}, err
	}
	return bundle, roots, material, nil
}

func (s *X509Source) rootsForMaterial(td spiffeid.TrustDomain, rawBundle [][]byte) (*x509bundle.Bundle, *x509.CertPool, error) {
	if len(rawBundle) == 0 {
		return nil, nil, ErrMissingTrustBundle
	}
	s.mu.RLock()
	if s.cachedBundle != nil && s.cachedRoots != nil && s.bundleTD == td && sameDERList(s.bundleDER, rawBundle) {
		bundle, roots := s.cachedBundle, s.cachedRoots
		s.mu.RUnlock()
		return bundle, roots, nil
	}
	s.mu.RUnlock()

	certs := make([]*x509.Certificate, 0, len(rawBundle))
	roots := x509.NewCertPool()
	for _, der := range rawBundle {
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			return nil, nil, err
		}
		certs = append(certs, cert)
		roots.AddCert(cert)
	}
	bundle := x509bundle.FromX509Authorities(td, certs)

	s.mu.Lock()
	s.bundleTD = td
	s.bundleDER = CloneCertChain(rawBundle)
	s.cachedBundle = bundle
	s.cachedRoots = roots
	s.mu.Unlock()
	return bundle, roots, nil
}

func sameDERList(a, b [][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !bytes.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

// CloneCertChain returns a deep copy of a DER certificate chain.
func CloneCertChain(in [][]byte) [][]byte {
	if in == nil {
		return nil
	}
	out := make([][]byte, len(in))
	for i, der := range in {
		out[i] = append([]byte(nil), der...)
	}
	return out
}

func sameSigner(a, b crypto.Signer) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	switch ka := a.(type) {
	case *ecdsa.PrivateKey:
		kb, ok := b.(*ecdsa.PrivateKey)
		return ok && (ka == kb || ka.Equal(kb))
	case *rsa.PrivateKey:
		kb, ok := b.(*rsa.PrivateKey)
		return ok && (ka == kb || ka.Equal(kb))
	case ed25519.PrivateKey:
		kb, ok := b.(ed25519.PrivateKey)
		return ok && bytes.Equal(ka, kb)
	default:
		ta := reflect.TypeOf(a)
		if ta == reflect.TypeOf(b) && ta.Comparable() {
			return a == b
		}
		return false
	}
}
