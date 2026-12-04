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
	"slices"
	"strings"
	"sync"

	"github.com/spiffe/go-spiffe/v2/bundle/x509bundle"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/svid/x509svid"
)

type cachedTrustBundle struct {
	der    [][]byte
	bundle *x509bundle.Bundle
	roots  *x509.CertPool
}

type cachedAllRoots struct {
	localTD      spiffeid.TrustDomain
	localDER     [][]byte
	fedTDs       []spiffeid.TrustDomain
	fedDER       [][][]byte
	trustDomains []spiffeid.TrustDomain
	roots        *x509.CertPool
}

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

	extraGen       uint64
	extraFederated map[spiffeid.TrustDomain][][]byte
	fedCache       map[spiffeid.TrustDomain]cachedTrustBundle
	allRootsCache  *cachedAllRoots
}

// NewX509Source returns a cached go-spiffe adapter for source.
func NewX509Source(ctx context.Context, source Source) *X509Source {
	return &X509Source{Context: ctx, Source: source}
}

// SetFederatedBundles replaces dynamically injected federated trust bundles
// (for example, bundles projected from signed control-plane plans).
// Any bundle keyed by the local workload trust domain is ignored on resolution
// so the local SVID bundle remains strictly authoritative.
func (s *X509Source) SetFederatedBundles(bundles map[spiffeid.TrustDomain][][]byte) {
	cloned := CloneFederatedBundles(bundles)
	s.mu.Lock()
	defer s.mu.Unlock()
	if sameFederatedMap(s.extraFederated, cloned) {
		return
	}
	for td, oldDER := range s.extraFederated {
		newDER, ok := cloned[td]
		if !ok || !sameDERList(oldDER, newDER) {
			delete(s.fedCache, td)
		}
	}
	for td := range cloned {
		if _, existed := s.extraFederated[td]; !existed {
			delete(s.fedCache, td)
		}
	}
	s.extraFederated = cloned
	s.extraGen++
	s.allRootsCache = nil
}

func (s *X509Source) snapshotExtraFederated() (map[spiffeid.TrustDomain][][]byte, uint64) {
	s.mu.RLock()
	extra := s.extraFederated
	gen := s.extraGen
	s.mu.RUnlock()
	return extra, gen
}

func (s *X509Source) GetX509SVID() (*x509svid.SVID, error) {
	if s == nil || s.Source == nil {
		return nil, ErrInvalidSVID
	}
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
// local trust bundle only, reparsing only when the raw bundle DER bytes change.
func (s *X509Source) BundlePool() (*x509.CertPool, SVID, error) {
	if s == nil || s.Source == nil {
		return nil, SVID{}, ErrInvalidSVID
	}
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

// FederatedTrustDomains returns the sorted list of currently active foreign
// trust domains configured on either the underlying Source or SetFederatedBundles.
func (s *X509Source) FederatedTrustDomains() ([]spiffeid.TrustDomain, error) {
	if s == nil || s.Source == nil {
		return nil, ErrInvalidSVID
	}
	material, err := s.Source.GetSVID(s.Context)
	if err != nil {
		return nil, err
	}
	localTD := material.ID.TrustDomain()
	if localTD.IsZero() {
		return nil, ErrInvalidSVID
	}
	extra, _ := s.snapshotExtraFederated()
	fedTDs, _, err := collectFederatedDER(localTD, material.FederatedBundles, extra)
	if err != nil {
		return nil, err
	}
	return fedTDs, nil
}

// AllRoots returns the cached union CertPool of the local trust bundle plus all
// active federated trust bundles, the trusted domain list [local, fed1, ...]
// with federated domains sorted lexicographically, and the current SVID material.
func (s *X509Source) AllRoots() (*x509.CertPool, []spiffeid.TrustDomain, SVID, error) {
	if s == nil || s.Source == nil {
		return nil, nil, SVID{}, ErrInvalidSVID
	}
	material, err := s.Source.GetSVID(s.Context)
	if err != nil {
		return nil, nil, SVID{}, err
	}
	localTD := material.ID.TrustDomain()
	if localTD.IsZero() {
		return nil, nil, SVID{}, ErrInvalidSVID
	}
	if len(material.Bundle) == 0 {
		return nil, nil, SVID{}, ErrMissingTrustBundle
	}
	extra, snapGen := s.snapshotExtraFederated()
	fedTDs, fedDERs, err := collectFederatedDER(localTD, material.FederatedBundles, extra)
	if err != nil {
		return nil, nil, SVID{}, err
	}

	s.mu.RLock()
	if c := s.allRootsCache; c != nil &&
		c.localTD == localTD &&
		sameDERList(c.localDER, material.Bundle) &&
		slices.Equal(c.fedTDs, fedTDs) &&
		sameDERMatrix(c.fedDER, fedDERs) {
		roots := c.roots
		tds := slices.Clone(c.trustDomains)
		s.mu.RUnlock()
		return roots, tds, material, nil
	}
	s.mu.RUnlock()

	localBundle, _, err := s.rootsForMaterial(localTD, material.Bundle)
	if err != nil {
		return nil, nil, SVID{}, err
	}
	unionRoots := x509.NewCertPool()
	for _, cert := range localBundle.X509Authorities() {
		unionRoots.AddCert(cert)
	}
	for i, td := range fedTDs {
		fedBundle, _, err := s.rootsForFederated(td, fedDERs[i])
		if err != nil {
			return nil, nil, SVID{}, err
		}
		for _, cert := range fedBundle.X509Authorities() {
			unionRoots.AddCert(cert)
		}
	}

	trustDomains := make([]spiffeid.TrustDomain, 0, 1+len(fedTDs))
	trustDomains = append(trustDomains, localTD)
	trustDomains = append(trustDomains, fedTDs...)

	clonedFedDER := make([][][]byte, len(fedDERs))
	for i, derList := range fedDERs {
		clonedFedDER[i] = CloneCertChain(derList)
	}
	next := &cachedAllRoots{
		localTD:      localTD,
		localDER:     CloneCertChain(material.Bundle),
		fedTDs:       slices.Clone(fedTDs),
		fedDER:       clonedFedDER,
		trustDomains: trustDomains,
		roots:        unionRoots,
	}

	s.mu.Lock()
	if s.extraGen == snapGen {
		s.allRootsCache = next
	}
	s.mu.Unlock()
	return unionRoots, slices.Clone(trustDomains), material, nil
}

func (s *X509Source) bundleAndRoots(td spiffeid.TrustDomain) (*x509bundle.Bundle, *x509.CertPool, SVID, error) {
	if s == nil || s.Source == nil {
		return nil, nil, SVID{}, ErrInvalidSVID
	}
	if td.IsZero() {
		return nil, nil, SVID{}, ErrTrustDomainMismatch
	}
	material, err := s.Source.GetSVID(s.Context)
	if err != nil {
		return nil, nil, SVID{}, err
	}
	localTD := material.ID.TrustDomain()
	if localTD.IsZero() {
		return nil, nil, SVID{}, ErrInvalidSVID
	}
	if td == localTD {
		bundle, roots, err := s.rootsForMaterial(localTD, material.Bundle)
		if err != nil {
			return nil, nil, SVID{}, err
		}
		return bundle, roots, material, nil
	}
	extra, _ := s.snapshotExtraFederated()
	combined := combineDER(material.FederatedBundles[td], extra[td])
	if len(combined) == 0 {
		return nil, nil, SVID{}, ErrTrustDomainMismatch
	}
	bundle, roots, err := s.rootsForFederated(td, combined)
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

	certs, roots, err := parseBundleDER(rawBundle)
	if err != nil {
		return nil, nil, err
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

func (s *X509Source) rootsForFederated(td spiffeid.TrustDomain, rawBundle [][]byte) (*x509bundle.Bundle, *x509.CertPool, error) {
	if len(rawBundle) == 0 {
		return nil, nil, ErrMissingTrustBundle
	}
	s.mu.RLock()
	if entry, ok := s.fedCache[td]; ok && entry.bundle != nil && entry.roots != nil && sameDERList(entry.der, rawBundle) {
		bundle, roots := entry.bundle, entry.roots
		s.mu.RUnlock()
		return bundle, roots, nil
	}
	s.mu.RUnlock()

	certs, roots, err := parseBundleDER(rawBundle)
	if err != nil {
		return nil, nil, err
	}
	bundle := x509bundle.FromX509Authorities(td, certs)

	s.mu.Lock()
	if s.fedCache == nil {
		s.fedCache = make(map[spiffeid.TrustDomain]cachedTrustBundle)
	}
	s.fedCache[td] = cachedTrustBundle{
		der:    CloneCertChain(rawBundle),
		bundle: bundle,
		roots:  roots,
	}
	s.mu.Unlock()
	return bundle, roots, nil
}

func collectFederatedDER(
	localTD spiffeid.TrustDomain,
	fromMaterial map[spiffeid.TrustDomain][][]byte,
	fromExtra map[spiffeid.TrustDomain][][]byte,
) ([]spiffeid.TrustDomain, [][][]byte, error) {
	if len(fromMaterial) == 0 && len(fromExtra) == 0 {
		return nil, nil, nil
	}
	seen := make(map[spiffeid.TrustDomain]struct{}, len(fromMaterial)+len(fromExtra))
	for td := range fromMaterial {
		if td.IsZero() {
			return nil, nil, ErrInvalidSVID
		}
		if td == localTD {
			continue
		}
		seen[td] = struct{}{}
	}
	for td := range fromExtra {
		if td.IsZero() {
			return nil, nil, ErrInvalidSVID
		}
		if td == localTD {
			continue
		}
		seen[td] = struct{}{}
	}
	if len(seen) == 0 {
		return nil, nil, nil
	}
	tds := make([]spiffeid.TrustDomain, 0, len(seen))
	for td := range seen {
		tds = append(tds, td)
	}
	slices.SortFunc(tds, func(a, b spiffeid.TrustDomain) int {
		return strings.Compare(a.String(), b.String())
	})
	ders := make([][][]byte, len(tds))
	for i, td := range tds {
		combined := combineDER(fromMaterial[td], fromExtra[td])
		if len(combined) == 0 {
			return nil, nil, ErrMissingTrustBundle
		}
		ders[i] = combined
	}
	return tds, ders, nil
}

func combineDER(a, b [][]byte) [][]byte {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	out := make([][]byte, 0, len(a)+len(b))
	appendUnique := func(list [][]byte) {
		for _, der := range list {
			dup := false
			for _, existing := range out {
				if bytes.Equal(existing, der) {
					dup = true
					break
				}
			}
			if !dup {
				out = append(out, der)
			}
		}
	}
	appendUnique(a)
	appendUnique(b)
	return out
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

func sameDERMatrix(a, b [][][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !sameDERList(a[i], b[i]) {
			return false
		}
	}
	return true
}

func sameFederatedMap(a, b map[spiffeid.TrustDomain][][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for td, aDER := range a {
		bDER, ok := b[td]
		if !ok || !sameDERList(aDER, bDER) {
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
