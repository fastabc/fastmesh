package spiffe

import (
	"crypto/x509"
	"slices"
	"strings"

	"github.com/spiffe/go-spiffe/v2/bundle/x509bundle"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// BundlePool builds roots from the SVID's local DER trust bundle and rejects
// partial or absent trust material rather than silently accepting only valid entries.
func BundlePool(svid SVID) (*x509.CertPool, error) {
	_, roots, err := parseBundleDER(svid.Bundle)
	if err != nil {
		return nil, err
	}
	return roots, nil
}

// BundleSet builds an x509bundle.Set containing svid.ID.TrustDomain() (strictly
// from svid.Bundle) plus every foreign trust domain in svid.FederatedBundles.
// It fails closed on a zero local or federated trust domain, empty bundle slice,
// or malformed DER certificate. Any entry in FederatedBundles keyed by the
// local trust domain is ignored so svid.Bundle remains strictly authoritative.
func BundleSet(svid SVID) (*x509bundle.Set, error) {
	localTD := svid.ID.TrustDomain()
	if localTD.IsZero() {
		return nil, ErrInvalidSVID
	}
	localCerts, _, err := parseBundleDER(svid.Bundle)
	if err != nil {
		return nil, err
	}
	set := x509bundle.NewSet(x509bundle.FromX509Authorities(localTD, localCerts))
	if len(svid.FederatedBundles) == 0 {
		return set, nil
	}
	tds := make([]spiffeid.TrustDomain, 0, len(svid.FederatedBundles))
	for td := range svid.FederatedBundles {
		tds = append(tds, td)
	}
	slices.SortFunc(tds, func(a, b spiffeid.TrustDomain) int {
		return strings.Compare(a.String(), b.String())
	})
	for _, td := range tds {
		if td.IsZero() {
			return nil, ErrInvalidSVID
		}
		if td == localTD {
			continue
		}
		certs, _, err := parseBundleDER(svid.FederatedBundles[td])
		if err != nil {
			return nil, err
		}
		set.Add(x509bundle.FromX509Authorities(td, certs))
	}
	return set, nil
}

// CloneFederatedBundles returns a deep copy of a trust-domain keyed DER bundle map.
func CloneFederatedBundles(in map[spiffeid.TrustDomain][][]byte) map[spiffeid.TrustDomain][][]byte {
	if in == nil {
		return nil
	}
	out := make(map[spiffeid.TrustDomain][][]byte, len(in))
	for td, bundle := range in {
		out[td] = CloneCertChain(bundle)
	}
	return out
}

func parseBundleDER(raw [][]byte) ([]*x509.Certificate, *x509.CertPool, error) {
	if len(raw) == 0 {
		return nil, nil, ErrMissingTrustBundle
	}
	certs := make([]*x509.Certificate, 0, len(raw))
	roots := x509.NewCertPool()
	for _, der := range raw {
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			return nil, nil, err
		}
		certs = append(certs, cert)
		roots.AddCert(cert)
	}
	return certs, roots, nil
}
