package workloadapi

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"slices"
	"strings"

	"github.com/fastabc/fastmesh/identity/spiffe"
	gospiffex509bundle "github.com/spiffe/go-spiffe/v2/bundle/x509bundle"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	gospiffex509svid "github.com/spiffe/go-spiffe/v2/svid/x509svid"
)

var ErrInvalidKeyPEM = errors.New("workloadapi: invalid key pem")

// SVIDFromGoSpiffe converts a go-spiffe X.509 SVID into the fastmesh
// SVID shape.
func SVIDFromGoSpiffe(in *gospiffex509svid.SVID, trustDomain spiffeid.TrustDomain) (spiffe.SVID, error) {
	if in == nil || len(in.Certificates) == 0 || in.ID.IsZero() {
		return spiffe.SVID{}, spiffe.ErrInvalidSVID
	}
	if !trustDomain.IsZero() && in.ID.TrustDomain() != trustDomain {
		return spiffe.SVID{}, spiffe.ErrTrustDomainMismatch
	}
	chain := make([][]byte, 0, len(in.Certificates))
	for _, cert := range in.Certificates {
		chain = append(chain, append([]byte(nil), cert.Raw...))
	}
	return spiffe.SVID{
		ID:        in.ID,
		NotBefore: in.Certificates[0].NotBefore,
		NotAfter:  in.Certificates[0].NotAfter,
		CertChain: chain,
		Key:       in.PrivateKey,
	}, nil
}

// SVIDFromGoSpiffeWithBundle converts a go-spiffe SVID and bundle set into
// fastmesh SVID representation, populating both the local Bundle and any
// non-local FederatedBundles with non-empty X.509 authorities.
func SVIDFromGoSpiffeWithBundle(in *gospiffex509svid.SVID, bundles *gospiffex509bundle.Set, trustDomain spiffeid.TrustDomain) (spiffe.SVID, error) {
	svid, err := SVIDFromGoSpiffe(in, trustDomain)
	if err != nil {
		return spiffe.SVID{}, err
	}
	if bundles == nil {
		return svid, nil
	}
	localTD := svid.ID.TrustDomain()
	if bundle, ok := bundles.Get(localTD); ok {
		for _, cert := range bundle.X509Authorities() {
			svid.Bundle = append(svid.Bundle, append([]byte(nil), cert.Raw...))
		}
	}
	for _, bundle := range bundles.Bundles() {
		if bundle == nil {
			continue
		}
		td := bundle.TrustDomain()
		if td.IsZero() || td == localTD {
			continue
		}
		authorities := bundle.X509Authorities()
		if len(authorities) == 0 {
			continue
		}
		if svid.FederatedBundles == nil {
			svid.FederatedBundles = make(map[spiffeid.TrustDomain][][]byte)
		}
		ders := make([][]byte, 0, len(authorities))
		for _, cert := range authorities {
			ders = append(ders, append([]byte(nil), cert.Raw...))
		}
		svid.FederatedBundles[td] = ders
	}
	return svid, nil
}

// SVIDFromMaterial validates Workload API material and returns an SVID.
func SVIDFromMaterial(material X509SVIDMaterial, trustDomain spiffeid.TrustDomain) (spiffe.SVID, error) {
	key, err := ParsePrivateKeyPEM(material.KeyPEM)
	if err != nil {
		return spiffe.SVID{}, err
	}
	roots, bundle, err := certPoolFromPEM(material.BundlePEM)
	if err != nil {
		return spiffe.SVID{}, err
	}
	svid, err := spiffe.X509SVIDFromPEM(material.CertChainPEM, key, spiffe.VerifyOptions{
		TrustDomain: trustDomain,
		Roots:       roots,
	})
	if err != nil {
		return spiffe.SVID{}, err
	}
	svid.Bundle = bundle
	if len(material.FederatedBundlesPEM) > 0 {
		tds := make([]spiffeid.TrustDomain, 0, len(material.FederatedBundlesPEM))
		for td := range material.FederatedBundlesPEM {
			tds = append(tds, td)
		}
		slices.SortFunc(tds, func(a, b spiffeid.TrustDomain) int {
			return strings.Compare(a.String(), b.String())
		})
		localTD := svid.ID.TrustDomain()
		for _, td := range tds {
			if td.IsZero() {
				return spiffe.SVID{}, spiffe.ErrInvalidSVID
			}
			fedPEM := material.FederatedBundlesPEM[td]
			if len(fedPEM) == 0 {
				return spiffe.SVID{}, errors.Join(spiffe.ErrInvalidSVID, spiffe.ErrMissingTrustBundle)
			}
			_, fedBundle, err := certPoolFromPEM(fedPEM)
			if err != nil {
				return spiffe.SVID{}, err
			}
			if td == localTD {
				continue
			}
			if svid.FederatedBundles == nil {
				svid.FederatedBundles = make(map[spiffeid.TrustDomain][][]byte, len(tds))
			}
			svid.FederatedBundles[td] = fedBundle
		}
	}
	return svid, nil
}

// ParsePrivateKeyPEM parses PKCS#8, PKCS#1 RSA, or SEC1 EC private keys.
func ParsePrivateKeyPEM(keyPEM []byte) (crypto.Signer, error) {
	block, _ := pem.Decode(keyPEM)
	if block == nil {
		return nil, ErrInvalidKeyPEM
	}
	if key, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		return signerFromKey(key)
	}
	if key, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return key, nil
	}
	if key, err := x509.ParseECPrivateKey(block.Bytes); err == nil {
		return key, nil
	}
	return nil, ErrInvalidKeyPEM
}

func signerFromKey(key any) (crypto.Signer, error) {
	switch k := key.(type) {
	case *rsa.PrivateKey:
		return k, nil
	case *ecdsa.PrivateKey:
		return k, nil
	case ed25519.PrivateKey:
		return k, nil
	default:
		return nil, ErrInvalidKeyPEM
	}
}

func certPoolFromPEM(bundlePEM []byte) (*x509.CertPool, [][]byte, error) {
	if len(bundlePEM) == 0 {
		return nil, nil, nil
	}
	var bundle [][]byte
	rest := bundlePEM
	for {
		block, next := pem.Decode(rest)
		if block == nil {
			break
		}
		rest = next
		if block.Type != "CERTIFICATE" {
			continue
		}
		bundle = append(bundle, append([]byte(nil), block.Bytes...))
	}
	if len(bundle) == 0 {
		return nil, nil, spiffe.ErrInvalidSVID
	}
	roots, err := spiffe.BundlePool(spiffe.SVID{Bundle: bundle})
	if err != nil {
		return nil, nil, errors.Join(spiffe.ErrInvalidSVID, err)
	}
	return roots, bundle, nil
}
