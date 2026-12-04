// Package enrollment defines the managed enrollment HTTPS exchange.
package enrollment

import (
	"bytes"
	"crypto"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

const MaxRequestSize = 16 << 10
const MaxResponseSize = 256 << 10

type Request struct {
	Token        string            `json:"token,omitempty"`
	NodeID       string            `json:"node_id,omitempty"`
	CSR          []byte            `json:"csr"`
	Labels       map[string]string `json:"labels,omitempty"`
	Capabilities []string          `json:"capabilities,omitempty"`
	NodeVersion  string            `json:"node_version,omitempty"`
	Runtime      string            `json:"runtime,omitempty"`
}

type Response struct {
	NodeID               string   `json:"node_id"`
	Tenant               string   `json:"tenant"`
	TrustDomain          string   `json:"trust_domain"`
	Controllers          []string `json:"controllers"`
	AllowedControllerIDs []string `json:"allowed_controller_ids"`
	Chain                [][]byte `json:"chain"`
	Bundle               [][]byte `json:"bundle"`
}

func KeyID(spki []byte) string {
	sum := sha256.Sum256(spki)
	return hex.EncodeToString(sum[:])
}

func KeyIDFromPublicKey(pub crypto.PublicKey) (string, error) {
	spki, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		return "", err
	}
	return KeyID(spki), nil
}

// VerifyChain binds a mesh leaf to a key and trust domain. A mesh workload
// uses its SVID as both client and server.
func VerifyChain(chain, bundle [][]byte, key crypto.PublicKey, domain string) (*x509.Certificate, spiffeid.ID, error) {
	if len(chain) == 0 || len(chain) > 8 || len(bundle) > 32 {
		return nil, spiffeid.ID{}, spiffe.ErrInvalidSVID
	}
	total := 0
	for _, certs := range [][][]byte{chain, bundle} {
		for _, der := range certs {
			total += len(der)
		}
	}
	if total > MaxResponseSize/2 {
		return nil, spiffeid.ID{}, spiffe.ErrInvalidSVID
	}
	td, err := spiffeid.TrustDomainFromString(domain)
	if err != nil {
		return nil, spiffeid.ID{}, spiffe.ErrInvalidSVID
	}
	certs, err := spiffe.ParseCertChain(chain)
	if err != nil {
		return nil, spiffeid.ID{}, err
	}
	if key != nil {
		expected, err := x509.MarshalPKIXPublicKey(key)
		if err != nil || !bytes.Equal(certs[0].RawSubjectPublicKeyInfo, expected) {
			return nil, spiffeid.ID{}, spiffe.ErrInvalidSVID
		}
	}
	roots, err := spiffe.BundlePool(spiffe.SVID{Bundle: bundle})
	if err != nil {
		return nil, spiffeid.ID{}, err
	}
	id, _, err := spiffe.VerifySVIDChain(certs, spiffe.VerifyOptions{
		TrustDomain:       td,
		Roots:             roots,
		RequiredKeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
	})
	if err != nil {
		return nil, spiffeid.ID{}, err
	}
	return certs[0], id, nil
}
