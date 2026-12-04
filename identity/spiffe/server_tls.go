package spiffe

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/spiffetls/tlsconfig"
)

var ErrMissingTrustBundle = errors.New("spiffe: serve identity missing trust bundle")

// ServerTLSConfig observes the identity source on every handshake, caching the
// parsed root pool and derived tls.Config keyed by raw local and federated
// bundle DER bytes so repeated handshakes avoid reparsing while reflecting
// rotations immediately. Standard chain verification is retained so HTTPS
// handlers receive VerifiedChains.
func ServerTLSConfig(ctx context.Context, source Source, trustDomain string, optional bool) (*tls.Config, error) {
	if source == nil {
		return nil, ErrInvalidSVID
	}
	return ServerTLSConfigFromX509Source(NewX509Source(ctx, source), trustDomain, optional)
}

// ServerTLSConfigFromX509Source builds an mTLS server tls.Config backed by an
// existing X509Source so dynamic SetFederatedBundles updates take effect
// immediately on the next handshake.
func ServerTLSConfigFromX509Source(native *X509Source, trustDomain string, optional bool) (*tls.Config, error) {
	if native == nil || native.Source == nil {
		return nil, ErrInvalidSVID
	}

	type cachedServerConfig struct {
		td           spiffeid.TrustDomain
		trustDomains []spiffeid.TrustDomain
		roots        *x509.CertPool
		getCertPtr   uintptr
		nextProtos   []string
		tlsCfg       *tls.Config
	}
	var (
		mu     sync.RWMutex
		cached *cachedServerConfig
	)

	build := func(getCert func(*tls.ClientHelloInfo) (*tls.Certificate, error), nextProtos []string) (*tls.Config, error) {
		roots, trustDomains, svid, err := native.AllRoots()
		if err != nil {
			return nil, err
		}
		td := svid.ID.TrustDomain()
		if td.IsZero() {
			return nil, ErrInvalidSVID
		}
		if trustDomain != "" && td.String() != trustDomain {
			return nil, ErrTrustDomainMismatch
		}
		getCertPtr := reflect.ValueOf(getCert).Pointer()

		mu.RLock()
		if cached != nil &&
			cached.td == td &&
			cached.roots == roots &&
			cached.getCertPtr == getCertPtr &&
			slices.Equal(cached.nextProtos, nextProtos) &&
			slices.Equal(cached.trustDomains, trustDomains) {
			hit := cached.tlsCfg
			mu.RUnlock()
			return hit, nil
		}
		mu.RUnlock()

		authorizer := authorizeTrustDomains(trustDomains)
		fresh := tlsconfig.MTLSServerConfig(native, native, authorizer)
		if getCert != nil {
			fresh.GetCertificate = getCert
		}
		fresh.NextProtos = slices.Clone(nextProtos)
		fresh.ClientCAs = roots
		fresh.ClientAuth = tls.RequireAndVerifyClientCert
		if optional {
			fresh.ClientAuth = tls.VerifyClientCertIfGiven
			verify := fresh.VerifyPeerCertificate
			fresh.VerifyPeerCertificate = func(raw [][]byte, chains [][]*x509.Certificate) error {
				if len(raw) == 0 {
					return nil
				}
				return verify(raw, chains)
			}
		}

		mu.Lock()
		cached = &cachedServerConfig{
			td:           td,
			trustDomains: slices.Clone(trustDomains),
			roots:        roots,
			getCertPtr:   reflect.ValueOf(fresh.GetCertificate).Pointer(),
			nextProtos:   slices.Clone(nextProtos),
			tlsCfg:       fresh,
		}
		mu.Unlock()
		return fresh, nil
	}

	cfg, err := build(nil, []string{"h2", "http/1.1"})
	if err != nil {
		return nil, err
	}
	// Return a top-level shell so callers may customize cfg.GetCertificate or
	// cfg.NextProtos after construction without mutating the cached config.
	outer := cfg.Clone()
	outer.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		return build(outer.GetCertificate, outer.NextProtos)
	}
	return outer, nil
}

func authorizeTrustDomains(allowed []spiffeid.TrustDomain) tlsconfig.Authorizer {
	if len(allowed) == 1 {
		return tlsconfig.AuthorizeMemberOf(allowed[0])
	}
	set := make(map[spiffeid.TrustDomain]struct{}, len(allowed))
	for _, td := range allowed {
		set[td] = struct{}{}
	}
	return func(id spiffeid.ID, _ [][]*x509.Certificate) error {
		if _, ok := set[id.TrustDomain()]; ok {
			return nil
		}
		return fmt.Errorf("%w: unexpected trust domain %q", ErrTrustDomainMismatch, id.TrustDomain())
	}
}
