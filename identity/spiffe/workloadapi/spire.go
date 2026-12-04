package workloadapi

import (
	"context"
	"github.com/fastabc/fastmesh/identity/spiffe"
	gospiffex509bundle "github.com/spiffe/go-spiffe/v2/bundle/x509bundle"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	gospiffeworkloadapi "github.com/spiffe/go-spiffe/v2/workloadapi"
	"sync"
)

// SPIRESource fetches X.509 SVIDs from the SPIRE Agent Workload API.
type SPIRESource struct {
	mu     sync.Mutex
	source *gospiffeworkloadapi.X509Source

	Addr                  string
	TrustDomain           spiffeid.TrustDomain
	FederatedTrustDomains []spiffeid.TrustDomain
}

// Start waits for initial credentials. ctx bounds initialization only; the
// owner must Close the source after all nodes using it have stopped.
func (s *SPIRESource) Start(ctx context.Context) error {
	_, err := s.GetSVID(ctx)
	return err
}

// GetSVID satisfies spiffe.Source.
func (s *SPIRESource) GetSVID(ctx context.Context) (spiffe.SVID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return spiffe.SVID{}, err
	}
	if s.source == nil {
		opts := []gospiffeworkloadapi.ClientOption{}
		if s.Addr != "" {
			opts = append(opts, gospiffeworkloadapi.WithAddr(s.Addr))
		}
		source, err := gospiffeworkloadapi.NewX509Source(ctx, gospiffeworkloadapi.WithClientOptions(opts...))
		if err != nil {
			return spiffe.SVID{}, err
		}
		s.source = source
	}
	svid, err := s.source.GetX509SVID()
	if err != nil {
		return spiffe.SVID{}, err
	}
	localTD := svid.ID.TrustDomain()
	bundle, err := s.source.GetX509BundleForTrustDomain(localTD)
	if err != nil {
		return spiffe.SVID{}, err
	}
	bundles := make([]*gospiffex509bundle.Bundle, 0, 1+len(s.FederatedTrustDomains))
	bundles = append(bundles, bundle)
	if len(s.FederatedTrustDomains) > 0 {
		seen := make(map[spiffeid.TrustDomain]struct{}, 1+len(s.FederatedTrustDomains))
		seen[localTD] = struct{}{}
		for _, td := range s.FederatedTrustDomains {
			if td.IsZero() {
				return spiffe.SVID{}, spiffe.ErrInvalidSVID
			}
			if _, ok := seen[td]; ok {
				continue
			}
			seen[td] = struct{}{}
			fedBundle, err := s.source.GetX509BundleForTrustDomain(td)
			if err != nil {
				return spiffe.SVID{}, err
			}
			bundles = append(bundles, fedBundle)
		}
	}
	return SVIDFromGoSpiffeWithBundle(svid, gospiffex509bundle.NewSet(bundles...), s.TrustDomain)
}

// Close releases the Workload API watch owned by this source.
func (s *SPIRESource) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.source == nil {
		return nil
	}
	err := s.source.Close()
	s.source = nil
	return err
}
