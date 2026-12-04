package workloadapi

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

type fileStamp struct {
	info    os.FileInfo
	modTime time.Time
	size    int64
}

type federatedFileStamp struct {
	path  string
	stamp fileStamp
}

func statFile(path string) (fileStamp, error) {
	if path == "" {
		return fileStamp{}, nil
	}
	info, err := os.Stat(path)
	if err != nil {
		return fileStamp{}, err
	}
	return fileStamp{info: info, modTime: info.ModTime(), size: info.Size()}, nil
}

func sameFileStamp(a, b fileStamp) bool {
	if a.info == nil || b.info == nil {
		return a.info == nil && b.info == nil
	}
	return a.size == b.size && a.modTime.Equal(b.modTime) && os.SameFile(a.info, b.info)
}

func statFederatedFiles(paths map[spiffeid.TrustDomain]string) ([]spiffeid.TrustDomain, map[spiffeid.TrustDomain]federatedFileStamp, error) {
	if len(paths) == 0 {
		return nil, nil, nil
	}
	tds := make([]spiffeid.TrustDomain, 0, len(paths))
	for td := range paths {
		tds = append(tds, td)
	}
	slices.SortFunc(tds, func(a, b spiffeid.TrustDomain) int {
		return strings.Compare(a.String(), b.String())
	})
	stamps := make(map[spiffeid.TrustDomain]federatedFileStamp, len(tds))
	for _, td := range tds {
		if td.IsZero() {
			return nil, nil, spiffe.ErrInvalidSVID
		}
		path := paths[td]
		if path == "" {
			return nil, nil, errors.Join(spiffe.ErrInvalidSVID, spiffe.ErrMissingTrustBundle)
		}
		stamp, err := statFile(path)
		if err != nil {
			return nil, nil, err
		}
		stamps[td] = federatedFileStamp{path: path, stamp: stamp}
	}
	return tds, stamps, nil
}

func sameFederatedFileStamps(a, b map[spiffeid.TrustDomain]federatedFileStamp) bool {
	if len(a) != len(b) {
		return false
	}
	for td, av := range a {
		bv, ok := b[td]
		if !ok || av.path != bv.path || !sameFileStamp(av.stamp, bv.stamp) {
			return false
		}
	}
	return true
}

// FileSource reads SVID material from PEM files with os.Stat (mtime + size +
// file identity) caching so unchanged files are not reread or reparsed on every
// handshake, while rotations are observed immediately.
type FileSource struct {
	CertPath             string
	KeyPath              string
	BundlePath           string
	FederatedBundlePaths map[spiffeid.TrustDomain]string
	TrustDomain          spiffeid.TrustDomain

	mu              sync.RWMutex
	valid           bool
	certStamp       fileStamp
	keyStamp        fileStamp
	bundleStamp     fileStamp
	fedBundleStamps map[spiffeid.TrustDomain]federatedFileStamp
	cached          spiffe.SVID
}

// GetSVID satisfies spiffe.Source.
func (s *FileSource) GetSVID(ctx context.Context) (spiffe.SVID, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return spiffe.SVID{}, err
		}
	}
	certStamp, err := statFile(s.CertPath)
	if err != nil {
		return spiffe.SVID{}, err
	}
	keyStamp, err := statFile(s.KeyPath)
	if err != nil {
		return spiffe.SVID{}, err
	}
	bundleStamp, err := statFile(s.BundlePath)
	if err != nil {
		return spiffe.SVID{}, err
	}
	_, fedStamps, err := statFederatedFiles(s.FederatedBundlePaths)
	if err != nil {
		return spiffe.SVID{}, err
	}

	s.mu.RLock()
	if s.valid &&
		sameFileStamp(s.certStamp, certStamp) &&
		sameFileStamp(s.keyStamp, keyStamp) &&
		sameFileStamp(s.bundleStamp, bundleStamp) &&
		sameFederatedFileStamps(s.fedBundleStamps, fedStamps) {
		svid := s.cached
		s.mu.RUnlock()
		return svid, nil
	}
	s.mu.RUnlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	certStamp, err = statFile(s.CertPath)
	if err != nil {
		return spiffe.SVID{}, err
	}
	keyStamp, err = statFile(s.KeyPath)
	if err != nil {
		return spiffe.SVID{}, err
	}
	bundleStamp, err = statFile(s.BundlePath)
	if err != nil {
		return spiffe.SVID{}, err
	}
	fedTDs, fedStamps, err := statFederatedFiles(s.FederatedBundlePaths)
	if err != nil {
		return spiffe.SVID{}, err
	}
	if s.valid &&
		sameFileStamp(s.certStamp, certStamp) &&
		sameFileStamp(s.keyStamp, keyStamp) &&
		sameFileStamp(s.bundleStamp, bundleStamp) &&
		sameFederatedFileStamps(s.fedBundleStamps, fedStamps) {
		return s.cached, nil
	}

	certPEM, err := os.ReadFile(s.CertPath)
	if err != nil {
		return spiffe.SVID{}, err
	}
	keyPEM, err := os.ReadFile(s.KeyPath)
	if err != nil {
		return spiffe.SVID{}, err
	}
	var bundlePEM []byte
	if s.BundlePath != "" {
		bundlePEM, err = os.ReadFile(s.BundlePath)
		if err != nil {
			return spiffe.SVID{}, err
		}
	}
	var fedBundlesPEM map[spiffeid.TrustDomain][]byte
	if len(fedTDs) > 0 {
		fedBundlesPEM = make(map[spiffeid.TrustDomain][]byte, len(fedTDs))
		for _, td := range fedTDs {
			data, err := os.ReadFile(fedStamps[td].path)
			if err != nil {
				return spiffe.SVID{}, err
			}
			fedBundlesPEM[td] = data
		}
	}
	svid, err := SVIDFromMaterial(X509SVIDMaterial{
		CertChainPEM:        certPEM,
		KeyPEM:              keyPEM,
		BundlePEM:           bundlePEM,
		FederatedBundlesPEM: fedBundlesPEM,
	}, s.TrustDomain)
	if err != nil {
		return spiffe.SVID{}, err
	}
	s.certStamp = certStamp
	s.keyStamp = keyStamp
	s.bundleStamp = bundleStamp
	s.fedBundleStamps = fedStamps
	s.cached = svid
	s.valid = true
	return svid, nil
}
