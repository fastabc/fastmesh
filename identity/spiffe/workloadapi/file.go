package workloadapi

import (
	"context"
	"os"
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

// FileSource reads SVID material from PEM files with os.Stat (mtime + size +
// file identity) caching so unchanged files are not reread or reparsed on every
// handshake, while rotations are observed immediately.
type FileSource struct {
	CertPath    string
	KeyPath     string
	BundlePath  string
	TrustDomain spiffeid.TrustDomain

	mu          sync.RWMutex
	valid       bool
	certStamp   fileStamp
	keyStamp    fileStamp
	bundleStamp fileStamp
	cached      spiffe.SVID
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

	s.mu.RLock()
	if s.valid &&
		sameFileStamp(s.certStamp, certStamp) &&
		sameFileStamp(s.keyStamp, keyStamp) &&
		sameFileStamp(s.bundleStamp, bundleStamp) {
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
	if s.valid &&
		sameFileStamp(s.certStamp, certStamp) &&
		sameFileStamp(s.keyStamp, keyStamp) &&
		sameFileStamp(s.bundleStamp, bundleStamp) {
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
	svid, err := SVIDFromMaterial(X509SVIDMaterial{
		CertChainPEM: certPEM,
		KeyPEM:       keyPEM,
		BundlePEM:    bundlePEM,
	}, s.TrustDomain)
	if err != nil {
		return spiffe.SVID{}, err
	}
	s.certStamp = certStamp
	s.keyStamp = keyStamp
	s.bundleStamp = bundleStamp
	s.cached = svid
	s.valid = true
	return svid, nil
}
