package node

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/x509"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/node/state"
	"github.com/fastabc/fastmesh/internal/protocol/enrollment"
)

type enrollmentRecord struct {
	Key        []byte               `json:"key"`
	PendingKey []byte               `json:"pending_key,omitempty"`
	Response   *enrollment.Response `json:"response,omitempty"`
}

type cachedEnrollment struct {
	info    os.FileInfo
	modTime time.Time
	size    int64
	svid    spiffe.SVID
}

func (c *cachedEnrollment) matches(info os.FileInfo) bool {
	return c != nil && os.SameFile(c.info, info) && c.modTime.Equal(info.ModTime()) && c.size == info.Size()
}

type enrollmentSource struct {
	dir    string
	mu     sync.RWMutex
	cached *cachedEnrollment
}

func (s *enrollmentSource) GetSVID(context.Context) (spiffe.SVID, error) {
	info, err := state.StatEnrollmentIdentity(s.dir)
	if err != nil {
		return spiffe.SVID{}, err
	}
	s.mu.RLock()
	if s.cached.matches(info) {
		svid := s.cached.svid
		s.mu.RUnlock()
		return svid, nil
	}
	s.mu.RUnlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cached.matches(info) {
		return s.cached.svid, nil
	}
	record, err := loadEnrollment(s.dir)
	if err != nil {
		return spiffe.SVID{}, err
	}
	svid, err := record.svid()
	if err != nil {
		return spiffe.SVID{}, err
	}
	s.cached = &cachedEnrollment{info: info, modTime: info.ModTime(), size: info.Size(), svid: svid}
	return svid, nil
}

func enrollmentDir(stateDir string) string {
	return filepath.Join(stateDir, "enrollment-identity")
}

func loadEnrollment(dir string) (enrollmentRecord, error) {
	data, err := state.ReadEnrollmentIdentity(dir)
	if err != nil {
		return enrollmentRecord{}, err
	}
	var record enrollmentRecord
	err = json.Unmarshal(data, &record)
	return record, err
}

func saveEnrollment(st *state.Store, record enrollmentRecord) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return st.SaveEnrollmentIdentity(data)
}

func parseEnrollmentKey(raw []byte) (crypto.Signer, error) {
	parsed, err := x509.ParsePKCS8PrivateKey(raw)
	if err != nil {
		return nil, spiffe.ErrInvalidSVID
	}
	key, ok := parsed.(*ecdsa.PrivateKey)
	if !ok || key.Curve != elliptic.P256() {
		return nil, spiffe.ErrInvalidSVID
	}
	return key, nil
}

func (r enrollmentRecord) key() (crypto.Signer, error) {
	return parseEnrollmentKey(r.Key)
}

func (r enrollmentRecord) svid() (spiffe.SVID, error) {
	if r.Response == nil {
		return spiffe.SVID{}, spiffe.ErrInvalidSVID
	}
	key, err := r.key()
	if err != nil {
		return spiffe.SVID{}, err
	}
	resp := r.Response
	leaf, id, err := enrollment.VerifyChain(resp.Chain, resp.Bundle, key.Public(), resp.TrustDomain)
	if err != nil {
		return spiffe.SVID{}, err
	}
	return spiffe.SVID{ID: id, NotBefore: leaf.NotBefore, NotAfter: leaf.NotAfter, Key: key, CertChain: resp.Chain, Bundle: resp.Bundle}, nil
}
