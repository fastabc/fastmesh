package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
)

const (
	hostConfigDir           = "hostconfig"
	hostConfigFormatVersion = 1
)

type persistedHostConfig struct {
	Version       int             `json:"version"`
	Namespace     string          `json:"namespace"`
	InputRevision int64           `json:"input_revision"`
	Envelope      spiffe.Envelope `json:"envelope"`
}

func (s *Store) hostConfigPath(namespace string) (string, error) {
	if !model.ExactName(namespace) || !isSafePayloadName(namespace+".json") {
		return "", errors.New("state: invalid hostconfig namespace")
	}
	return filepath.Join(s.dir, hostConfigDir, namespace+".json"), nil
}

// SaveHostConfig atomically persists a verified Last-Known-Good HostConfig
// envelope under StateDir/hostconfig/<namespace>.json, rejecting revision
// regressions.
func (s *Store) SaveHostConfig(namespace string, inputRevision int64, env spiffe.Envelope) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return os.ErrClosed
	}
	target, err := s.hostConfigPath(namespace)
	if err != nil {
		return err
	}
	if prev, err := s.loadHostConfigLocked(namespace); err == nil {
		if inputRevision < prev.InputRevision {
			return ErrRevisionRegression
		}
	} else if !errors.Is(err, ErrNotFound) {
		return err
	}
	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	data, err := json.Marshal(persistedHostConfig{
		Version:       hostConfigFormatVersion,
		Namespace:     namespace,
		InputRevision: inputRevision,
		Envelope:      env,
	})
	if err != nil {
		return err
	}
	if len(data) > MaxStateDecodedBytes {
		return ErrStateTooLarge
	}
	return writeFileInDir(dir, filepath.Base(target), data)
}

// LoadHostConfig loads the persisted Last-Known-Good HostConfig envelope and
// input revision for namespace, or returns ErrNotFound if none has been saved.
func (s *Store) LoadHostConfig(namespace string) (spiffe.Envelope, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return spiffe.Envelope{}, 0, os.ErrClosed
	}
	rec, err := s.loadHostConfigLocked(namespace)
	if err != nil {
		return spiffe.Envelope{}, 0, err
	}
	return rec.Envelope, rec.InputRevision, nil
}

func (s *Store) loadHostConfigLocked(namespace string) (persistedHostConfig, error) {
	target, err := s.hostConfigPath(namespace)
	if err != nil {
		return persistedHostConfig{}, err
	}
	raw, err := os.ReadFile(target)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return persistedHostConfig{}, ErrNotFound
		}
		return persistedHostConfig{}, err
	}
	var rec persistedHostConfig
	if err := json.Unmarshal(raw, &rec); err != nil {
		return persistedHostConfig{}, err
	}
	if rec.Version != hostConfigFormatVersion {
		return persistedHostConfig{}, fmt.Errorf("%w: hostconfig version %d", ErrUnsupportedStateFormat, rec.Version)
	}
	if rec.Namespace != namespace {
		return persistedHostConfig{}, errors.New("state: hostconfig namespace mismatch")
	}
	return rec, nil
}

func writeFileInDir(dir, name string, data []byte) error {
	tmp, err := os.CreateTemp(dir, name+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmpName, filepath.Join(dir, name)); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
