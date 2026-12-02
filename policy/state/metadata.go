package state

import (
	"errors"
	"os"
	"path/filepath"
)

// SaveNodeID persists the assigned node id.
func (s *Store) SaveNodeID(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writeAtomic(nodeIDFile, []byte(id))
}

// LoadNodeID returns the persisted node id, or ErrNotFound if none exists.
func (s *Store) LoadNodeID() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := os.ReadFile(filepath.Join(s.dir, nodeIDFile))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", ErrNotFound
		}
		return "", err
	}
	return string(data), nil
}
