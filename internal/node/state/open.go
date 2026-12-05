package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/fastabc/fastmesh/internal/fslock"
)

var ErrLocked = fslock.ErrLocked

const (
	lockFile      = ".lock"
	layoutFile    = "layout.json"
	layoutVersion = 1
)

type layoutMarker struct {
	Layout int `json:"layout"`
}

// Open acquires exclusive ownership of dir until Close or process exit.
func Open(dir string) (*Store, error) {
	if dir == "" {
		return nil, os.ErrInvalid
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, err
	}
	lock, err := fslock.Acquire(filepath.Join(dir, lockFile))
	if err != nil {
		return nil, err
	}
	s := &Store{dir: dir, lock: lock}
	if err := s.ensureLayout(); err != nil {
		_ = lock.Release()
		return nil, err
	}
	return s, nil
}

// DefaultLayoutMigrations holds registered forward node state layout migration
// steps executed automatically by Open when an older layout.json is detected.
var DefaultLayoutMigrations []LayoutMigration

func (s *Store) ensureLayout() error {
	data, err := os.ReadFile(filepath.Join(s.dir, layoutFile))
	if err == nil {
		var m layoutMarker
		if json.Unmarshal(data, &m) != nil || m.Layout <= 0 {
			return fmt.Errorf("%w: state dir layout %q; clean reset required", ErrUnsupportedStateFormat, strings.TrimSpace(string(data)))
		}
		if m.Layout == layoutVersion {
			return nil
		}
		if m.Layout < layoutVersion {
			if err := MigrateLayout(s.dir, layoutVersion, DefaultLayoutMigrations); err != nil {
				return err
			}
			return nil
		}
		return fmt.Errorf("%w: state dir layout %q; clean reset required", ErrUnsupportedStateFormat, strings.TrimSpace(string(data)))
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Name() != lockFile {
			return fmt.Errorf("%w: state dir layout %q; clean reset required", ErrUnsupportedStateFormat, "")
		}
	}
	raw, err := json.Marshal(layoutMarker{Layout: layoutVersion})
	if err != nil {
		return err
	}
	return s.writeAtomic(layoutFile, raw)
}

// Close releases directory ownership. A closed store cannot write state.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return s.lock.Release()
}
