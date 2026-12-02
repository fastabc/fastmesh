package state

import (
	"errors"
	"os"
	"path/filepath"
)

// InputRevision reads the durable high-water mark. A committed journal wins
// even when the process crashed before publishing or checkpointing its target;
// a merely prepared transaction must not raise the accepted watermark.
func (s *Store) InputRevision() (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loadInputRevision()
}

func (s *Store) loadInputRevision() (int64, error) {
	if s.persisted != nil {
		if s.persisted.Decision == ApplyDecisionCommitted {
			return s.persisted.PendingInputRevision, nil
		}
		return s.persisted.LastGoodInputRevision, nil
	}
	st, err := s.loadPersistedState()
	if err == nil {
		s.persisted = &st
		if st.Decision == ApplyDecisionCommitted {
			return st.PendingInputRevision, nil
		}
		return st.LastGoodInputRevision, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return 0, err
	}
	return s.loadLegacyInputRevision()
}

func (s *Store) loadLegacyInputRevision() (int64, error) {
	f, err := os.Open(filepath.Join(s.dir, snapshotFile))
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var metadata struct {
		InputRevision int64 `json:"input_revision"`
	}
	if err := readGzipJSON(f, &metadata); err != nil {
		return 0, err
	}
	return metadata.InputRevision, nil
}
