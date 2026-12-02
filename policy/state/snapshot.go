package state

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/fastabc/fastmesh/policy/snapshot"
)

func (s *Store) makeLastGoodEnvelope(snap *snapshot.Snapshot) (lastGoodEnvelope, error) {
	if snap == nil {
		return lastGoodEnvelope{}, errors.New("state: last-good snapshot is nil")
	}
	envelope := lastGoodEnvelope{Version: lastGoodVersion, Snapshot: snap}
	highWater, err := s.loadInputRevision()
	if err != nil {
		return lastGoodEnvelope{}, err
	}
	if snap.MeshPlan != nil {
		if snap.MeshPlan.InputRevision < highWater {
			return lastGoodEnvelope{}, ErrRevisionRegression
		}
		highWater = snap.MeshPlan.InputRevision
	}
	envelope.InputRevision = highWater
	return envelope, nil
}

// LoadLastGood returns the persisted snapshot, or ErrNotFound if none exists.
// Only versioned last-good envelopes are accepted.
func (s *Store) LoadLastGood() (*snapshot.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	journal, err := s.loadApplyJournalEnvelope()
	if err == nil && journal.Decision == ApplyDecisionCommitted {
		return s.decodeLastGoodEnvelope(journal.Target)
	}
	if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	return s.loadLastGoodFile()
}

func (s *Store) loadLastGoodFile() (*snapshot.Snapshot, error) {
	f, err := os.Open(filepath.Join(s.dir, snapshotFile))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	defer f.Close()
	var envelope lastGoodEnvelope
	if err := readGzipJSON(f, &envelope); err != nil {
		return nil, err
	}
	return s.decodeLastGoodEnvelope(envelope)
}

func (s *Store) decodeLastGoodEnvelope(envelope lastGoodEnvelope) (*snapshot.Snapshot, error) {
	if envelope.Version != lastGoodVersion {
		return nil, fmt.Errorf("state: unsupported last-good version %d", envelope.Version)
	}
	if envelope.Snapshot == nil {
		return nil, errors.New("state: last-good envelope missing snapshot")
	}
	return envelope.Snapshot, nil
}

type lastGoodEnvelope struct {
	InputRevision int64              `json:"input_revision,omitempty"`
	Version       int                `json:"version"`
	Snapshot      *snapshot.Snapshot `json:"snapshot"`
}
