package state

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/fastabc/fastmesh/policy/snapshot"
)

func (s *Store) makeLastGoodEnvelopeWithWatermark(snap *snapshot.Snapshot, highWater int64) (lastGoodEnvelope, error) {
	if snap == nil {
		return lastGoodEnvelope{}, errors.New("state: last-good snapshot is nil")
	}
	envelope := lastGoodEnvelope{Version: lastGoodVersion, Snapshot: snap}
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
	st, err := s.loadPersistedState()
	if err == nil {
		s.persisted = &st
		if st.Decision == ApplyDecisionCommitted {
			return s.loadReferencedPayload("pending_file", st.PendingFile)
		}
		if st.LastGoodFile != "" {
			return s.loadReferencedPayload("last_good_file", st.LastGoodFile)
		}
		return nil, ErrNotFound
	}
	if !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	return s.loadEnvelopeFile(snapshotFile)
}

func (s *Store) loadReferencedPayload(field, name string) (*snapshot.Snapshot, error) {
	snap, err := s.loadEnvelopeFile(name)
	if errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("%w: %s=%q", ErrMissingPayload, field, name)
	}
	return snap, err
}

func (s *Store) loadEnvelopeFile(name string) (*snapshot.Snapshot, error) {
	if !isSafePayloadName(name) {
		return nil, errors.New("state: invalid payload path")
	}
	f, err := os.Open(filepath.Join(s.dir, name))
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
