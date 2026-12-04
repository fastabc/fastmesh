package state

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/fastabc/fastmesh/internal/plansign"
)

func makePersistedEnvelope(env *plansign.SignedEnvelope, inputRevision, highWater int64) (persistedEnvelope, error) {
	if env == nil {
		return persistedEnvelope{}, errors.New("state: signed envelope is nil")
	}
	if inputRevision < highWater {
		return persistedEnvelope{}, ErrRevisionRegression
	}
	return persistedEnvelope{
		Version:       payloadVersion,
		InputRevision: inputRevision,
		Envelope:      env,
	}, nil
}

// LoadLastGood returns the persisted signed envelope, or ErrNotFound if none
// exists. Only current versioned envelopes referenced by state.json are accepted.
func (s *Store) LoadLastGood() (*plansign.SignedEnvelope, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.loadPersistedState()
	if err != nil {
		return nil, err
	}
	s.persisted = &st
	if st.Decision == ApplyDecisionCommitted {
		return s.loadReferencedPayload("pending_file", st.PendingFile)
	}
	if st.LastGoodFile != "" {
		return s.loadReferencedPayload("last_good_file", st.LastGoodFile)
	}
	return nil, ErrNotFound
}

func (s *Store) loadReferencedPayload(field, name string) (*plansign.SignedEnvelope, error) {
	env, err := s.loadEnvelopeFile(name)
	if errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("%w: %s=%q", ErrMissingPayload, field, name)
	}
	return env, err
}

func (s *Store) loadEnvelopeFile(name string) (*plansign.SignedEnvelope, error) {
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
	var record persistedEnvelope
	if err := readGzipJSON(f, &record); err != nil {
		return nil, err
	}
	return decodePersistedEnvelope(record)
}

func decodePersistedEnvelope(record persistedEnvelope) (*plansign.SignedEnvelope, error) {
	if record.Version != payloadVersion {
		return nil, fmt.Errorf("%w: payload version %d", ErrUnsupportedStateFormat, record.Version)
	}
	if record.Envelope == nil {
		return nil, errors.New("state: persisted payload missing signed envelope")
	}
	return record.Envelope, nil
}

type persistedEnvelope struct {
	InputRevision int64                    `json:"input_revision,omitempty"`
	Version       int                      `json:"version"`
	Envelope      *plansign.SignedEnvelope `json:"envelope"`
}
