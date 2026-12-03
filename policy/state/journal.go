package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/fastabc/fastmesh/policy/snapshot"
)

// ApplyDecision records whether a prepared envelope is still safe to reject
// or has crossed the durable commit decision and must be completed forward.
type ApplyDecision string

// ApplyJournal is the view of an in-progress apply transaction.
type ApplyJournal struct {
	InputRevision int64
	Decision      ApplyDecision
	Envelope      *snapshot.SignedEnvelope
}

// SaveApplyPending writes the immutable compressed signed envelope once and
// records a lightweight pending state pointer before publication.
func (s *Store) SaveApplyPending(env *snapshot.SignedEnvelope, inputRevision int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return os.ErrClosed
	}
	st, exists, err := s.currentState()
	if err != nil {
		return err
	}
	if exists && st.Decision != "" {
		return errors.New("state: apply journal already exists")
	}
	highWater := st.LastGoodInputRevision
	target, err := makePersistedEnvelope(env, inputRevision, highWater)
	if err != nil {
		return err
	}
	payloadData, err := encodeGzipJSON(target)
	if err != nil {
		return err
	}
	next := persistedState{
		Version:               applyJournalVersion,
		Seq:                   st.Seq + 1,
		LastGoodFile:          st.LastGoodFile,
		LastGoodInputRevision: st.LastGoodInputRevision,
		Decision:              ApplyDecisionPending,
		PendingInputRevision:  target.InputRevision,
	}
	next.PendingFile = fmt.Sprintf("plan-%d.json.gz", next.Seq)
	if err := s.writeFileSynced(next.PendingFile, payloadData); err != nil {
		return err
	}
	metaData, err := json.Marshal(next)
	if err != nil {
		_ = os.Remove(filepath.Join(s.dir, next.PendingFile))
		return err
	}
	if err := s.writeFileAtomicUnsynced(stateFile, metaData); err != nil {
		_ = os.Remove(filepath.Join(s.dir, next.PendingFile))
		return err
	}
	s.persisted = &next
	return nil
}

// CommitApply durably records the commit decision by syncing the lightweight
// state pointer and parent directory (making both the payload file and pointer
// durable). Once this succeeds or returns ErrCommitDecisionUncertain, the target
// must never be NACKed or compensated back to the previous revision.
func (s *Store) CommitApply() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return os.ErrClosed
	}
	st, exists, err := s.currentState()
	if err != nil {
		return err
	}
	if !exists || st.Decision == "" {
		return ErrNotFound
	}
	if st.Decision == ApplyDecisionCommitted {
		return nil
	}
	if st.Decision != ApplyDecisionPending {
		return fmt.Errorf("state: invalid apply decision %q", st.Decision)
	}
	st.Decision = ApplyDecisionCommitted
	metaData, err := json.Marshal(st)
	if err != nil {
		return err
	}
	renamed, err := s.writeAtomicClassified(stateFile, metaData)
	if err != nil {
		s.persisted = nil
		if renamed {
			return errors.Join(ErrCommitDecisionUncertain, err)
		}
		return err
	}
	s.persisted = &st
	return nil
}

// CompleteApply promotes the already-durable payload pointer to last-good
// without re-compressing or re-writing the payload, then removes the superseded
// payload file. If power is lost before the pointer update hits disk, the
// committed state pointer still references the same durable payload file.
func (s *Store) CompleteApply() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return os.ErrClosed
	}
	st, exists, err := s.currentState()
	if err != nil {
		return err
	}
	if !exists || st.Decision == "" {
		return ErrNotFound
	}
	if st.Decision != ApplyDecisionCommitted {
		return fmt.Errorf("state: cannot complete %q apply journal", st.Decision)
	}
	oldFile := st.LastGoodFile
	next := persistedState{
		Version:               applyJournalVersion,
		Seq:                   st.Seq,
		LastGoodFile:          st.PendingFile,
		LastGoodInputRevision: st.PendingInputRevision,
	}
	metaData, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if err := s.writeFileAtomicUnsynced(stateFile, metaData); err != nil {
		return err
	}
	s.persisted = &next
	if oldFile != "" && oldFile != next.LastGoodFile && isSafePayloadName(oldFile) {
		_ = os.Remove(filepath.Join(s.dir, oldFile))
	}
	return nil
}

// ClearApplyJournal removes a pending journal after a pre-decision failure.
func (s *Store) ClearApplyJournal() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return os.ErrClosed
	}
	st, exists, err := s.currentState()
	if err != nil {
		return err
	}
	if !exists || st.Decision == "" {
		return nil
	}
	pendingFile := st.PendingFile
	next := persistedState{
		Version:               applyJournalVersion,
		Seq:                   st.Seq,
		LastGoodFile:          st.LastGoodFile,
		LastGoodInputRevision: st.LastGoodInputRevision,
	}
	if next.LastGoodFile == "" && next.LastGoodInputRevision == 0 {
		err := os.Remove(filepath.Join(s.dir, stateFile))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		s.persisted = nil
	} else {
		metaData, err := json.Marshal(next)
		if err != nil {
			return err
		}
		if err := s.writeFileAtomicUnsynced(stateFile, metaData); err != nil {
			return err
		}
		s.persisted = &next
	}
	if pendingFile != "" && pendingFile != next.LastGoodFile && isSafePayloadName(pendingFile) {
		_ = os.Remove(filepath.Join(s.dir, pendingFile))
	}
	return nil
}

// LoadApplyJournal returns the current journal.
func (s *Store) LoadApplyJournal() (ApplyJournal, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.loadPersistedState()
	if err != nil {
		return ApplyJournal{}, err
	}
	if st.Decision == "" {
		return ApplyJournal{}, ErrNotFound
	}
	if !isSafePayloadName(st.PendingFile) {
		return ApplyJournal{}, errors.New("state: invalid apply journal payload path")
	}
	env, err := s.loadReferencedPayload("pending_file", st.PendingFile)
	if err != nil {
		return ApplyJournal{
			Decision:      st.Decision,
			InputRevision: st.PendingInputRevision,
		}, err
	}
	return ApplyJournal{
		Decision:      st.Decision,
		Envelope:      env,
		InputRevision: st.PendingInputRevision,
	}, nil
}

func (s *Store) currentState() (persistedState, bool, error) {
	if s.persisted != nil {
		return *s.persisted, true, nil
	}
	st, err := s.loadPersistedState()
	if errors.Is(err, ErrNotFound) {
		return persistedState{}, false, nil
	}
	if err != nil {
		return persistedState{}, false, err
	}
	s.persisted = &st
	return st, true, nil
}

func (s *Store) loadPersistedState() (persistedState, error) {
	data, err := os.ReadFile(filepath.Join(s.dir, stateFile))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if _, statErr := os.Stat(filepath.Join(s.dir, legacySnapshotFile)); statErr == nil {
				return persistedState{}, fmt.Errorf("%w: legacy %s found; clean reset required", ErrUnsupportedStateFormat, legacySnapshotFile)
			} else if !errors.Is(statErr, os.ErrNotExist) {
				return persistedState{}, statErr
			}
			return persistedState{}, ErrNotFound
		}
		return persistedState{}, err
	}
	var st persistedState
	if err := json.Unmarshal(data, &st); err != nil {
		return persistedState{}, err
	}
	if st.Version != applyJournalVersion {
		return persistedState{}, fmt.Errorf("%w: state pointer version %d", ErrUnsupportedStateFormat, st.Version)
	}
	if st.Decision != "" && st.Decision != ApplyDecisionPending && st.Decision != ApplyDecisionCommitted {
		return persistedState{}, fmt.Errorf("state: invalid apply decision %q", st.Decision)
	}
	if st.Decision != "" && !isSafePayloadName(st.PendingFile) {
		return persistedState{}, errors.New("state: apply journal missing target payload")
	}
	if st.LastGoodFile != "" && !isSafePayloadName(st.LastGoodFile) {
		return persistedState{}, errors.New("state: invalid last-good payload path")
	}
	return st, nil
}
