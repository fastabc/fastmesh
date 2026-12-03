package state

import (
	"errors"
	"sync"

	"github.com/fastabc/fastmesh/internal/fslock"
)

// ErrNotFound is returned when no state has been persisted yet.
var ErrNotFound = errors.New("state: not found")

// ErrMissingPayload is returned when a persisted state pointer references a
// payload filename that is missing on disk.
var ErrMissingPayload = errors.New("state: referenced payload missing")

// ErrUnsupportedStateFormat is returned when a state directory contains an
// unsupported legacy format (such as last-good.json.gz) or an unknown state
// version. Callers must preserve the directory rather than silently resetting.
var ErrUnsupportedStateFormat = errors.New("state: unsupported state format")

// ErrCommitDecisionUncertain means the committed state pointer was renamed into
// place but its directory fsync failed. Callers must not treat the target
// revision as rejected: after this point a restart may observe either the old
// pending decision or the new committed decision.
var ErrCommitDecisionUncertain = errors.New("state: commit decision durability is uncertain")

var ErrRevisionRegression = errors.New("state: mesh input revision regressed")

const (
	stateFile           = "state.json"
	legacySnapshotFile  = "last-good.json.gz"
	nodeIDFile          = "node-id"
	payloadVersion      = 2
	applyJournalVersion = 2
)

type persistedState struct {
	Version               int           `json:"version"`
	Seq                   uint64        `json:"seq"`
	LastGoodFile          string        `json:"last_good_file,omitempty"`
	LastGoodInputRevision int64         `json:"last_good_input_revision,omitempty"`
	Decision              ApplyDecision `json:"decision,omitempty"`
	PendingFile           string        `json:"pending_file,omitempty"`
	PendingInputRevision  int64         `json:"pending_input_revision,omitempty"`
}

// Store reads and writes node-local state under a directory.
type Store struct {
	dir       string
	mu        sync.Mutex
	lock      *fslock.Lock
	closed    bool
	persisted *persistedState
}

const (
	ApplyDecisionPending   ApplyDecision = "pending"
	ApplyDecisionCommitted ApplyDecision = "committed"
)
