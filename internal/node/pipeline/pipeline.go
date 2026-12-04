package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fastabc/fastmesh/internal/node/state"
	"github.com/fastabc/fastmesh/internal/plansign"
	"github.com/fastabc/fastmesh/model"
)

// ErrRecoveryRequired means a durable commit decision may already name the
// target revision, but one or more local publication/checkpoint steps did not
// finish. The control stream must fail closed without ACKing or NACKing the
// target; startup Restore will complete the committed decision forward.
var ErrRecoveryRequired = errors.New("pipeline: committed revision requires recovery")

// PublishFunc atomically installs the verified plan into the live data plane.
// A non-zero restoreNotAfter bounds execution recovered from a historical signer.
type PublishFunc func(ctx context.Context, env *plansign.SignedEnvelope, plan *model.Plan, restoreNotAfter time.Time) error

// RestoreVerifier authenticates and decodes a persisted SignedEnvelope on startup.
type RestoreVerifier func(ctx context.Context, env *plansign.SignedEnvelope) (*model.Plan, time.Time, error)

// CommittedState is the immutable live state published by the Pipeline.
type CommittedState struct {
	Envelope        *plansign.SignedEnvelope
	Plan            *model.Plan
	InputRevision   int64
	TopologyHash    string
	RestoreNotAfter time.Time
}

// Applier commits a verified signed plan envelope and exposes the live state.
type Applier interface {
	Commit(ctx context.Context, env *plansign.SignedEnvelope, plan *model.Plan) error
	Current() *CommittedState
}

// Pipeline is the single transactional commit and recovery state machine backed
// by optional durable state and a data-plane publisher.
type Pipeline struct {
	mu            sync.Mutex
	current       atomic.Pointer[CommittedState]
	state         *state.Store
	verifyRestore RestoreVerifier
	publish       PublishFunc
}

var _ Applier = (*Pipeline)(nil)

// NewPipeline constructs a Pipeline backed by optional durable state, an
// optional restore verifier, and an optional data-plane publish callback.
func NewPipeline(st *state.Store, verifyRestore RestoreVerifier, publish PublishFunc) *Pipeline {
	return &Pipeline{
		state:         st,
		verifyRestore: verifyRestore,
		publish:       publish,
	}
}

// Current returns the currently published state, or nil if nothing has been
// committed or restored yet.
func (p *Pipeline) Current() *CommittedState {
	return p.current.Load()
}

// Commit durably persists a live-verified signed envelope and publishes it to
// the data plane. Pre-commit failures leave the old state live and may be
// NACKed. Once the durable commit decision is made, any later failure returns
// ErrRecoveryRequired so the stream fails closed and restarts forward.
func (p *Pipeline) Commit(ctx context.Context, env *plansign.SignedEnvelope, plan *model.Plan) error {
	if env == nil || plan == nil || !plan.InputValid() {
		return model.ErrInvalid
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if cur := p.current.Load(); cur != nil && plan.InputRevision < cur.InputRevision {
		return state.ErrRevisionRegression
	}
	decisionCommitted := false
	if p.state != nil {
		if err := p.state.SaveApplyPending(env, plan.InputRevision); err != nil {
			return err
		}
		if err := p.state.CommitApply(); err != nil {
			if errors.Is(err, state.ErrCommitDecisionUncertain) {
				return recoveryRequired(err)
			}
			return errors.Join(err, p.state.ClearApplyJournal())
		}
		decisionCommitted = true
	}
	if p.publish != nil {
		if err := p.publish(ctx, env, plan, time.Time{}); err != nil {
			if decisionCommitted {
				return recoveryRequired(err)
			}
			return err
		}
	}
	p.current.Store(&CommittedState{
		Envelope:      env,
		Plan:          plan,
		InputRevision: plan.InputRevision,
		TopologyHash:  plan.TopologyHash,
	})
	if decisionCommitted {
		if err := p.state.CompleteApply(); err != nil {
			return recoveryRequired(err)
		}
	}
	return nil
}

// Wait blocks until any in-flight Commit or Restore has left the transactional
// section. Process shutdown uses it before closing the live data plane.
func (p *Pipeline) Wait() {
	p.mu.Lock()
	//lint:ignore SA2001 Lock/unlock is an intentional barrier for an in-flight transaction.
	p.mu.Unlock()
}

// Restore loads and verifies the persisted signed envelope on startup, rolling
// forward committed journals and discarding uncommitted pending journals.
// Returns (nil, nil) on an empty state directory.
func (p *Pipeline) Restore(ctx context.Context) (*CommittedState, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state == nil {
		return nil, nil
	}
	var (
		env               *plansign.SignedEnvelope
		decisionCommitted bool
	)
	journal, err := p.state.LoadApplyJournal()
	switch {
	case err == nil && journal.Decision == state.ApplyDecisionCommitted:
		env = journal.Envelope
		decisionCommitted = true
	case (err == nil || errors.Is(err, state.ErrMissingPayload)) && journal.Decision == state.ApplyDecisionPending:
		if err := p.state.ClearApplyJournal(); err != nil {
			return nil, err
		}
		env, err = p.state.LoadLastGood()
	case errors.Is(err, state.ErrNotFound):
		env, err = p.state.LoadLastGood()
	default:
		return nil, err
	}
	if err != nil {
		if errors.Is(err, state.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	var (
		plan            *model.Plan
		restoreNotAfter time.Time
	)
	if p.verifyRestore != nil {
		plan, restoreNotAfter, err = p.verifyRestore(ctx, env)
		if err != nil {
			return nil, err
		}
	}
	if p.publish != nil {
		if err := p.publish(ctx, env, plan, restoreNotAfter); err != nil {
			if decisionCommitted {
				return nil, recoveryRequired(err)
			}
			return nil, err
		}
	}
	st := &CommittedState{
		Envelope:        env,
		Plan:            plan,
		TopologyHash:    env.TopologyHash,
		RestoreNotAfter: restoreNotAfter,
	}
	if plan != nil {
		st.InputRevision = plan.InputRevision
		st.TopologyHash = plan.TopologyHash
	}
	p.current.Store(st)
	if decisionCommitted {
		if err := p.state.CompleteApply(); err != nil {
			return nil, recoveryRequired(err)
		}
	}
	return st, nil
}

func recoveryRequired(cause error) error {
	return fmt.Errorf("%w: %v", ErrRecoveryRequired, cause)
}
