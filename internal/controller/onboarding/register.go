package onboarding

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/fastabc/fastmesh/internal/backoff"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
)

const (
	KindOnboardingResult       = "OnboardingResult"
	defaultOnboardingResultTTL = 24 * time.Hour
	maxPrunePerPass            = 256
)

// Register consumes a registration token and creates the complete Node in one
// transaction. build is trusted controller code and may be called again after a
// CAS conflict. A 32-hex-character request ID binds retries to the token and
// authenticated workload. Replays require a still-valid token and an existing,
// active Node; they never recreate deleted Nodes or change registration metadata.
func (m *Manager) Register(ctx context.Context, raw, workload, requestID string, build func(Token) (model.Node, error)) (model.Node, error) {
	node, _, err := m.commit(ctx, raw, workload, requestID, nil, func(tok storedToken) (model.Node, error) {
		return build(tok.Token)
	})
	return node, err
}

type onboardingRecord struct {
	NodeID    string    `json:"node_id"`
	Chain     [][]byte  `json:"chain,omitempty"`
	ExpiresAt time.Time `json:"expires_at,omitempty"`
}

func decodeOnboardingRecord(data []byte) (onboardingRecord, error) {
	var rec onboardingRecord
	if err := json.Unmarshal(data, &rec); err == nil && rec.NodeID != "" {
		return rec, nil
	}
	return onboardingRecord{}, errors.New("onboarding: invalid onboarding record")
}

func (m *Manager) commit(ctx context.Context, raw, workload, requestID string, managed *managedEnrollment, build func(storedToken) (model.Node, error)) (model.Node, [][]byte, error) {
	kind, prefix := tokenKindAndPrefix(managed != nil)
	id, secret, err := parseRawWithPrefix(raw, prefix)
	if err != nil {
		return model.Node{}, nil, err
	}
	if managed != nil {
		if requestID == "" {
			return model.Node{}, nil, ErrInvalidToken
		}
		secret = prefix + "." + secret
	} else {
		decoded, err := hex.DecodeString(requestID)
		if err != nil || len(decoded) != 16 {
			return model.Node{}, nil, ErrInvalidToken
		}
	}
	tokenKey := store.ObjectKey{Tenant: model.SystemTenant, Kind: kind, Name: id}
	var chain [][]byte
	var issuedFor string
	retry := backoff.Jittered{Base: 5 * time.Millisecond, Max: 200 * time.Millisecond}
	for range 64 {
		if err := ctx.Err(); err != nil {
			return model.Node{}, nil, err
		}
		obj, err := m.objects.GetObject(ctx, tokenKey)
		if err != nil {
			return model.Node{}, nil, err
		}
		tok, err := decodeStored(obj.Data)
		if err != nil {
			return model.Node{}, nil, err
		}
		if err := m.validate(tok, secret, false); err != nil {
			return model.Node{}, nil, err
		}
		if (managed == nil) != (tok.Managed == nil) {
			return model.Node{}, nil, ErrInvalidToken
		}
		if managed != nil {
			if tok.Managed.Cell != managed.cell {
				return model.Node{}, nil, model.ErrDenied
			}
			workload = tok.Managed.WorkloadID
		}
		binding, _ := json.Marshal([]string{id, workload, requestID})
		sum := sha256.Sum256(binding)
		resultKey := store.ObjectKey{Tenant: model.SystemTenant, Kind: KindOnboardingResult, Name: hex.EncodeToString(sum[:])}
		result, err := m.objects.GetObject(ctx, resultKey)
		if err == nil {
			committed, err := decodeOnboardingRecord(result.Data)
			if err != nil {
				return model.Node{}, nil, err
			}
			saved, err := m.objects.GetObject(ctx, storekeys.Node(committed.NodeID))
			if err != nil {
				return model.Node{}, nil, err
			}
			var node model.Node
			if err := json.Unmarshal(saved.Data, &node); err != nil {
				return model.Node{}, nil, err
			}
			if node.WorkloadID.String() != workload || node.Tenant != tok.Tenant || node.Intent != model.IntentActive ||
				(managed != nil && node.EnrollmentKey != requestID) {
				return model.Node{}, nil, model.ErrDenied
			}
			return node, committed.Chain, nil
		}
		if !errors.Is(err, store.ErrNotFound) {
			return model.Node{}, nil, err
		}
		if err := m.validate(tok, secret, true); err != nil {
			return model.Node{}, nil, err
		}
		node, err := build(tok)
		if err != nil {
			return model.Node{}, nil, err
		}
		if node.ID == "" || node.Tenant != tok.Tenant || node.WorkloadID.String() != workload {
			return model.Node{}, nil, model.ErrInvalid
		}
		if managed != nil {
			node.EnrollmentKey = requestID
		}
		nodeData, err := json.Marshal(node)
		if err != nil {
			return model.Node{}, nil, err
		}
		tok.Uses++
		obj.Data, err = json.Marshal(tok)
		if err != nil {
			return model.Node{}, nil, err
		}
		expiresAt := tok.ExpiresAt
		if expiresAt.IsZero() {
			expiresAt = m.clock().UTC().Add(defaultOnboardingResultTTL)
		}
		rec := onboardingRecord{NodeID: node.ID, ExpiresAt: expiresAt}
		if managed != nil {
			if issuedFor != workload {
				chain, err = managed.issue(ctx, workload, managed.key)
				if err != nil {
					return model.Node{}, nil, err
				}
				issuedFor = workload
			}
			// Issuing can outlast the token's validity.
			if err := m.validate(tok, secret, false); err != nil {
				return model.Node{}, nil, err
			}
			rec.Chain = chain
		}
		data, _ := json.Marshal(rec)
		changes := []store.ObjectChange{
			{Object: obj},
			{Object: store.Object{Key: storekeys.Node(node.ID), Data: nodeData}},
			{Object: store.Object{Key: resultKey, Data: data}},
		}
		err = store.ApplyObjects(ctx, m.objects, changes)
		var fenced *store.NotLeaderError
		if errors.Is(err, store.ErrConflict) && !errors.As(err, &fenced) {
			if waitErr := retry.Wait(ctx); waitErr != nil {
				return model.Node{}, nil, waitErr
			}
			continue
		}
		if err != nil {
			return model.Node{}, nil, err
		}
		m.notePossibleExpiry(expiresAt)
		return node, chain, nil
	}
	return model.Node{}, nil, store.ErrConflict
}

// PruneExpired removes expired RegistrationToken, EnrollmentToken, and
// OnboardingResult records at most once per PruneInterval (or sooner when a
// newly created record expires). Deletions are batched by MaxTransactionChanges
// and bounded to maxPrunePerPass per pass so reconciliation stays within budget.
func (m *Manager) PruneExpired(ctx context.Context) error {
	now := m.clock().UTC()
	m.pruneMu.Lock()
	if !m.nextPrune.IsZero() && now.Before(m.nextPrune) {
		m.pruneMu.Unlock()
		return nil
	}
	m.pruneMu.Unlock()

	interval := m.pruneInterval()
	earliest := now.Add(interval)
	expired := make([]store.Object, 0, maxPrunePerPass)
	hasMore := false

	regTokens, err := m.objects.ListObjects(ctx, model.SystemTenant, KindRegistrationToken)
	if err != nil {
		return err
	}
	enrollTokens, err := m.objects.ListObjects(ctx, model.SystemTenant, KindEnrollmentToken)
	if err != nil {
		return err
	}
	tokens := append(regTokens, enrollTokens...)
	for _, obj := range tokens {
		if err := ctx.Err(); err != nil {
			return err
		}
		stored, err := decodeStored(obj.Data)
		if err != nil || stored.ExpiresAt.IsZero() {
			continue
		}
		if now.Before(stored.ExpiresAt) {
			if stored.ExpiresAt.Before(earliest) {
				earliest = stored.ExpiresAt
			}
			continue
		}
		if len(expired) >= maxPrunePerPass {
			hasMore = true
			break
		}
		expired = append(expired, obj)
	}
	if !hasMore {
		results, err := m.objects.ListObjects(ctx, model.SystemTenant, KindOnboardingResult)
		if err != nil {
			return err
		}
		for _, obj := range results {
			if err := ctx.Err(); err != nil {
				return err
			}
			rec, err := decodeOnboardingRecord(obj.Data)
			if err != nil || rec.ExpiresAt.IsZero() {
				continue
			}
			if now.Before(rec.ExpiresAt) {
				if rec.ExpiresAt.Before(earliest) {
					earliest = rec.ExpiresAt
				}
				continue
			}
			if len(expired) >= maxPrunePerPass {
				hasMore = true
				break
			}
			expired = append(expired, obj)
		}
	}

	batchSize := store.MaxTransactionChanges(m.objects)
	if batchSize <= 0 || batchSize > maxPrunePerPass {
		batchSize = maxPrunePerPass
	}
	for start := 0; start < len(expired); start += batchSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := min(start+batchSize, len(expired))
		if err := m.deleteExpiredBatch(ctx, expired[start:end]); err != nil {
			return err
		}
	}

	if hasMore {
		m.pruneMu.Lock()
		m.nextPrune = now
		m.pruneMu.Unlock()
		return nil
	}
	floor := now.Add(min(time.Second, interval))
	if earliest.Before(floor) {
		earliest = floor
	}
	m.pruneMu.Lock()
	m.nextPrune = earliest
	m.pruneMu.Unlock()
	return nil
}

func (m *Manager) deleteExpiredBatch(ctx context.Context, batch []store.Object) error {
	if len(batch) == 0 {
		return nil
	}
	changes := make([]store.ObjectChange, 0, len(batch))
	for _, obj := range batch {
		changes = append(changes, store.ObjectChange{Object: obj, Delete: true})
	}
	err := store.ApplyObjects(ctx, m.objects, changes)
	if err == nil {
		return nil
	}
	var notLeader *store.NotLeaderError
	if errors.As(err, &notLeader) {
		return err
	}
	if !errors.Is(err, store.ErrConflict) && !errors.Is(err, store.ErrTransactionUnsupported) && !errors.Is(err, store.ErrTransactionTooLarge) {
		return err
	}
	// Fall back to single-object conditional deletes when a batch conflicts
	// with a concurrent update/deletion (or the backend lacks transactions).
	for _, obj := range batch {
		if err := ctx.Err(); err != nil {
			return err
		}
		delErr := store.DeleteObjectIfVersion(ctx, m.objects, obj.Key, obj.ResourceVersion)
		if delErr == nil || errors.Is(delErr, store.ErrNotFound) {
			continue
		}
		if errors.As(delErr, &notLeader) {
			return delErr
		}
		if errors.Is(delErr, store.ErrConflict) {
			continue
		}
		return delErr
	}
	return nil
}
