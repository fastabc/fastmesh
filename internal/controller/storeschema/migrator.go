package storeschema

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/store"
)

// MigrationStep upgrades the control-plane store schema from FromVersion to
// ToVersion. Up must be idempotent and safe to retry after an interrupted run;
// callers must pass a leader-fenced ObjectStore.
type MigrationStep struct {
	FromVersion int
	ToVersion   int
	Up          func(ctx context.Context, objects store.ObjectStore) error
}

// Migrator executes forward online rolling migrations (N -> N+1) and advances
// the StoreSchema marker atomically via CAS only after each step succeeds.
type Migrator struct {
	Steps []MigrationStep
}

// Migrate advances the store schema marker from its current version to
// targetVersion using registered MigrationSteps. If the store is already at
// targetVersion, Migrate is a no-op. If the store is at a higher version or no
// step path exists, Migrate fails closed with ErrStoreSchema.
func (m Migrator) Migrate(ctx context.Context, objects store.ObjectStore, targetVersion int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if objects == nil {
		return errors.New("storeschema: object store required")
	}
	if targetVersion <= 0 {
		return fmt.Errorf("%w: invalid target version %d", ErrStoreSchema, targetVersion)
	}

	key := storekeys.StoreSchema()
	obj, err := objects.GetObject(ctx, key)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return fmt.Errorf("%w: missing schema marker", ErrStoreSchema)
		}
		return err
	}
	var cur marker
	if json.Unmarshal(obj.Data, &cur) != nil || cur.Version <= 0 {
		return fmt.Errorf("%w: corrupt schema marker %q", ErrStoreSchema, obj.Data)
	}
	if cur.Version == targetVersion {
		return nil
	}
	if cur.Version > targetVersion {
		return fmt.Errorf("%w: cannot downgrade schema from %d to %d", ErrStoreSchema, cur.Version, targetVersion)
	}

	stepsByFrom := make(map[int]MigrationStep, len(m.Steps))
	for _, step := range m.Steps {
		if step.FromVersion <= 0 || step.ToVersion <= step.FromVersion || step.Up == nil {
			return fmt.Errorf("%w: invalid migration step %d->%d", ErrStoreSchema, step.FromVersion, step.ToVersion)
		}
		stepsByFrom[step.FromVersion] = step
	}

	version := cur.Version
	rv := obj.ResourceVersion
	for version < targetVersion {
		step, ok := stepsByFrom[version]
		if !ok || step.ToVersion > targetVersion {
			return fmt.Errorf("%w: no migration path from version %d to %d", ErrStoreSchema, version, targetVersion)
		}
		if err := step.Up(ctx, objects); err != nil {
			return fmt.Errorf("storeschema: migration %d->%d failed: %w", step.FromVersion, step.ToVersion, err)
		}
		nextData, err := json.Marshal(marker{Version: step.ToVersion})
		if err != nil {
			return err
		}
		updated, err := objects.PutObject(ctx, store.Object{
			Key:             key,
			ResourceVersion: rv,
			Data:            nextData,
		})
		if err != nil {
			return err
		}
		version = step.ToVersion
		rv = updated.ResourceVersion
	}
	return nil
}
