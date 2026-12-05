// Package storeschema validates and initializes the control-plane store schema version marker.
package storeschema

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
)

// Version is the current control-plane store schema version.
const Version = 1

// ErrStoreSchema is returned when the control-plane store is unversioned or has
// an incompatible schema version.
var ErrStoreSchema = errors.New("controller: unsupported store schema; clean reset required")

type marker struct {
	Version int `json:"version"`
}

// isMeshObjectKind reports whether kind belongs to FastMesh's own control-plane
// object space. Non-mesh host objects (such as FastGate tenant metadata or
// quotas sharing the same ObjectStore) return false so Ensure can safely
// initialize the schema marker on shared stores.
func isMeshObjectKind(kind string) bool {
	if strings.HasPrefix(kind, "mesh.") {
		return true
	}
	switch kind {
	case model.NodeKind,
		"RegistrationToken",
		"EnrollmentToken",
		"OnboardingResult":
		return true
	default:
		return false
	}
}

// Ensure checks the store schema marker or initializes it when no conflicting
// unversioned FastMesh objects exist. Shared stores containing only non-mesh
// host objects are initialized safely. Unversioned stores that already contain
// FastMesh objects fail closed with ErrStoreSchema.
func Ensure(ctx context.Context, objects store.ObjectStore, viewer store.Viewer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if objects == nil {
		return errors.New("controller: object store required")
	}
	key := storekeys.StoreSchema()
	obj, err := objects.GetObject(ctx, key)
	switch {
	case err == nil:
		return validateMarker(obj.Data)
	case !errors.Is(err, store.ErrNotFound):
		return err
	}
	hasUnversionedMesh := false
	if viewer != nil {
		v, err := viewer.View(ctx, []store.Range{{}})
		if err != nil {
			return err
		}
		for _, objs := range v.Objects {
			for _, existing := range objs {
				if existing.Key == key {
					return validateMarker(existing.Data)
				}
				if isMeshObjectKind(existing.Key.Kind) {
					hasUnversionedMesh = true
				}
			}
		}
	} else {
		objs, err := objects.ListObjects(ctx, "", "")
		if err != nil {
			return err
		}
		for _, existing := range objs {
			if existing.Key == key {
				return validateMarker(existing.Data)
			}
			if isMeshObjectKind(existing.Key.Kind) {
				hasUnversionedMesh = true
			}
		}
	}
	if hasUnversionedMesh {
		return fmt.Errorf("%w: unversioned store", ErrStoreSchema)
	}
	data, err := json.Marshal(marker{Version: Version})
	if err != nil {
		return err
	}
	_, err = store.CreateObject(ctx, objects, store.Object{Key: key, Data: data})
	var fenced *store.NotLeaderError
	if errors.Is(err, store.ErrConflict) && !errors.As(err, &fenced) {
		existing, getErr := objects.GetObject(ctx, key)
		if getErr == nil {
			return validateMarker(existing.Data)
		}
		if !errors.Is(getErr, store.ErrNotFound) {
			return getErr
		}
	}
	return err
}

// DefaultMigrator holds the registered forward online schema migration steps
// executed automatically by EnsureOrMigrate during controller startup.
var DefaultMigrator = Migrator{}

// EnsureOrMigrate validates or initializes the store schema marker and, when
// an older valid schema version (< Version) is detected, runs DefaultMigrator
// forward to Version automatically before failing closed.
func EnsureOrMigrate(ctx context.Context, objects store.ObjectStore, viewer store.Viewer) error {
	err := Ensure(ctx, objects, viewer)
	if err == nil || !errors.Is(err, ErrStoreSchema) {
		return err
	}
	obj, getErr := objects.GetObject(ctx, storekeys.StoreSchema())
	if getErr != nil {
		return err
	}
	var cur marker
	if json.Unmarshal(obj.Data, &cur) != nil || cur.Version <= 0 || cur.Version >= Version {
		return err
	}
	return DefaultMigrator.Migrate(ctx, objects, Version)
}

func validateMarker(data []byte) error {
	var m marker
	if json.Unmarshal(data, &m) != nil || m.Version != Version {
		return fmt.Errorf("%w: schema %s", ErrStoreSchema, data)
	}
	return nil
}
