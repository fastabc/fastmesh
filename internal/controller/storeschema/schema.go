// Package storeschema validates and initializes the control-plane store schema version marker.
package storeschema

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/fastabc/fastmesh/internal/storekeys"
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

// Ensure checks the store schema marker or initializes it on an empty store.
// Non-empty stores without a matching marker fail closed with ErrStoreSchema.
func Ensure(ctx context.Context, objects store.ObjectStore, viewer store.Viewer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key := storekeys.StoreSchema()
	obj, err := objects.GetObject(ctx, key)
	switch {
	case err == nil:
		return validateMarker(obj.Data)
	case !errors.Is(err, store.ErrNotFound):
		return err
	}
	v, err := viewer.View(ctx, []store.Range{{}})
	if err != nil {
		return err
	}
	hasOther := false
	for _, objs := range v.Objects {
		for _, existing := range objs {
			if existing.Key == key {
				return validateMarker(existing.Data)
			}
			hasOther = true
		}
	}
	if hasOther {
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

func validateMarker(data []byte) error {
	var m marker
	if json.Unmarshal(data, &m) != nil || m.Version != Version {
		return fmt.Errorf("%w: schema %s", ErrStoreSchema, data)
	}
	return nil
}
