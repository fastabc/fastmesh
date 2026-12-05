package controller

import (
	"context"

	"github.com/fastabc/fastmesh/internal/controller/storeschema"
	"github.com/fastabc/fastmesh/store"
)

// EnsureStoreSchema initializes or validates the FastMesh schema version marker
// in a shared ObjectStore. Embedding hosts that share an ObjectStore with
// FastMesh can call this at startup even if host-specific objects already exist.
func EnsureStoreSchema(ctx context.Context, objects store.ObjectStore) error {
	var viewer store.Viewer
	if v, ok := objects.(store.Viewer); ok {
		viewer = v
	}
	return storeschema.Ensure(ctx, objects, viewer)
}
