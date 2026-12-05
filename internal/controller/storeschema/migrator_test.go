package storeschema

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
)

func TestMigratorForwardUpgradeRollbackSafetyAndIdempotency(t *testing.T) {
	ctx := context.Background()
	st := memory.New()
	if err := Ensure(ctx, st, st); err != nil {
		t.Fatal(err)
	}

	// Simulate an interrupted migration on attempt 1: marker must remain v1 so rollback is lossless.
	var attempts atomic.Int32
	migrator := Migrator{
		Steps: []MigrationStep{
			{
				FromVersion: 1,
				ToVersion:   2,
				Up: func(ctx context.Context, objects store.ObjectStore) error {
					if attempts.Add(1) == 1 {
						return errors.New("transient store timeout")
					}
					_, err := objects.PutObject(ctx, store.Object{
						Key:  store.ObjectKey{Tenant: "default", Kind: "mesh.MigrationProbe", Name: "v2"},
						Data: []byte(`{"migrated":true}`),
					})
					return err
				},
			},
		},
	}

	if err := migrator.Migrate(ctx, st, 2); err == nil {
		t.Fatal("expected first migration attempt to fail")
	}
	// Schema marker must still be v1 after failed step.
	obj, err := st.GetObject(ctx, storekeys.StoreSchema())
	if err != nil {
		t.Fatal(err)
	}
	var m marker
	if json.Unmarshal(obj.Data, &m) != nil || m.Version != 1 {
		t.Fatalf("marker after failed step = %s, want version 1", obj.Data)
	}

	// Retry succeeds and advances marker atomically to v2.
	if err := migrator.Migrate(ctx, st, 2); err != nil {
		t.Fatalf("second Migrate(2) = %v", err)
	}
	obj, err = st.GetObject(ctx, storekeys.StoreSchema())
	if err != nil {
		t.Fatal(err)
	}
	if json.Unmarshal(obj.Data, &m) != nil || m.Version != 2 {
		t.Fatalf("marker after successful migration = %s, want version 2", obj.Data)
	}

	// Repeated Migrate(2) is a no-op.
	if err := migrator.Migrate(ctx, st, 2); err != nil {
		t.Fatalf("idempotent Migrate(2) = %v", err)
	}

	// Downgrade to v1 must be rejected.
	if err := migrator.Migrate(ctx, st, 1); !errors.Is(err, ErrStoreSchema) {
		t.Fatalf("downgrade Migrate(1) = %v, want ErrStoreSchema", err)
	}
}
