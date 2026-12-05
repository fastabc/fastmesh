package state

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestMigrateLayoutAtomicBackupAndForwardUpgrade(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SaveNodeID("node-123"); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	migrations := []LayoutMigration{
		{
			FromVersion: 1,
			ToVersion:   2,
			Up: func(d string) error {
				return os.WriteFile(filepath.Join(d, "v2.marker"), []byte("ok"), 0o600)
			},
		},
	}

	if err := MigrateLayout(dir, 2, migrations); err != nil {
		t.Fatalf("MigrateLayout(1->2) = %v", err)
	}

	// Verify backup was created atomically.
	if _, err := os.Stat(filepath.Join(dir, "layout.json.bak.v1")); err != nil {
		t.Fatalf("expected backup layout.json.bak.v1: %v", err)
	}
	// Verify layout.json updated to version 2.
	raw, err := os.ReadFile(filepath.Join(dir, layoutFile))
	if err != nil {
		t.Fatal(err)
	}
	var m layoutMarker
	if json.Unmarshal(raw, &m) != nil || m.Layout != 2 {
		t.Fatalf("layout.json = %s, want layout=2", raw)
	}
	// Verify existing node ID survived intact.
	nodeRaw, err := os.ReadFile(filepath.Join(dir, nodeIDFile))
	if err != nil || string(nodeRaw) != "node-123" {
		t.Fatalf("node id after migration = %q, %v", nodeRaw, err)
	}
	// Verify downgrade fails closed.
	if err := MigrateLayout(dir, 1, migrations); !errors.Is(err, ErrUnsupportedStateFormat) {
		t.Fatalf("downgrade MigrateLayout(2->1) = %v, want ErrUnsupportedStateFormat", err)
	}
}
