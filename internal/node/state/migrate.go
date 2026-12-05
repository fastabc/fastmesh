package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// LayoutMigration defines one forward migration step for a node state directory.
// Up must be idempotent and leave existing files intact on error.
type LayoutMigration struct {
	FromVersion int
	ToVersion   int
	Up          func(dir string) error
}

// MigrateLayout atomically backs up layout.json and migrates dir forward from
// its current layout version to targetVersion using migrations. Existing state
// files are preserved; unsupported versions or missing paths fail closed with
// ErrUnsupportedStateFormat.
func MigrateLayout(dir string, targetVersion int, migrations []LayoutMigration) error {
	if dir == "" || targetVersion <= 0 {
		return os.ErrInvalid
	}
	layoutPath := filepath.Join(dir, layoutFile)
	data, err := os.ReadFile(layoutPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: missing layout.json", ErrUnsupportedStateFormat)
		}
		return err
	}
	var cur layoutMarker
	if json.Unmarshal(data, &cur) != nil || cur.Layout <= 0 {
		return fmt.Errorf("%w: invalid layout.json %q", ErrUnsupportedStateFormat, strings.TrimSpace(string(data)))
	}
	if cur.Layout == targetVersion {
		return nil
	}
	if cur.Layout > targetVersion {
		return fmt.Errorf("%w: cannot downgrade layout %d to %d", ErrUnsupportedStateFormat, cur.Layout, targetVersion)
	}

	stepsByFrom := make(map[int]LayoutMigration, len(migrations))
	for _, m := range migrations {
		if m.FromVersion <= 0 || m.ToVersion <= m.FromVersion || m.Up == nil {
			return fmt.Errorf("%w: invalid layout migration %d->%d", ErrUnsupportedStateFormat, m.FromVersion, m.ToVersion)
		}
		stepsByFrom[m.FromVersion] = m
	}

	s := &Store{dir: dir}
	// Write atomic backup of the original layout marker before modifying anything.
	backupName := fmt.Sprintf("%s.bak.v%d", layoutFile, cur.Layout)
	if err := s.writeAtomic(backupName, data); err != nil {
		return err
	}

	version := cur.Layout
	for version < targetVersion {
		step, ok := stepsByFrom[version]
		if !ok || step.ToVersion > targetVersion {
			return fmt.Errorf("%w: no layout migration path from %d to %d", ErrUnsupportedStateFormat, version, targetVersion)
		}
		if err := step.Up(dir); err != nil {
			return fmt.Errorf("state: layout migration %d->%d failed: %w", step.FromVersion, step.ToVersion, err)
		}
		nextRaw, err := json.Marshal(layoutMarker{Layout: step.ToVersion})
		if err != nil {
			return err
		}
		if err := s.writeAtomic(layoutFile, nextRaw); err != nil {
			return err
		}
		version = step.ToVersion
	}
	return nil
}
