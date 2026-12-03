//go:build smoke

package smoke

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func buildIsolatedExample(t *testing.T, root string, env []string, example, target string) (string, string) {
	t.Helper()
	dir := t.TempDir()
	source := filepath.Join(root, "examples", example)
	if info, err := os.Stat(source); err != nil || !info.IsDir() {
		t.Fatalf("missing example directory %s: %v", source, err)
	}
	moduleName := "example.org/" + example
	copied := 0
	err := filepath.WalkDir(source, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
			return nil
		}
		rel, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		dest := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		updated := strings.ReplaceAll(
			string(raw),
			`"github.com/fastabc/fastmesh/examples/`+example+`"`,
			`"`+moduleName+`"`,
		)
		if err := os.WriteFile(dest, []byte(updated), 0o600); err != nil {
			return err
		}
		copied++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if copied == 0 {
		t.Fatalf("no non-test Go files found in %s", source)
	}

	goVer := strings.TrimPrefix(strings.TrimSpace(runCmd(t, root, env, 30*time.Second, "go", "env", "GOVERSION")), "go")
	goMod := fmt.Sprintf(
		"module %s\n\ngo %s\n\nrequire github.com/fastabc/fastmesh v0.0.0\n\nreplace github.com/fastabc/fastmesh => %s\n",
		moduleName, goVer, root,
	)
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(goMod), 0o600); err != nil {
		t.Fatal(err)
	}
	copyFile(t, filepath.Join(root, "go.sum"), filepath.Join(dir, "go.sum"))
	runCmd(t, dir, env, 240*time.Second, "go", "mod", "tidy")

	depsOut := runCmd(t, dir, env, 240*time.Second, "go", "list", "-deps", "./...")
	for _, dep := range strings.Fields(depsOut) {
		if strings.HasPrefix(dep, "go.etcd.io/") || dep == "github.com/fastabc/fastmesh/store/etcd" {
			t.Fatalf("%s unexpectedly imports etcd dependency: %s", example, dep)
		}
	}

	binary := filepath.Join(dir, "demo")
	runCmd(t, dir, env, 240*time.Second, "go", "build", "-o", binary, target)
	return dir, binary
}
