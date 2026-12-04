package release

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// TestPublicPackageSurface guards the exported Go package surface of the module.
// Any addition or removal of a non-internal, non-example, non-test package must
// be an explicit, reviewed contract decision.
func TestPublicPackageSurface(t *testing.T) {
	cmd := exec.Command("go", "list", "./...")
	cmd.Dir = "../.."
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list ./...: %v\n%s", err, output)
	}

	want := []string{
		"github.com/fastabc/fastmesh",
		"github.com/fastabc/fastmesh/api/discovery/v1",
		"github.com/fastabc/fastmesh/api/endpoint/v1",
		"github.com/fastabc/fastmesh/api/registration/v1",
		"github.com/fastabc/fastmesh/controller",
		"github.com/fastabc/fastmesh/devmesh",
		"github.com/fastabc/fastmesh/identity/spiffe",
		"github.com/fastabc/fastmesh/identity/spiffe/workloadapi",
		"github.com/fastabc/fastmesh/model",
		"github.com/fastabc/fastmesh/node",
		"github.com/fastabc/fastmesh/store",
		"github.com/fastabc/fastmesh/store/election",
		"github.com/fastabc/fastmesh/store/etcd",
		"github.com/fastabc/fastmesh/store/file",
		"github.com/fastabc/fastmesh/store/memory",
		"github.com/fastabc/fastmesh/store/storetest",
	}

	var got []string
	for _, pkg := range strings.Fields(string(output)) {
		if strings.Contains(pkg, "/internal/") || strings.HasSuffix(pkg, "/internal") ||
			strings.Contains(pkg, "/examples/") || strings.HasSuffix(pkg, "/examples") ||
			strings.Contains(pkg, "/test/") || strings.HasSuffix(pkg, "/test") {
			continue
		}
		got = append(got, pkg)
	}

	slices.Sort(want)
	slices.Sort(got)

	if slices.Equal(got, want) {
		return
	}

	for _, pkg := range got {
		if !slices.Contains(want, pkg) {
			t.Errorf("unexpected public package: %s", pkg)
		}
	}
	for _, pkg := range want {
		if !slices.Contains(got, pkg) {
			t.Errorf("missing expected public package: %s", pkg)
		}
	}
}
