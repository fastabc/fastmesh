package release

import (
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func shippedMarkdownPaths(t *testing.T) []string {
	t.Helper()
	root := "../.."
	paths := []string{"README.md", "README.zh.md", "CHANGELOG.md"}
	for _, tree := range []string{"docs", "api", "examples"} {
		err := filepath.WalkDir(filepath.Join(root, tree), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() && (d.Name() == "archive" || d.Name() == "superpowers" || d.Name() == "plans" || d.Name() == "reviews") {
				return filepath.SkipDir
			}
			if !d.IsDir() && strings.HasSuffix(path, ".md") {
				rel, err := filepath.Rel(root, path)
				if err != nil {
					return err
				}
				paths = append(paths, rel)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return paths
}

// Validate the documentation actually shipped with this baseline, including
// example guides. Historical/local documentation trees are outside the release.
func TestDocumentationLinks(t *testing.T) {
	root := "../.."
	links := regexp.MustCompile(`\[[^\]]*\]\(([^ )]+)(?:[^)]*)\)`)
	for _, path := range shippedMarkdownPaths(t) {
		raw, err := os.ReadFile(filepath.Join(root, path))
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range links.FindAllStringSubmatch(string(raw), -1) {
			target, err := url.Parse(m[1])
			if err != nil {
				t.Errorf("%s: %v", path, err)
				continue
			}
			if target.IsAbs() || target.Path == "" {
				continue
			}
			if strings.Contains(target.Path, "archive/") {
				t.Errorf("%s links to archived documentation: %s", path, m[1])
			}
			if _, err := os.Stat(filepath.Join(root, filepath.Dir(path), target.Path)); err != nil {
				t.Errorf("%s: broken link %s: %v", path, m[1], err)
			}
		}
	}
}

func TestDocumentationNoStaleTerms(t *testing.T) {
	forbidden := []struct {
		pattern string
		reason  string
	}{
		{"Node.HTTPHandler", "renamed to Node.ServeHTTP"},
		{"region bindings", "terminology converged to cell bindings"},
		{"Full and delta Discovery", "discovery converged to single full stream"},
		{"Full, delta and fetch responses", "delta discovery stream is unsupported"},
		{"examples.py", "smoke tests migrated to pure Go in test/smoke"},
		{"BindGrant", "renamed to BindPolicy in v0.4.0"},
		{"ServiceAccess", "renamed to AuthorizationPolicy in v0.4.0"},
		{"CreateJoinToken", "renamed to CreateRegistrationToken in v0.4.0"},
		{"node.Join", "renamed to node.Enroll in v0.4.0"},
		{"fmboot.", "renamed to fmreg. in v0.4.0"},
		{"fmjoin.", "renamed to fmenroll. in v0.4.0"},
		{"fastmesh.catalog.v1", "replaced by fastmesh.endpoint.v1 in v0.4.0"},
		{"controller/admission", "split into internal/controller/sessionauth and internal/controller/registration in v0.4.0"},
	}
	for _, path := range shippedMarkdownPaths(t) {
		if path == "CHANGELOG.md" || path == "docs/glossary.md" || path == "docs/migration-v0.4.0.md" {
			continue
		}
		raw, err := os.ReadFile(filepath.Join("../..", path))
		if err != nil {
			t.Fatal(err)
		}
		text := string(raw)
		for _, rule := range forbidden {
			if strings.Contains(text, rule.pattern) {
				t.Errorf("%s contains stale documentation phrase %q (%s)", path, rule.pattern, rule.reason)
			}
		}
	}
}

func TestReadmeSectionParity(t *testing.T) {
	countH2 := func(path string) int {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join("../..", path))
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(line, "## ") {
				count++
			}
		}
		return count
	}
	en, zh := countH2("README.md"), countH2("README.zh.md")
	if en != zh {
		t.Fatalf("README section drift: README.md has %d H2 headings, README.zh.md has %d", en, zh)
	}
}
