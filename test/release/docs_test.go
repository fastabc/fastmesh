package release

import (
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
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
				paths = append(paths, filepath.ToSlash(rel))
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

// TestMigrationGuideLinked ensures the published v0.4.0 migration guide is
// reachable from the primary entry points (READMEs, CHANGELOG, and release notes).
func TestMigrationGuideLinked(t *testing.T) {
	root := "../.."
	if _, err := os.Stat(filepath.Join(root, "docs/migration-v0.4.0.md")); err != nil {
		t.Fatalf("published migration guide missing: %v", err)
	}
	entrypoints := []struct {
		file string
		link string
	}{
		{"README.md", "docs/migration-v0.4.0.md"},
		{"README.zh.md", "docs/migration-v0.4.0.md"},
		{"CHANGELOG.md", "docs/migration-v0.4.0.md"},
		{"docs/cookbook/en/release.md", "../../migration-v0.4.0.md"},
		{"docs/cookbook/zh/release.md", "../../migration-v0.4.0.md"},
	}
	for _, ep := range entrypoints {
		raw, err := os.ReadFile(filepath.Join(root, ep.file))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), "("+ep.link+")") {
			t.Errorf("%s does not link to migration guide %q", ep.file, ep.link)
		}
	}
}

type staleTermRule struct {
	name       string
	pattern    *regexp.Regexp
	allow      []*regexp.Regexp
	allowFiles []string
	reason     string
}

var migrationHistoryFiles = []string{
	"CHANGELOG.md",
	"docs/migration-v0.4.0.md",
}

var staleTermRules = []staleTermRule{
	{
		name:       "legacy-api-and-behavior-terms",
		pattern:    regexp.MustCompile(`Node\.HTTPHandler|region bindings|Full and delta Discovery|Full, delta and fetch responses|examples\.py|\bBindGrant\b|\bServiceAccess\b|\bCreateJoinToken\b|\bnode\.Join\b|controller/admission|controller/enrollment|\bNodeRegistration\b|\bmissing_service_access\b|\bmissing_bind_grant\b`),
		allowFiles: migrationHistoryFiles,
		reason:     "retired API, package, store kind, or diagnostic code removed in v0.4.0",
	},
	{
		name:       "legacy-token-prefixes",
		pattern:    regexp.MustCompile(`(?i)\b(fmjoin|fmboot)\b`),
		allowFiles: migrationHistoryFiles,
		reason:     "legacy token prefixes replaced by fmenroll.* and fmreg.* in v0.4.0",
	},
	{
		name:       "onboarding-bootstrap",
		pattern:    regexp.MustCompile(`(?i)(mTLS\s+Bootstrap|Preprovisioned\s+bootstrap|Bootstrap\.Register|Bootstrap\s+(and|与)\s+Catalog)`),
		allowFiles: migrationHistoryFiles,
		reason:     "onboarding uses RegistrationService / Enrollment, not Bootstrap",
	},
	{
		name:       "catalog-endpoint-or-policy",
		pattern:    regexp.MustCompile(`(?i)(Catalog\s+gRPC|fastmesh\.catalog|catalog\s+admission|Controller\s+catalog|Catalog\s+compiler|目录编译|Controller\s*目录)`),
		allow:      []*regexp.Regexp{regexp.MustCompile(`(?i)Consul\s+Catalog`)},
		allowFiles: migrationHistoryFiles,
		reason:     "endpoint and policy domains replaced legacy Catalog terminology",
	},
	{
		name:    "admission-terminology",
		pattern: regexp.MustCompile(`(?i)(准入|Admission\.|for\s+admission|O\(1\)\s+Admission|connection\s+admission|endpoint\s+admission)`),
		allow: []*regexp.Regexp{
			regexp.MustCompile(`(?i)Kubernetes[\s\w-]*Admission\.?`),
			regexp.MustCompile(`(?i)admission\s+(controller|webhook)`),
			regexp.MustCompile(`配置准入`),
		},
		allowFiles: migrationHistoryFiles,
		reason:     "SessionAuth replaced runtime Admission; use 放行 for dataplane gating (Admission is reserved for Kubernetes config webhooks)",
	},
	{
		name:       "legacy-principal-group-and-token-requests",
		pattern:    regexp.MustCompile(`\b(WorkloadGroup|enrollment\.CreateRequest|ManagedTokenRequest)\b`),
		allow:      []*regexp.Regexp{regexp.MustCompile("(?i)Istio\\s+`?WorkloadGroup`?")},
		allowFiles: migrationHistoryFiles,
		reason:     "renamed to PrincipalGroup, RegistrationTokenRequest, and EnrollmentTokenRequest in v0.4.0",
	},
	{
		name:       "legacy-plan-v2",
		pattern:    regexp.MustCompile(`\b(fastmesh\.plan\.v2|mesh\.plan\.v2)\b`),
		allowFiles: migrationHistoryFiles,
		reason:     "v0.4.0 standardizes on fastmesh.plan.v1 / mesh.plan.v1 before GA release",
	},
	{
		name:       "internalized-public-packages",
		pattern:    regexp.MustCompile(`policy/(snapshot|verify|state|apply)|controller/discovery|node/(control|breaker)|internal/controller/(expiry|endpointrpc)|\b(JoinedAt|joined_at)\b`),
		allow:      []*regexp.Regexp{regexp.MustCompile(`internal/(controller/discovery|node/(control|breaker))`)},
		allowFiles: migrationHistoryFiles,
		reason:     "package internalized or field renamed (JoinedAt -> OnboardedAt) in v0.4.0",
	},
	{
		name:    "stale-v030-release-headers",
		pattern: regexp.MustCompile(`(?i)^#\s+v0\.3\.0\s+(release notes|发布说明|code review|代码审查)`),
		reason:  "release and review docs must track v0.4.0, not v0.3.0",
	},
	{
		name:       "legacy-join-token-prose",
		pattern:    regexp.MustCompile(`(?i)\bjoin[\s-]tokens?\b`),
		allowFiles: migrationHistoryFiles,
		reason:     "use registration token (fmreg.*) or enrollment token (fmenroll.*), not join token",
	},
}

func (r staleTermRule) checkLine(line string) (string, bool) {
	matches := r.pattern.FindAllStringIndex(line, -1)
	if len(matches) == 0 {
		return "", false
	}
	var allowedSpans [][]int
	for _, allow := range r.allow {
		allowedSpans = append(allowedSpans, allow.FindAllStringIndex(line, -1)...)
	}
	for _, m := range matches {
		covered := false
		for _, a := range allowedSpans {
			if a[0] <= m[0] && m[1] <= a[1] {
				covered = true
				break
			}
		}
		if !covered {
			return line[m[0]:m[1]], true
		}
	}
	return "", false
}

func (r staleTermRule) checkText(path, text string) []string {
	if slices.Contains(r.allowFiles, path) {
		return nil
	}
	var violations []string
	for i, line := range strings.Split(text, "\n") {
		if matched, bad := r.checkLine(line); bad {
			violations = append(violations, fmt.Sprintf("%s:%d [%s] contains stale phrase %q (%s)", path, i+1, r.name, matched, r.reason))
		}
	}
	return violations
}

func TestStaleTermAllowFilesExist(t *testing.T) {
	root := "../.."
	shipped := shippedMarkdownPaths(t)
	seen := make(map[string]bool)
	for _, rule := range staleTermRules {
		for _, path := range rule.allowFiles {
			if seen[path] {
				continue
			}
			seen[path] = true
			if _, err := os.Stat(filepath.Join(root, path)); err != nil {
				t.Errorf("rule %q whitelists non-existent path %q: %v", rule.name, path, err)
			}
			if !slices.Contains(shipped, path) {
				t.Errorf("rule %q whitelists path %q which is not in shippedMarkdownPaths", rule.name, path)
			}
		}
	}
}

func TestStaleTermRules(t *testing.T) {
	cases := map[string]struct {
		reject []string
		allow  []string
	}{
		"legacy-api-and-behavior-terms": {
			reject: []string{
				"Call Node.HTTPHandler directly",
				"Uses region bindings for routing",
				"Supports BindGrant and ServiceAccess",
				"Run CreateJoinToken or node.Join",
				"Import controller/admission or controller/enrollment",
				"Stored under NodeRegistration kind",
				"Returns missing_service_access or missing_bind_grant",
			},
			allow: []string{
				"Call Node.ServeHTTP with cell bindings",
				"Uses BindPolicy, AuthorizationPolicy, OnboardingResult",
				"Run CreateRegistrationToken or node.Enroll",
				"Returns missing_authorization_policy and missing_bind_policy",
			},
		},
		"legacy-token-prefixes": {
			reject: []string{
				"Use prefix fmjoin.abc or bare fmjoin",
				"Use prefix fmboot.xyz or bare fmboot",
			},
			allow: []string{
				"Use prefix fmenroll.abc and fmreg.xyz",
			},
		},
		"onboarding-bootstrap": {
			reject: []string{
				"Supports mTLS Bootstrap for nodes",
				"Preprovisioned bootstrap flow",
				"Calls Bootstrap.Register RPC",
				"Protobuf Discovery, Bootstrap and Catalog contracts",
			},
			allow: []string{
				"Pre-provisioned mTLS registration via RegistrationService.RegisterNode",
				"Protobuf Discovery, RegistrationService and EndpointRegistry contracts",
			},
		},
		"catalog-endpoint-or-policy": {
			reject: []string{
				"Discovery & Catalog gRPC server",
				"fastmesh.catalog.v1.Catalog",
				"catalog admission unavailable",
				"Catalog compiler and Controller catalog",
				"目录编译与 Controller 目录管理",
			},
			allow: []string{
				"Consul Catalog entity registration analogy",
				"EndpointRegistry and plan compiler",
			},
		},
		"admission-terminology": {
			reject: []string{
				"用于准入的 TrustDomain 与 O(1) 准入",
				"Admission.NodeObject hot-path read",
				"TrustDomain and Tenant for admission",
				"O(1) connection admission and outbound endpoint admission",
			},
			allow: []string{
				"Kubernetes Admission is reserved for API webhooks",
				"Kubernetes Admission.",
				"Kubernetes admission controller and admission webhook",
				"仅保留给 Kubernetes 配置准入 webhook，数据面使用放行",
				"SessionAuth handles runtime session authentication",
			},
		},
		"legacy-principal-group-and-token-requests": {
			reject: []string{
				"Create a WorkloadGroup for checkout",
				"Pass enrollment.CreateRequest to CreateRegistrationToken",
				"Pass enrollment.ManagedTokenRequest to CreateEnrollmentToken",
				"Istio WorkloadGroup differs from our WorkloadGroup",
			},
			allow: []string{
				"Not Istio WorkloadGroup (VM template)",
				"Not Istio `WorkloadGroup`",
				"Create a PrincipalGroup with RegistrationTokenRequest and EnrollmentTokenRequest",
			},
		},
		"legacy-plan-v2": {
			reject: []string{
				"The only mesh contract is fastmesh.plan.v2",
				"Enrollment capability mesh.plan.v2",
			},
			allow: []string{
				"The only mesh contract is fastmesh.plan.v1 with capability mesh.plan.v1",
			},
		},
		"internalized-public-packages": {
			reject: []string{
				"Import policy/snapshot and policy/verify",
				"Uses policy/state and policy/apply",
				"See controller/discovery for xDS streaming",
				"See node/control and node/breaker",
				"Uses internal/controller/expiry and internal/controller/endpointrpc",
				"NodeStatus.JoinedAt and joined_at timestamp",
			},
			allow: []string{
				"Uses internal/plansign, internal/node/state, internal/node/pipeline",
				"Uses internal/controller/discovery, internal/node/control, internal/node/breaker",
				"Uses internal/controller/index/expiry.go and internal/controller/endpoint/grpc.go",
				"NodeStatus.OnboardedAt and onboarded_at timestamp",
			},
		},
		"stale-v030-release-headers": {
			reject: []string{
				"# v0.3.0 release notes",
				"# v0.3.0 发布说明",
				"# v0.3.0 code review and validation",
				"# v0.3.0 代码审查与验证记录",
			},
			allow: []string{
				"# v0.4.0 release notes",
				"## v0.3.0 — 2026-12-03",
			},
		},
		"legacy-join-token-prose": {
			reject: []string{
				"Protect Controller stores and join tokens.",
				"cp controller/join-token app/join-token",
			},
			allow: []string{
				"Protect Controller stores and registration/enrollment tokens.",
				"cp controller/registration-token app/registration-token",
			},
		},
	}

	if len(cases) != len(staleTermRules) {
		t.Fatalf("every staleTermRule must have positive/negative test cases (rules=%d, cases=%d)", len(staleTermRules), len(cases))
	}
	for _, rule := range staleTermRules {
		tc, ok := cases[rule.name]
		if !ok {
			t.Fatalf("missing TestStaleTermRules entry for rule %q", rule.name)
		}
		for _, bad := range tc.reject {
			if _, violated := rule.checkLine(bad); !violated {
				t.Errorf("rule %q failed to reject negative sample %q", rule.name, bad)
			}
		}
		for _, good := range tc.allow {
			if matched, violated := rule.checkLine(good); violated {
				t.Errorf("rule %q falsely rejected positive sample %q (matched %q)", rule.name, good, matched)
			}
		}
	}
}

func TestDocumentationNoStaleTerms(t *testing.T) {
	for _, path := range shippedMarkdownPaths(t) {
		raw, err := os.ReadFile(filepath.Join("../..", path))
		if err != nil {
			t.Fatal(err)
		}
		text := string(raw)
		for _, rule := range staleTermRules {
			for _, violation := range rule.checkText(path, text) {
				t.Error(violation)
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
