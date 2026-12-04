package model

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestCanonicalRequestPath(t *testing.T) {
	for _, c := range []struct {
		path, raw string
		ok        bool
	}{
		{"/", "", true}, {"/public/a", "", true}, {"/public/", "", true},
		{"/public/../admin", "", false}, {"/public/./a", "", false},
		{"/public//x", "", false}, {"public/a", "", false}, {"", "", false},
		{"/public/../admin", "/public/%2e%2e/admin", false},
		{"/public/../admin", "/public/%2E%2e/admin", false},
		{"/a/b", "/a%2Fb", false}, {"/a\\b", "/a%5cb", false},
		{"/a.txt", "/a%2Etxt", false},
	} {
		if got := CanonicalRequestPath(c.path, c.raw); got != c.ok {
			t.Errorf("CanonicalRequestPath(%q,%q)=%v want %v", c.path, c.raw, got, c.ok)
		}
	}
}

func TestPathPrefixUsesSegmentBoundary(t *testing.T) {
	bare := HTTPMatch{Method: "GET", PathPrefix: "/api"}
	slash := HTTPMatch{Method: "GET", PathPrefix: "/api/"}
	for path, want := range map[string][2]bool{
		"/api": {true, false}, "/api/": {true, true}, "/api/v1": {true, true},
		"/apiv2": {false, false}, "/api-admin": {false, false},
	} {
		if got := bare.Matches("GET", path); got != want[0] {
			t.Errorf("bare %q=%v want %v", path, got, want[0])
		}
		if got := slash.Matches("GET", path); got != want[1] {
			t.Errorf("slash %q=%v want %v", path, got, want[1])
		}
	}
}

func TestHTTPMatchRejectsDotSegmentRuleValues(t *testing.T) {
	for _, m := range []HTTPMatch{{PathPrefix: "/a/../b"}, {Path: "/a/./b"}, {PathPrefix: "/a//b"}} {
		if m.Valid() {
			t.Errorf("%+v must be invalid", m)
		}
	}
}

func TestPlanLoadedEmptyAndDeadlineHash(t *testing.T) {
	p := Plan{Tenant: "default", NodeID: "orders", WorkloadID: spiffeid.RequireFromString("spiffe://test/orders"), InputRevision: 1, NotAfter: time.Now().Add(time.Minute)}
	if !p.Valid() {
		t.Fatal("loaded empty plan invalid")
	}
}

func TestPrincipalAndExtendedL7Validation(t *testing.T) {
	id := spiffeid.RequireFromString("spiffe://test/orders")
	for _, p := range []Principal{{}, {ID: id, Group: "admins"}, {Group: "*"}} {
		if p.Valid() {
			t.Fatalf("invalid principal accepted: %+v", p)
		}
	}
	for _, p := range []Principal{{ID: id}, {Group: "orders"}} {
		b, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		if len(b) == 0 || b[0] != '{' {
			t.Fatalf("principal encoded as non-object JSON: %s", b)
		}
		var round Principal
		if err = json.Unmarshal(b, &round); err != nil || p != round {
			t.Fatalf("roundtrip %s: %+v %v", b, round, err)
		}
	}
	var p Principal
	if err := json.Unmarshal([]byte(`"spiffe://test/orders"`), &p); err == nil {
		t.Fatal("bare-string principal shim accepted")
	}
	if err := json.Unmarshal([]byte(`{"id":"spiffe://test/orders","future_constraint":true}`), &p); err == nil {
		t.Fatal("unknown principal constraint ignored")
	}
	match := HTTPMatch{Methods: []string{"GET", "POST"}, PathPrefix: "/pay/"}
	if !match.Matches("GET", "/pay/one") || match.Matches("DELETE", "/pay/one") || match.Matches("GET", "/payments") {
		t.Fatal("expanded match broadened access")
	}
	for _, m := range []HTTPMatch{{Method: "GET", Methods: []string{"POST"}}, {Path: "/pay", PathPrefix: "/"}, {Methods: []string{""}}} {
		if m.Valid() {
			t.Fatalf("ambiguous predicate accepted: %+v", m)
		}
	}
}
