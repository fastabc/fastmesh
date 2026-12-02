package storeutil

import (
	"testing"
	"time"

	"github.com/fastabc/fastmesh/store"
)

func TestKeyAndTimeHelpers(t *testing.T) {
	if got := NormalizeObjectKey(store.ObjectKey{Kind: "k", Name: "n"}); got.Tenant != store.DefaultTenant {
		t.Fatalf("NormalizeObjectKey tenant = %q, want %q", got.Tenant, store.DefaultTenant)
	}
	if got := DefaultTenantFilter(""); got != "" {
		t.Fatalf("DefaultTenantFilter empty = %q", got)
	}
	if got := DefaultTenantFilter("prod"); got != "prod" {
		t.Fatalf("DefaultTenantFilter prod = %q", got)
	}
	fixed := time.Date(2026, 12, 1, 10, 0, 0, 0, time.FixedZone("PST", -8*3600))
	if got := RequestNow(store.LeaseRequest{Now: fixed}); !got.Equal(fixed) || got.Location() != time.UTC {
		t.Fatalf("RequestNow = %v", got)
	}
	if got := RequestNow(store.LeaseRequest{}); got.IsZero() || got.Location() != time.UTC {
		t.Fatalf("RequestNow zero = %v", got)
	}
}

func TestSortObjects(t *testing.T) {
	objs := []store.Object{
		{Key: store.ObjectKey{Tenant: "b", Kind: "k", Name: "1"}},
		{Key: store.ObjectKey{Tenant: "a", Kind: "z", Name: "1"}},
		{Key: store.ObjectKey{Tenant: "a", Kind: "a", Name: "b"}},
		{Key: store.ObjectKey{Tenant: "a", Kind: "a", Name: "a"}},
	}
	SortObjects(objs)
	want := []store.ObjectKey{
		{Tenant: "a", Kind: "a", Name: "a"},
		{Tenant: "a", Kind: "a", Name: "b"},
		{Tenant: "a", Kind: "z", Name: "1"},
		{Tenant: "b", Kind: "k", Name: "1"},
	}
	for i, w := range want {
		if objs[i].Key != w {
			t.Fatalf("index %d: got %+v want %+v", i, objs[i].Key, w)
		}
	}
}
