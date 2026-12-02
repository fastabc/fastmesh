package storeutil

import (
	"sort"
	"time"

	"github.com/fastabc/fastmesh/store"
)

// NormalizeObjectKey fills in store.DefaultTenant when key.Tenant is empty.
func NormalizeObjectKey(key store.ObjectKey) store.ObjectKey {
	key.Tenant = DefaultTenant(key.Tenant)
	return key
}

// DefaultTenant returns store.DefaultTenant when name is empty.
func DefaultTenant(name string) string {
	if name == "" {
		return store.DefaultTenant
	}
	return name
}

// DefaultTenantFilter preserves an empty wildcard filter and normalizes
// non-empty tenant names.
func DefaultTenantFilter(name string) string {
	if name == "" {
		return ""
	}
	return DefaultTenant(name)
}

// RequestNow returns req.Now in UTC, or the current UTC time when unset.
func RequestNow(req store.LeaseRequest) time.Time {
	if req.Now.IsZero() {
		return time.Now().UTC()
	}
	return req.Now.UTC()
}

// SortObjects orders objects deterministically by (Tenant, Kind, Name) across
// all store backends regardless of backend key encoding.
func SortObjects(objects []store.Object) {
	sort.Slice(objects, func(i, j int) bool {
		a, b := objects[i].Key, objects[j].Key
		if a.Tenant != b.Tenant {
			return a.Tenant < b.Tenant
		}
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		return a.Name < b.Name
	})
}
