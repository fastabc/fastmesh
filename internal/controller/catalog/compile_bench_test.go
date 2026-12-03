package catalog_test

import (
	"encoding/json"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/catalog"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func BenchmarkCatalogDecode(b *testing.B) {
	owner := spiffeid.RequireFromString("spiffe://test/owner")
	now := time.Now().UTC()
	for _, services := range []int{100, 1000} {
		b.Run(fmt.Sprint(services), func(b *testing.B) {
			s := memory.New()
			tenant := "tenant-0"
			for i := range services {
				name := fmt.Sprintf("service-%d", i)
				putBenchObj(b, s, tenant, model.ServiceKind, name, map[string]any{"spec": model.Service{Tenant: tenant, Name: name, Ports: []model.ServicePort{{Name: "api", Protocol: "tcp"}}}})
				putBenchObj(b, s, tenant, model.BindGrantKind, name, map[string]any{"spec": model.BindGrant{Tenant: tenant, Service: name, Workload: model.Principal{ID: owner}}})
				putBenchObj(b, s, tenant, model.ServiceAccessKind, name, map[string]any{"spec": model.ServiceAccess{Tenant: tenant, Service: name, Source: model.Principal{ID: owner}}})
				e := model.Endpoint{
					Tenant: tenant, Service: name, Port: "api", InstanceID: "one", Owner: owner,
					Address: netip.MustParseAddrPort("127.0.0.1:8443"), Generation: 1, Ready: true, Serving: true, LeaseExpiresAt: now.Add(time.Hour),
				}
				putBenchObj(b, s, tenant, model.EndpointKind, storekeys.Endpoint(tenant, name, owner, "one").Name, catalog.EndpointRecord{Endpoint: e})
			}
			v, err := s.View(ctx, catalog.Ranges(tenant))
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := catalog.Decode(v, tenant); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func putBenchObj(b *testing.B, s *memory.Store, tenant, kind, name string, value any) {
	b.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := s.PutObject(ctx, store.Object{Key: store.ObjectKey{Tenant: tenant, Kind: kind, Name: name}, Data: raw}); err != nil {
		b.Fatal(err)
	}
}
