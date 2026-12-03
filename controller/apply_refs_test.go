package controller

import (
	"errors"
	"testing"

	"github.com/fastabc/fastmesh/model"
)

func TestApplyRejectsDanglingReferences(t *testing.T) {
	c, _, ctx := startTestController(t, "apply-refs")

	cases := []struct {
		name string
		spec MeshSpec
	}{
		{
			name: "undeclared provider_groups",
			spec: MeshSpec{
				Services: []ServiceSpec{{
					Name:           "payments",
					Ports:          []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
					ProviderGroups: []string{"missing-group"},
				}},
			},
		},
		{
			name: "undeclared provider group prefix",
			spec: MeshSpec{
				Services: []ServiceSpec{{
					Name:      "payments",
					Ports:     []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
					Providers: []string{"group:missing-group"},
				}},
			},
		},
		{
			name: "undeclared allow group",
			spec: MeshSpec{
				Services: []ServiceSpec{{
					Name:      "payments",
					Ports:     []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
					Providers: []string{"spiffe://test/workload/payments"},
					Allow:     []AllowRule{{Group: "missing-callers", Port: "http"}},
				}},
			},
		},
		{
			name: "unknown allow port",
			spec: MeshSpec{
				Services: []ServiceSpec{{
					Name:      "payments",
					Ports:     []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
					Providers: []string{"spiffe://test/workload/payments"},
					Allow:     []AllowRule{{From: "spiffe://test/workload/orders", Port: "grpc"}},
				}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := c.Apply(ctx, tc.spec); !errors.Is(err, model.ErrInvalid) {
				t.Fatalf("Apply(%s) err=%v, want model.ErrInvalid", tc.name, err)
			}
		})
	}
}
