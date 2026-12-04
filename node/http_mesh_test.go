package node

import (
	"errors"
	"io"
	"net/http"
	"testing"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestMeshHTTPClientRoutesMultipleServicesAndPorts(t *testing.T) {
	client, server, c, ctx := startNodePair(t, false)
	ordersID := spiffeid.RequireFromString("spiffe://test/orders")
	paymentsID := spiffeid.RequireFromString("spiffe://test/payments")

	// Service 1: single HTTP port ("api") with logical port number 8080.
	if err := c.PutService(ctx, model.Service{
		Tenant: "default",
		Name:   "payments",
		Ports:  []model.ServicePort{{Name: "api", Protocol: model.ProtocolHTTP, Number: 8080}},
	}); err != nil {
		t.Fatal(err)
	}
	// Service 2: two HTTP ports ("api" and "admin") with distinct logical numbers.
	if err := c.PutService(ctx, model.Service{
		Tenant: "default",
		Name:   "billing",
		Ports: []model.ServicePort{
			{Name: "api", Protocol: model.ProtocolHTTP, Number: 8081},
			{Name: "admin", Protocol: model.ProtocolHTTP, Number: 9091},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutBindPolicy(ctx, model.BindPolicy{
		Tenant:    "default",
		Name:      "billing-bind",
		Service:   "billing",
		Principal: model.Principal{ID: paymentsID},
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutAuthorizationPolicy(ctx, model.AuthorizationPolicy{
		Tenant:  "default",
		Name:    "orders-to-billing",
		Service: "billing",
		Source:  model.Principal{ID: ordersID},
	}); err != nil {
		t.Fatal(err)
	}

	payRef := ServiceRef{Service: "payments", Port: "api"}
	billAPIRef := ServiceRef{Service: "billing", Port: "api"}
	billAdminRef := ServiceRef{Service: "billing", Port: "admin"}

	waitUntil(t, ctx, func() bool {
		p := server.runtime.CurrentPlan()
		return p != nil &&
			server.runtime.Inbound(p, payRef) != nil &&
			server.runtime.Inbound(p, billAPIRef) != nil &&
			server.runtime.Inbound(p, billAdminRef) != nil
	})

	payLis, err := server.ServeHTTP(ctx, payRef, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "payments-api")
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer payLis.Close()

	billAPILis, err := server.ServeHTTP(ctx, billAPIRef, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "billing-api")
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer billAPILis.Close()

	billAdminLis, err := server.ServeHTTP(ctx, billAdminRef, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "billing-admin")
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer billAdminLis.Close()

	waitUntil(t, ctx, func() bool {
		d := client.Status().Dialable
		return d[payRef] == 1 && d[billAPIRef] == 1 && d[billAdminRef] == 1
	})

	hc := client.MeshHTTPClient()
	defer hc.CloseIdleConnections()

	cases := []struct {
		name string
		url  string
		want string
	}{
		{"unique-service-host", "http://payments.mesh/pay", "payments-api"},
		{"numeric-port-host", "http://payments.mesh:8080/pay", "payments-api"},
		{"explicit-named-port-api", "http://api.billing.mesh/invoices", "billing-api"},
		{"explicit-named-port-admin", "http://admin.billing.mesh/health", "billing-admin"},
		{"numeric-port-disambiguates", "http://billing.mesh:9091/health", "billing-admin"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := hc.Get(tc.url)
			if err != nil {
				t.Fatalf("GET %s: %v", tc.url, err)
			}
			body, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if err != nil {
				t.Fatalf("read body: %v", err)
			}
			if string(body) != tc.want {
				t.Fatalf("GET %s body = %q, want %q", tc.url, body, tc.want)
			}
		})
	}

	// Ambiguous multi-port service without port label or number must fail closed.
	if _, err := hc.Get("http://billing.mesh/invoices"); !errors.Is(err, ErrServiceUnavailable) {
		t.Fatalf("ambiguous host err = %v, want ErrServiceUnavailable", err)
	}

	// Non-.mesh host must fail closed without dialing external networks.
	if _, err := hc.Get("http://example.com/secret"); !errors.Is(err, ErrServiceUnavailable) {
		t.Fatalf("non-mesh host err = %v, want ErrServiceUnavailable", err)
	}
}
