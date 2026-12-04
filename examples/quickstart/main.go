// quickstart demonstrates a complete in-memory FastMesh cluster in one command:
// declarative topology with PrincipalGroup + L7 prefix rules, authenticated HTTP
// traffic, 403 path denial, and control-plane ExplainAccess diagnostics.
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/devmesh"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cluster, err := devmesh.Start(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := cluster.Close(); err != nil {
			log.Printf("close cluster: %v", err)
		}
	}()

	// 1. Declaratively apply a PrincipalGroup and L7 prefix authorization rule.
	if err := cluster.Apply(ctx, controller.MeshSpec{
		Groups: []model.PrincipalGroup{{
			Name:    "checkout",
			Members: []spiffeid.ID{cluster.WorkloadID("orders")},
		}},
		Services: []controller.ServiceSpec{{
			Name:       "payments",
			RequiresL7: true,
			Ports:      []model.ServicePort{{Name: "http", Number: 8443, Protocol: model.ProtocolHTTP}},
			Providers:  []string{cluster.WorkloadID("payments").String()},
			Allow: []controller.AllowRule{{
				Name:       "checkout-pay",
				Group:      "checkout",
				Port:       "http",
				Method:     http.MethodGet,
				PathPrefix: "/pay",
			}},
		}},
	}); err != nil {
		log.Fatal(err)
	}

	// 2. Open provider and consumer nodes with ephemeral SPIFFE identities.
	payments, err := cluster.OpenNode(ctx, "payments")
	if err != nil {
		log.Fatal(err)
	}
	orders, err := cluster.OpenNode(ctx, "orders")
	if err != nil {
		log.Fatal(err)
	}

	ref := node.ServiceRef{Service: "payments", Port: "http"}
	lis, err := payments.ServeHTTP(ctx, ref, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if caller, ok := node.CallerFromContext(r.Context()); ok {
			w.Header().Set("X-Mesh-Caller", caller.WorkloadID.String())
		}
		_, _ = fmt.Fprintf(w, "paid:%s", r.URL.Path)
	}))
	if err != nil {
		log.Fatal(err)
	}
	defer lis.Close()

	if err := orders.WaitService(ctx, ref); err != nil {
		log.Fatal(err)
	}

	// Use MeshHTTPClient to route by logical *.mesh hostname across authorized services.
	client := orders.MeshHTTPClient(node.WithHTTPVersion(node.HTTP1))
	defer client.CloseIdleConnections()

	// 3. Allowed request matching GET /pay prefix -> 200 OK.
	resp, err := client.Get("http://payments.mesh/pay/order-1")
	if err != nil {
		log.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		log.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		log.Fatalf("GET /pay/order-1: status=%d body=%q", resp.StatusCode, string(body))
	}
	fmt.Printf("GET /pay/order-1 -> %d %s (caller=%s)\n",
		resp.StatusCode, strings.TrimSpace(string(body)), resp.Header.Get("X-Mesh-Caller"))

	// 4. Denied request outside /pay prefix -> 403 Forbidden.
	denied, err := client.Get("http://payments.mesh/admin")
	if err != nil {
		log.Fatal(err)
	}
	_ = denied.Body.Close()
	if denied.StatusCode != http.StatusForbidden {
		log.Fatalf("GET /admin: status=%d, want 403", denied.StatusCode)
	}
	fmt.Printf("GET /admin -> %d\n", denied.StatusCode)

	// 5. Diagnose both paths on the control plane using ExplainAccess.
	for _, path := range []string{"/pay/order-1", "/admin"} {
		explanation, err := cluster.Controller.ExplainAccess(ctx, controller.ExplainRequest{
			Source:  cluster.WorkloadID("orders"),
			Service: "payments",
			Port:    "http",
			Method:  http.MethodGet,
			Path:    path,
		})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("ExplainAccess(%s): allowed=%v reason=%s healthy_endpoints=%d\n",
			path, explanation.Allowed, explanation.Reason, explanation.HealthyEndpoints)
	}
}
