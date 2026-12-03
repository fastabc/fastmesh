// Demo drives real mTLS mesh traffic through devmesh.Start and prints live
// NodeObserver, ControllerObserver, node.Status and observability.Inspect snapshots.
package main

import (
	"context"
	"io"
	"log"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/devmesh"
	"github.com/fastabc/fastmesh/examples/observability"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	var ctrlObs observability.ControllerObserver
	var paymentsObs observability.NodeObserver
	var ordersObs observability.NodeObserver

	cluster, err := devmesh.Start(ctx, devmesh.WithControllerObserver(&ctrlObs))
	if err != nil {
		log.Fatal(err)
	}

	if err := cluster.Apply(ctx, controller.MeshSpec{
		Services: []controller.ServiceSpec{{
			Name:       "payments",
			RequiresL7: true,
			Ports:      []model.ServicePort{{Name: "http", Number: 8443, Protocol: model.ProtocolHTTP}},
			Providers:  []string{cluster.WorkloadID("payments").String()},
			Allow: []controller.AllowRule{{
				Name:       "orders-pay",
				From:       cluster.WorkloadID("orders").String(),
				Port:       "http",
				Method:     http.MethodGet,
				PathPrefix: "/pay",
			}},
		}},
	}); err != nil {
		_ = cluster.Close()
		log.Fatal(err)
	}

	payments, err := cluster.OpenNode(ctx, "payments", node.WithObserver(&paymentsObs))
	if err != nil {
		_ = cluster.Close()
		log.Fatal(err)
	}
	orders, err := cluster.OpenNode(ctx, "orders", node.WithObserver(&ordersObs))
	if err != nil {
		_ = cluster.Close()
		log.Fatal(err)
	}

	service := node.ServiceRef{Service: "payments", Port: "http"}
	lis, err := payments.ServeHTTP(ctx, service, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "paid")
	}))
	if err != nil {
		_ = cluster.Close()
		log.Fatal(err)
	}

	if err := orders.WaitService(ctx, service); err != nil {
		_ = lis.Close()
		_ = cluster.Close()
		log.Fatal(err)
	}

	client := orders.HTTPClient(service, node.WithHTTPVersion(node.HTTP1))

	okResp, err := client.Get("https://payments/pay/order-1")
	if err != nil {
		client.CloseIdleConnections()
		_ = lis.Close()
		_ = cluster.Close()
		log.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, okResp.Body)
	_ = okResp.Body.Close()

	deniedResp, err := client.Get("https://payments/admin")
	if err != nil {
		client.CloseIdleConnections()
		_ = lis.Close()
		_ = cluster.Close()
		log.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, deniedResp.Body)
	_ = deniedResp.Body.Close()

	ordersStatus := orders.Status()
	logger.Info("live fastmesh observations",
		"allowed_status", okResp.StatusCode,
		"denied_status", deniedResp.StatusCode,
		"orders_node", ordersObs.Snapshot(),
		"payments_node", paymentsObs.Snapshot(),
		"controller", ctrlObs.Snapshot(),
		"orders_status", map[string]any{
			"node_id":        ordersStatus.NodeID,
			"input_revision": ordersStatus.InputRevision,
			"topology_hash":  ordersStatus.TopologyHash,
		},
		"service", observability.Inspect(ordersStatus, service, time.Now()),
	)

	client.CloseIdleConnections()
	if err := lis.Close(); err != nil {
		_ = cluster.Close()
		log.Fatal(err)
	}
	if err := cluster.Close(); err != nil {
		log.Fatal(err)
	}
	logger.Info("cluster closed", "controller", ctrlObs.Snapshot())
}
