// tcp-bridge demonstrates bridging a plain TCP service (such as a legacy or
// non-Go daemon) onto FastMesh using Node.ForwardInbound and Node.ForwardOutbound.
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/devmesh"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Start a local plain-TCP backend simulating a non-Go service (e.g. Redis/Postgres/Python).
	backend, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	defer backend.Close()
	go func() {
		for {
			conn, err := backend.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				req, err := io.ReadAll(c)
				if err != nil {
					return
				}
				_, _ = fmt.Fprintf(c, "legacy-tcp-ok:%s", string(req))
			}(conn)
		}
	}()

	// 2. Start an in-memory FastMesh dev cluster with an L4 TCP service policy.
	cluster, err := devmesh.Start(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer cluster.Close()

	if err := cluster.Apply(ctx, controller.MeshSpec{
		Services: []controller.ServiceSpec{{
			Name:      "legacy-db",
			Ports:     []model.ServicePort{{Name: "tcp", Number: 5432, Protocol: model.ProtocolTCP}},
			Providers: []string{cluster.WorkloadID("db-sidecar").String()},
			Allow: []controller.AllowRule{{
				Name: "allow-app",
				From: cluster.WorkloadID("app-sidecar").String(),
				Port: "tcp",
			}},
		}},
	}); err != nil {
		log.Fatal(err)
	}

	dbNode, err := cluster.OpenNode(ctx, "db-sidecar")
	if err != nil {
		log.Fatal(err)
	}
	appNode, err := cluster.OpenNode(ctx, "app-sidecar")
	if err != nil {
		log.Fatal(err)
	}

	ref := node.ServiceRef{Service: "legacy-db", Port: "tcp"}

	// 3. Inbound bridge: expose local plain-TCP backend over SPIFFE mTLS.
	inbound, err := dbNode.ForwardInbound(ctx, ref, backend.Addr().String())
	if err != nil {
		log.Fatal(err)
	}
	defer inbound.Close()

	if err := appNode.WaitService(ctx, ref); err != nil {
		log.Fatal(err)
	}

	// 4. Outbound bridge: listen on local loopback and forward over SPIFFE mTLS.
	outbound, err := appNode.ForwardOutbound(ctx, "127.0.0.1:0", ref)
	if err != nil {
		log.Fatal(err)
	}
	defer outbound.Close()

	// 5. Connect with a plain TCP client (zero FastMesh SDK dependency).
	raw, err := net.DialTimeout("tcp", outbound.Addr().String(), 2*time.Second)
	if err != nil {
		log.Fatal(err)
	}
	tcpConn := raw.(*net.TCPConn)
	defer tcpConn.Close()

	if _, err := tcpConn.Write([]byte("SELECT 1")); err != nil {
		log.Fatal(err)
	}
	if err := tcpConn.CloseWrite(); err != nil {
		log.Fatal(err)
	}
	resp, err := io.ReadAll(tcpConn)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("local(%s) -> mesh(%s) -> backend(%s) => %s\n",
		outbound.Addr(), inbound.Addr(), backend.Addr(), string(resp))
}
